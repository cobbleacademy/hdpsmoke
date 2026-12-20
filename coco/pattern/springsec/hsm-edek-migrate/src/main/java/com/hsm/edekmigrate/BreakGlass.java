package com.hsm.edekmigrate;

import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Break-glass for a retired, escrowed DEK: brings it back into hsm-core's
 * {@code edek_records} for a few hours so its owner can decrypt, then the service's
 * retirement sweep removes it again. Out of band on purpose: the service can wrap to
 * the escrow key but never unwrap from it; only an operator whose escrow-vault access
 * was approved in Azure PIM can run this.
 *
 * <pre>
 * hsm-edek-migrate break-glass reactivate --config bg.properties --edek-id ID --hours N
 *                                         --operator WHO --reason WHY --ticket TICKET
 * hsm-edek-migrate break-glass end        --config bg.properties --edek-id ID --operator WHO --reason WHY
 * hsm-edek-migrate break-glass status     --config bg.properties --edek-id ID
 * </pre>
 *
 * Every command prints one {@code break_glass_audit} JSON line for the audit pipeline.
 * Runbook: java/docs/RUNBOOK.md, "Break-glass: reactivating a retired DEK".
 */
public final class BreakGlass {

    private static final Set<String> COMMANDS = Set.of("reactivate", "end", "status");

    private final BreakGlassConfig config;
    private final BreakGlassStore store;
    private final Connection db;
    private final KekVault serviceVault;
    private final KekVault escrowVault;
    private final PrintStream out;
    private final Clock clock;

    BreakGlass(BreakGlassConfig config, Connection db, KekVault serviceVault, KekVault escrowVault, PrintStream out,
               Clock clock) {
        this.config = config;
        this.db = db;
        this.store = new BreakGlassStore(db, config.cryptoSchema());
        this.serviceVault = serviceVault;
        this.escrowVault = escrowVault;
        this.out = out;
        this.clock = clock;
    }

    static String usage() {
        return "usage: hsm-edek-migrate break-glass reactivate --config <file> --edek-id <id> --hours <1-24> "
                + "--operator <who> --reason <why> --ticket <ticket>\n"
                + "       hsm-edek-migrate break-glass end --config <file> --edek-id <id> --operator <who> --reason <why>\n"
                + "       hsm-edek-migrate break-glass status --config <file> --edek-id <id>";
    }

    /** Entry point from {@link EdekMigrate}; {@code args} starts after "break-glass". */
    static int run(String[] args, Map<String, String> env, PrintStream out, PrintStream err) {
        Map<String, String> opts;
        String command;
        try {
            if (args.length == 0 || !COMMANDS.contains(args[0])) {
                throw new IllegalArgumentException(args.length == 0 ? "no break-glass command"
                        : "unknown break-glass command: " + args[0]);
            }
            command = args[0];
            opts = options(Arrays.copyOfRange(args, 1, args.length));
        } catch (IllegalArgumentException e) {
            err.println(e.getMessage());
            err.println(usage());
            return Commands.USAGE;
        }
        BreakGlassConfig config;
        try {
            Path file = Path.of(opts.get("--config"));
            if (!Files.isRegularFile(file)) {
                err.println("config file not found: " + file);
                return Commands.USAGE;
            }
            config = BreakGlassConfig.load(file, env);
        } catch (MigrateConfig.ConfigException e) {
            e.problems().forEach(p -> err.println("config: " + p));
            return Commands.USAGE;
        } catch (Exception e) {
            err.println("config: can't read " + opts.get("--config") + ": " + Commands.errorType(e));
            return Commands.USAGE;
        }
        try (Connection db = DriverManager.getConnection(config.jdbcUrl(), config.user(), config.password())) {
            KekVault service = new AzureKekVault(config.serviceVaultUrl(),
                    AzureKekVault.credential(config.serviceCredential()));
            KekVault escrow = new AzureKekVault(config.escrowVaultUrl(),
                    AzureKekVault.credential(config.escrowCredential()));
            return new BreakGlass(config, db, service, escrow, out, Clock.systemUTC()).command(command, opts, err);
        } catch (SQLException e) {
            err.println("break-glass " + command + " stopped: " + Errors.describe(e));
            return Commands.STOPPED;
        }
    }

    int command(String command, Map<String, String> opts, PrintStream err) {
        try {
            UUID edekId = UUID.fromString(require(opts, "--edek-id"));
            return switch (command) {
                case "reactivate" -> reactivate(edekId, hours(require(opts, "--hours")), require(opts, "--operator"),
                        require(opts, "--reason"), require(opts, "--ticket"), err);
                case "end" -> end(edekId, require(opts, "--operator"), require(opts, "--reason"), err);
                case "status" -> status(edekId, err);
                default -> Commands.USAGE;
            };
        } catch (IllegalArgumentException e) {
            err.println(e.getMessage());
            err.println(usage());
            return Commands.USAGE;
        }
    }

    // ---- reactivate ----

    int reactivate(UUID edekId, int hours, String operator, String reason, String ticket, PrintStream err) {
        if (hours < 1 || hours > config.maxHours()) {
            err.println("--hours must be 1.." + config.maxHours());
            return Commands.USAGE;
        }
        OffsetDateTime now = OffsetDateTime.now(clock).withOffsetSameInstant(ZoneOffset.UTC);
        OffsetDateTime until = now.plusHours(hours);
        UUID eventId = UUID.randomUUID();
        try {
            db.setAutoCommit(false);
            Optional<BreakGlassStore.HistoryRow> found = store.historyForUpdate(edekId);
            String refusal = refusal(found, now);
            if (refusal == null && store.hotRow(edekId).isPresent()) {
                refusal = "edek_records already has " + edekId + " (still reactivated, or never retired)";
            }
            if (refusal != null) {
                db.rollback();
                err.println("break-glass reactivate refused: " + refusal);
                audit("reactivate", edekId, operator, reason, ticket, null, "refused", refusal);
                return Commands.PROBLEMS;
            }
            BreakGlassStore.HistoryRow h = found.orElseThrow();
            String kekName = h.kekName() == null ? config.legacyKekName() : h.kekName();
            byte[] dek = escrowVault.unwrap(Base64.getDecoder().decode(h.escrowBlob()), h.escrowKekName(),
                    h.escrowKekVersion());
            KekVault.Wrapped wrapped;
            try {
                wrapped = serviceVault.wrap(dek, kekName);
            } finally {
                Arrays.fill(dek, (byte) 0);
            }
            store.insertReactivated(h, Base64.getEncoder().encodeToString(wrapped.edek()), h.kekName(),
                    wrapped.kekVersion(), until);
            store.insertEvent(eventId, edekId, operator, reason, ticket, now, until);
            db.commit();
            out.println("reactivated " + edekId + " (" + h.appId() + " / " + h.dekName() + ") until " + until
                    + "; the service removes it at its next retirement sweep after that");
            audit("reactivate", edekId, operator, reason, ticket, until, "success", null);
            return Commands.OK;
        } catch (SQLException | RuntimeException e) {
            rollbackQuietly();
            err.println("break-glass reactivate stopped: " + Errors.describe(e));
            audit("reactivate", edekId, operator, reason, ticket, null, "failure", Commands.errorType(e));
            return Commands.STOPPED;
        }
    }

    /** Why this history row can't be reactivated, or null when it can. */
    static String refusal(Optional<BreakGlassStore.HistoryRow> found, OffsetDateTime now) {
        if (found.isEmpty()) {
            return "no retired DEK with this edek_id";
        }
        BreakGlassStore.HistoryRow h = found.get();
        if (!"retired".equals(h.status()) || h.escrowBlob() == null) {
            return "the DEK was destroyed (" + h.expiryMode() + "); nothing to reactivate";
        }
        if (h.escrowUntil() != null && !now.isBefore(h.escrowUntil())) {
            return "the escrow retention ended at " + h.escrowUntil();
        }
        if (h.escrowKekName() == null || h.escrowKekVersion() == null) {
            return "the history row doesn't say which escrow KEK wrapped it";
        }
        return null;
    }

    // ---- end ----

    int end(UUID edekId, String operator, String reason, PrintStream err) {
        OffsetDateTime now = OffsetDateTime.now(clock).withOffsetSameInstant(ZoneOffset.UTC);
        try {
            db.setAutoCommit(false);
            boolean ended = store.endNow(edekId, now);
            db.commit();
            if (!ended) {
                err.println("break-glass end: " + edekId + " isn't reactivated");
                audit("end", edekId, operator, reason, null, null, "refused", "not_reactivated");
                return Commands.PROBLEMS;
            }
            out.println("ended the reactivation of " + edekId + " at " + now
                    + "; the service refuses it from now and removes it at its next retirement sweep");
            audit("end", edekId, operator, reason, null, now, "success", null);
            return Commands.OK;
        } catch (SQLException | RuntimeException e) {
            rollbackQuietly();
            err.println("break-glass end stopped: " + Errors.describe(e));
            return Commands.STOPPED;
        }
    }

    // ---- status ----

    int status(UUID edekId, PrintStream err) {
        try {
            Optional<BreakGlassStore.HistoryRow> h = store.history(edekId);
            Optional<Optional<OffsetDateTime>> hot = store.hotRow(edekId);
            if (h.isEmpty()) {
                out.println(edekId + ": not in edek_records_history" + (hot.isPresent() ? " (it is a live DEK)" : ""));
                return hot.isPresent() ? Commands.OK : Commands.PROBLEMS;
            }
            BreakGlassStore.HistoryRow r = h.get();
            out.println(edekId + ": " + r.appId() + " / " + r.dekName() + ", " + r.status() + " (" + r.expiryMode()
                    + ") at " + r.retiredAt()
                    + (r.escrowUntil() == null ? "" : ", escrow until " + r.escrowUntil())
                    + (r.destroyedAt() == null ? "" : ", destroyed at " + r.destroyedAt()));
            out.println("  reactivated: " + hot.map(u -> u.map(OffsetDateTime::toString).orElse("hot row without a "
                    + "reactivation (unexpected)")).orElse("no"));
            for (BreakGlassStore.Event e : store.events(edekId)) {
                out.println("  event " + e.eventId() + ": " + e.operator() + ", ticket " + e.ticket() + ", "
                        + e.reactivatedAt() + " .. " + e.reactivatedUntil() + ", reason: " + e.reason());
            }
            return Commands.OK;
        } catch (SQLException e) {
            err.println("break-glass status stopped: " + Errors.describe(e));
            return Commands.STOPPED;
        }
    }

    // ---- helpers ----

    private void audit(String action, UUID edekId, String operator, String reason, String ticket,
                       OffsetDateTime until, String status, String detail) {
        StringBuilder b = new StringBuilder("{\"event\":\"break_glass_audit\"");
        field(b, "action", action);
        field(b, "edek_id", edekId.toString());
        field(b, "operator", operator);
        field(b, "reason", reason);
        field(b, "ticket", ticket);
        field(b, "reactivated_until", until == null ? null : until.toString());
        field(b, "status", status);
        field(b, "detail", detail);
        field(b, "at", OffsetDateTime.now(clock).toString());
        out.println(b.append('}'));
    }

    private static void field(StringBuilder b, String k, String v) {
        if (v == null) {
            return;
        }
        b.append(",\"").append(k).append("\":\"");
        for (char c : v.toCharArray()) {
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> {
                    if (c < 0x20) {
                        b.append(String.format("\\u%04x", (int) c));
                    } else {
                        b.append(c);
                    }
                }
            }
        }
        b.append('"');
    }

    private void rollbackQuietly() {
        try {
            db.rollback();
        } catch (SQLException ignored) {
            // the connection is closed by the caller
        }
    }

    private static int hours(String v) {
        try {
            return Integer.parseInt(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("--hours must be a whole number");
        }
    }

    private static String require(Map<String, String> opts, String key) {
        String v = opts.get(key);
        if (v == null || v.isBlank()) {
            throw new IllegalArgumentException(key + " is required");
        }
        return v;
    }

    private static final List<String> OPTIONS = List.of("--config", "--edek-id", "--hours", "--operator", "--reason",
            "--ticket");

    static Map<String, String> options(String[] args) {
        Map<String, String> opts = new HashMap<>();
        for (int i = 0; i < args.length; i++) {
            String opt = args[i];
            if (!OPTIONS.contains(opt)) {
                throw new IllegalArgumentException("unknown option: " + opt);
            }
            if (i + 1 >= args.length || args[i + 1].startsWith("--")) {
                throw new IllegalArgumentException(opt + " needs a value");
            }
            if (opts.put(opt, args[++i]) != null) {
                throw new IllegalArgumentException(opt + " is given twice");
            }
        }
        if (!opts.containsKey("--config")) {
            throw new IllegalArgumentException("--config is required");
        }
        return opts;
    }
}
