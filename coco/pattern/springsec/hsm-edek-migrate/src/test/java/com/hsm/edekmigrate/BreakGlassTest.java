package com.hsm.edekmigrate;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * break-glass reactivate / end / status against hsm-core's V16 tables (an in-memory
 * database with the same columns) and two fake vaults: the service's KEK and the
 * separate escrow KEK.
 */
class BreakGlassTest {

    private static final String SCHEMA = "hsm_crypto";
    private static final Instant NOW = Instant.parse("2026-12-19T12:00:00Z");
    private static final byte[] DEK = new byte[32];

    static {
        for (int i = 0; i < DEK.length; i++) {
            DEK[i] = (byte) (i * 7 + 1);
        }
    }

    private Connection db;
    private FakeKekVault service;
    private FakeKekVault escrow;
    private ByteArrayOutputStream outBytes;
    private ByteArrayOutputStream errBytes;
    private BreakGlass breakGlass;

    @BeforeEach
    void setUp() throws SQLException {
        db = DriverManager.getConnection("jdbc:h2:mem:breakglass-" + UUID.randomUUID() + ";MODE=PostgreSQL");
        try (Statement st = db.createStatement()) {
            st.execute("CREATE SCHEMA " + SCHEMA);
            st.execute("CREATE TABLE " + SCHEMA + ".edek_records (edek_id UUID PRIMARY KEY, app_id VARCHAR(128) NOT NULL,"
                    + " edek_blob TEXT NOT NULL, kek_version VARCHAR(64) NOT NULL, kek_name VARCHAR(127),"
                    + " previous_kek_name VARCHAR(127), previous_kek_version VARCHAR(64), previous_edek_blob TEXT,"
                    + " algorithm VARCHAR(32) NOT NULL, encoding VARCHAR(16) NOT NULL, data_classification VARCHAR(32),"
                    + " rotation_status VARCHAR(16) NOT NULL CHECK (rotation_status IN ('current','pending','rotated')),"
                    + " created_at TIMESTAMP WITH TIME ZONE, rotated_at TIMESTAMP WITH TIME ZONE, fingerprint VARCHAR(16),"
                    + " dek_name VARCHAR(256), current_dek_name VARCHAR(256) UNIQUE, valid_from TIMESTAMP WITH TIME ZONE,"
                    + " valid_until TIMESTAMP WITH TIME ZONE, reactivated_until TIMESTAMP WITH TIME ZONE,"
                    + " key_use VARCHAR(16) DEFAULT 'data' NOT NULL)");
            st.execute("CREATE TABLE " + SCHEMA + ".edek_records_history (edek_id UUID PRIMARY KEY,"
                    + " app_id VARCHAR(128) NOT NULL, dek_name VARCHAR(256), kek_name VARCHAR(127), kek_version VARCHAR(64),"
                    + " algorithm VARCHAR(32) NOT NULL, encoding VARCHAR(16) NOT NULL, data_classification VARCHAR(32),"
                    + " created_at TIMESTAMP WITH TIME ZONE, rotated_at TIMESTAMP WITH TIME ZONE,"
                    + " valid_from TIMESTAMP WITH TIME ZONE, valid_until TIMESTAMP WITH TIME ZONE,"
                    + " retired_at TIMESTAMP WITH TIME ZONE NOT NULL, expiry_mode VARCHAR(8) NOT NULL,"
                    + " status VARCHAR(16) NOT NULL, escrow_kek_name VARCHAR(127), escrow_kek_version VARCHAR(64),"
                    + " escrow_blob TEXT, escrow_until TIMESTAMP WITH TIME ZONE, destroyed_at TIMESTAMP WITH TIME ZONE,"
                    + " key_use VARCHAR(16) DEFAULT 'data' NOT NULL)");
            st.execute("CREATE TABLE " + SCHEMA + ".break_glass_events (event_id UUID PRIMARY KEY, edek_id UUID NOT NULL,"
                    + " operator VARCHAR(256) NOT NULL, reason VARCHAR(512) NOT NULL, ticket VARCHAR(64) NOT NULL,"
                    + " reactivated_at TIMESTAMP WITH TIME ZONE NOT NULL,"
                    + " reactivated_until TIMESTAMP WITH TIME ZONE NOT NULL)");
        }
        service = new FakeKekVault().kek("svc-kek", "s1", "s2");
        escrow = new FakeKekVault().kek("bg-kek", "e1");
        outBytes = new ByteArrayOutputStream();
        errBytes = new ByteArrayOutputStream();
        breakGlass = new BreakGlass(config(24), db, service, escrow, new PrintStream(outBytes, true, StandardCharsets.UTF_8),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @AfterEach
    void tearDown() throws SQLException {
        db.close();
    }

    private static BreakGlassConfig config(int maxHours) {
        return new BreakGlassConfig("jdbc:h2:mem:x", "u", "p", SCHEMA, "legacy-kek", "https://svc.vault.azure.net",
                null, "https://bg.vault.azure.net", null, maxHours);
    }

    private String out() {
        return outBytes.toString(StandardCharsets.UTF_8);
    }

    private String err() {
        return errBytes.toString(StandardCharsets.UTF_8);
    }

    private PrintStream errStream() {
        return new PrintStream(errBytes, true, StandardCharsets.UTF_8);
    }

    private static OffsetDateTime at(long hoursFromNow) {
        return OffsetDateTime.ofInstant(NOW, ZoneOffset.UTC).plusHours(hoursFromNow);
    }

    /** A retired escrow row: the DEK wrapped by the escrow KEK only. */
    private UUID retired(String status, OffsetDateTime escrowUntil) throws SQLException {
        UUID id = UUID.randomUUID();
        try (PreparedStatement ps = db.prepareStatement("INSERT INTO " + SCHEMA + ".edek_records_history (edek_id, app_id,"
                + " dek_name, kek_name, kek_version, algorithm, encoding, data_classification, created_at, rotated_at,"
                + " retired_at, expiry_mode, status, escrow_kek_name, escrow_kek_version, escrow_blob, escrow_until)"
                + " VALUES (?, 'payments-svc', 'cards.q3', 'svc-kek', 's1', 'AES-256-GCM', 'base64', NULL, ?, ?, ?,"
                + " 'escrow', ?, 'bg-kek', 'e1', ?, ?)")) {
            ps.setObject(1, id);
            ps.setObject(2, at(-24 * 200));
            ps.setObject(3, at(-24 * 100));
            ps.setObject(4, at(-24 * 60));
            ps.setString(5, status);
            ps.setString(6, "retired".equals(status) ? Base64.getEncoder().encodeToString(escrow.wrapWith(DEK, "bg-kek", "e1")) : null);
            ps.setObject(7, escrowUntil);
            ps.executeUpdate();
        }
        if (!db.getAutoCommit()) {
            db.commit();
        }
        return id;
    }

    private int reactivate(UUID id, int hours) {
        return breakGlass.reactivate(id, hours, "ops.oncall", "customer dispute #42", "INC-1001", errStream());
    }

    @Test
    void reactivationKeepsTheKeyUse() throws SQLException {
        UUID token = retired("retired", at(24 * 30));
        UUID data = retired("retired", at(24 * 30));
        try (PreparedStatement ps = db.prepareStatement("UPDATE " + SCHEMA + ".edek_records_history SET key_use = 'token' WHERE edek_id = ?")) {
            ps.setObject(1, token);
            ps.executeUpdate();
        }
        if (!db.getAutoCommit()) {
            db.commit();
        }
        assertEquals(0, reactivate(token, 4), err());
        assertEquals(0, reactivate(data, 4), err());
        assertEquals("token", hot(token, "key_use"));
        assertEquals("data", hot(data, "key_use"));
    }

    private Object hot(UUID id, String column) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("SELECT " + column + " FROM " + SCHEMA + ".edek_records WHERE edek_id = ?")) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getObject(1) : null;
            }
        }
    }

    private long count(String table, UUID id) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("SELECT COUNT(*) FROM " + SCHEMA + "." + table + " WHERE edek_id = ?")) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    @Test
    void reactivateWrapsTheEscrowedDekUnderTheServiceKekAsARotatedRowWithADeadline() throws SQLException {
        UUID id = retired("retired", at(24 * 365));

        assertEquals(Commands.OK, reactivate(id, 4), err());

        assertEquals("rotated", hot(id, "rotation_status"));
        assertNull(hot(id, "current_dek_name"), "never current: encrypt can't pick it up");
        assertEquals("cards.q3", hot(id, "dek_name"));
        assertEquals(at(4).toInstant(), hotUntil(id).toInstant());
        assertEquals("s2", hot(id, "kek_version"), "wrapped with the service KEK's latest version");
        byte[] unwrapped = service.unwrap(Base64.getDecoder().decode((String) hot(id, "edek_blob")), "svc-kek", "s2");
        assertArrayEquals(DEK, unwrapped);
        assertEquals(1, count("break_glass_events", id));
        assertTrue(out().contains("\"event\":\"break_glass_audit\""));
        assertTrue(out().contains("\"action\":\"reactivate\""));
        assertTrue(out().contains("\"status\":\"success\""));
        assertTrue(out().contains("\"ticket\":\"INC-1001\""));
    }

    private OffsetDateTime hotUntil(UUID id) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("SELECT reactivated_until FROM " + SCHEMA + ".edek_records WHERE edek_id = ?")) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getObject(1, OffsetDateTime.class);
            }
        }
    }

    @Test
    void refusesWhatCantOrMustntComeBack() throws SQLException {
        UUID destroyed = retired("destroyed", null);
        UUID expired = retired("retired", at(-1));
        UUID twice = retired("retired", at(24 * 365));

        assertEquals(Commands.PROBLEMS, reactivate(destroyed, 4));
        assertEquals(Commands.PROBLEMS, reactivate(expired, 4));
        assertEquals(Commands.PROBLEMS, reactivate(UUID.randomUUID(), 4));
        assertEquals(Commands.OK, reactivate(twice, 4));
        assertEquals(Commands.PROBLEMS, reactivate(twice, 4), "already reactivated");
        assertEquals(Commands.USAGE, reactivate(retired("retired", at(24 * 365)), 25), "longer than 24 hours");

        assertEquals(0, count("edek_records", destroyed));
        assertEquals(0, count("edek_records", expired));
        assertEquals(1, count("break_glass_events", twice), "the refused second attempt left no event");
        assertTrue(err().contains("destroyed"));
        assertTrue(err().contains("escrow retention ended"));
        assertTrue(out().contains("\"status\":\"refused\""));
    }

    @Test
    void maxHoursFromSettingsLowersTheLimit() throws SQLException {
        breakGlass = new BreakGlass(config(2), db, service, escrow, new PrintStream(outBytes, true, StandardCharsets.UTF_8),
                Clock.fixed(NOW, ZoneOffset.UTC));
        UUID id = retired("retired", at(24 * 365));
        assertEquals(Commands.USAGE, reactivate(id, 3));
        assertEquals(Commands.OK, reactivate(id, 2));
    }

    @Test
    void endCutsTheReactivationShortAndOnlyOnce() throws SQLException {
        UUID id = retired("retired", at(24 * 365));
        reactivate(id, 8);

        assertEquals(Commands.OK, breakGlass.end(id, "ops.oncall", "done early", errStream()));
        assertEquals(NOW, hotUntil(id).toInstant(), "the service refuses it from now; its sweep removes the row");
        assertEquals(Commands.PROBLEMS, breakGlass.end(id, "ops.oncall", "again", errStream()));
    }

    @Test
    void statusShowsHistoryReactivationAndEvents() throws SQLException {
        UUID id = retired("retired", at(24 * 365));
        reactivate(id, 4);
        outBytes.reset();

        assertEquals(Commands.OK, breakGlass.status(id, errStream()));

        String s = out();
        assertTrue(s.contains("payments-svc / cards.q3, retired (escrow)"), s);
        assertTrue(s.contains("reactivated: " + at(4)), s);
        assertTrue(s.contains("ops.oncall, ticket INC-1001"), s);
        assertFalse(s.contains(Base64.getEncoder().encodeToString(DEK)), "never prints key material");
    }

    @Test
    void settingsNeedASeparateEscrowVaultAndAtMost24Hours() {
        Properties p = new Properties();
        p.setProperty("service.jdbc-url", "jdbc:postgresql://db/hsm");
        p.setProperty("service.user", "breakglass");
        p.setProperty("service.password-env", "BG_DB_PASSWORD");
        p.setProperty("service.crypto-schema", "hsm_crypto");
        p.setProperty("service.legacy-kek-name", "hsm-kek");
        p.setProperty("service.vault-url", "https://same.vault.azure.net");
        p.setProperty("service.credential", "default");
        p.setProperty("escrow.vault-url", "https://same.vault.azure.net");
        p.setProperty("escrow.credential", "default");
        p.setProperty("max-hours", "48");
        MigrateConfig.ConfigException e = assertThrows(MigrateConfig.ConfigException.class,
                () -> BreakGlassConfig.from(p, Map.of("BG_DB_PASSWORD", "x")));
        assertTrue(e.problems().contains("escrow.vault-url must be a separate vault from service.vault-url"), e.problems().toString());
        assertTrue(e.problems().contains("max-hours can't be more than 24"), e.problems().toString());

        p.setProperty("escrow.vault-url", "https://breakglass.vault.azure.net");
        p.remove("max-hours");
        assertEquals(24, BreakGlassConfig.from(p, Map.of("BG_DB_PASSWORD", "x")).maxHours());
    }

    @Test
    void commandLineNeedsAKnownCommandAndItsOptions() {
        ByteArrayOutputStream e = new ByteArrayOutputStream();
        PrintStream err = new PrintStream(e, true, StandardCharsets.UTF_8);
        PrintStream out = new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8);
        assertEquals(Commands.USAGE, EdekMigrate.run(new String[]{"break-glass"}, Map.of(), out, err));
        assertEquals(Commands.USAGE, EdekMigrate.run(new String[]{"break-glass", "restore", "--config", "x"}, Map.of(), out, err));
        assertEquals(Commands.USAGE, EdekMigrate.run(new String[]{"break-glass", "status"}, Map.of(), out, err));
        assertTrue(e.toString(StandardCharsets.UTF_8).contains("--config is required"));
    }
}
