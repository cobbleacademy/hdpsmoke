package com.hsm.edekmigrate;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Settings for {@code hsm-edek-migrate break-glass}: hsm-core's database and KEK vault
 * (the "service" side), and the separate vault that holds the break-glass escrow KEK.
 * The escrow vault is reached with the operator's own identity, activated in Azure PIM
 * for this one task; the service itself has no access to it.
 *
 * <pre>
 * service.jdbc-url, service.user, service.password-env, service.crypto-schema,
 * service.legacy-kek-name, service.vault-url, service.credential (+ its keys, as for migrate)
 * escrow.vault-url, escrow.credential (+ its keys; usually "default" for a PIM-activated operator)
 * max-hours        (default 24; a reactivation can never be longer)
 * </pre>
 */
public record BreakGlassConfig(
        String jdbcUrl,
        String user,
        String password,
        String cryptoSchema,
        String legacyKekName,
        String serviceVaultUrl,
        MigrateConfig.CredentialConfig serviceCredential,
        String escrowVaultUrl,
        MigrateConfig.CredentialConfig escrowCredential,
        int maxHours) {

    /** The longest reactivation the design allows; max-hours may only lower it. */
    public static final int HARD_MAX_HOURS = 24;

    @Override
    public String toString() {
        return "BreakGlassConfig[" + jdbcUrl + ", user=" + user + ", password=<redacted>, schema=" + cryptoSchema
                + ", service vault=" + serviceVaultUrl + ", escrow vault=" + escrowVaultUrl + ", max-hours=" + maxHours
                + "]";
    }

    public static BreakGlassConfig load(Path file, Map<String, String> env) throws IOException {
        Properties p = new Properties();
        try (Reader r = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            p.load(r);
        }
        return from(p, env);
    }

    public static BreakGlassConfig from(Properties p, Map<String, String> env) {
        List<String> problems = new ArrayList<>();
        String url = MigrateConfig.required(p, "service.jdbc-url", problems);
        String user = MigrateConfig.required(p, "service.user", problems);
        String password = MigrateConfig.fromEnv(p, "service.password-env", env, problems);
        String schema = MigrateConfig.identifier(p, "service.crypto-schema", null, problems);
        String legacy = MigrateConfig.required(p, "service.legacy-kek-name", problems);
        String serviceVault = vaultUrl(p, "service", problems);
        MigrateConfig.CredentialConfig serviceCred = MigrateConfig.credential("service", p, env, problems);
        String escrowVault = vaultUrl(p, "escrow", problems);
        MigrateConfig.CredentialConfig escrowCred = MigrateConfig.credential("escrow", p, env, problems);
        if (serviceVault != null && serviceVault.equals(escrowVault)) {
            problems.add("escrow.vault-url must be a separate vault from service.vault-url");
        }
        int maxHours = MigrateConfig.positiveInt(p, "max-hours", HARD_MAX_HOURS, problems);
        if (maxHours > HARD_MAX_HOURS) {
            problems.add("max-hours can't be more than " + HARD_MAX_HOURS);
        }
        if (!problems.isEmpty()) {
            throw new MigrateConfig.ConfigException(problems);
        }
        return new BreakGlassConfig(url, user, password, schema, legacy, serviceVault, serviceCred, escrowVault,
                escrowCred, maxHours);
    }

    private static String vaultUrl(Properties p, String side, List<String> problems) {
        String v = MigrateConfig.required(p, side + ".vault-url", problems);
        if (v != null && !v.startsWith("https://")) {
            problems.add(side + ".vault-url must start with https://");
        }
        return v;
    }
}
