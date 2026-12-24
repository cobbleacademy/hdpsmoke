package com.hsm.core.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

/**
 * Typed binding for the service's configuration, mirroring app/config.py's
 * {@code Settings}. The underlying env var names are preserved exactly (see
 * application.yml's {@code ${ENV_VAR:default}} placeholders feeding the
 * {@code hsm.*} properties below) so existing Helm charts / .env files keep
 * working unmodified.
 */
@ConfigurationProperties(prefix = "hsm")
public record HsmProperties(
        boolean demoMode,
        boolean skipAkv,
        Azure azure,
        Database database,
        Jwt jwt,
        Service service,
        Splunk splunk,
        Pbac pbac,
        KekRotation kekRotation,
        KekExpiry kekExpiry,
        NamedDekRotation namedDekRotation,
        Redis redis,
        DekCache dekCache,
        ClassificationGovernance classificationGovernance,
        DekNameRegistration dekNameRegistration,
        DekRetirement dekRetirement,
        BreakGlass breakGlass,
        KeyUseCheck keyUse
) {

    public record Azure(
            String clientId,
            String tenantId,
            // Optional. Unset (default) -- credential resolution stays federation-only
            // (Workload Identity / Managed Identity), never touching a static secret.
            // Set -- explicit App Registration client-secret auth, tried before the
            // Managed Identity/IMDS fallback (see AzureKeyVaultKekClient.buildCredential).
            // Credential-shaped: must come from a Kubernetes Secret, never a ConfigMap.
            String clientSecret,
            String keyvaultUrl,
            String kekName,
            String kekVersion,
            String keyvaultSecretUrl
    ) {
    }

    /**
     * cryptoSchema/accessSchema (CRYPTO_SCHEMA/ACCESS_SCHEMA) default to "public".
     * Flyway creates edek_records/kek_registry in the crypto schema and the
     * registrations/grants tables in the access schema. JPA entities carry no
     * explicit @Table(schema=...), so the app finds them through the connection's
     * search_path, which spring.datasource.hikari.connection-init-sql in
     * application.yml sets to "crypto, access" on every pooled connection
     * (Flyway's included). The connecting role's own search_path doesn't matter.
     * Neither value may be empty: an empty env var overrides the default.
     */
    public record Database(
            String url,
            String demoUrl,
            boolean sslEnabled,
            String sslCaCert,
            String cryptoSchema,
            String accessSchema
    ) {
    }

    /**
     * audience/issuer each accept a comma-separated list of exact values, not just
     * one -- a single Azure AD app registration legitimately produces tokens with
     * different aud/iss depending on which credential path acquired them (v1.0
     * endpoint: aud=client-id GUID, iss=https://sts.windows.net/{tenant}/; v2.0
     * endpoint: aud=App ID URI, iss=https://login.microsoftonline.com/{tenant}/v2.0).
     * RsaJwtValidator accepts a token whose aud/iss matches ANY one of the listed
     * values -- still an explicit allow-list, not a wildcard/pattern match.
     */
    public record Jwt(
            String publicKeyPem,
            String jwksUrl,
            String audience,
            String issuer
    ) {
    }

    /**
     * {@code apiV1Prefix} serves the snake_case contract, {@code apiV2Prefix} the same
     * endpoints in camelCase (ApiVersionJsonConfig). Every endpoint, access rule and auth
     * filter covers both -- see {@link #apiPrefixes()}.
     */
    public record Service(
            String env,
            String logLevel,
            String apiV1Prefix,
            String apiV2Prefix,
            String apiV1DeprecatedAt,  // ISO date or blank -- V1DeprecationHeaders
            String apiV1SunsetAt,      // ISO date or blank -- V1DeprecationHeaders
            int batchMaxItems,
            int batchExecutorPoolSize,
            int dekBatchMaxItems
    ) {
        /** Both API prefixes, v1 first. Anything that builds per-path rules must cover each one. */
        public List<String> apiPrefixes() {
            return List.of(apiV1Prefix, apiV2Prefix);
        }
    }

    public record Splunk(
            boolean enabled,
            String hecUrl,
            String hecToken,
            String index,
            String source,
            String sourcetype,
            boolean verifySsl,
            int batchSize,
            int flushIntervalSeconds,
            int maxQueueSize,         // HEC queue bound; oldest events dropped (still on stdout) beyond it
            int shutdownFlushSeconds  // how long shutdown keeps sending queued events
    ) {
    }

    public record Pbac(
            boolean enabled,
            String plainidUrl,
            String plainidApiKeySecretName,
            int cacheTtlSeconds,
            boolean failOpen,
            double httpTimeoutSeconds,
            String integrationConfigPath
    ) {
    }

    public record KekRotation(
            String cron,
            boolean enabled
    ) {
    }

    /**
     * KEK expiry monitoring (see KekExpiryMonitor). cron/enabled drive the daily
     * kek_expiry_check log; warnDays is how close to expiry a KEK counts as
     * "expiring"; cacheTtlSeconds is how long /admin/health(/details) reuses the last
     * Key Vault lookup instead of calling Key Vault on every probe.
     */
    public record KekExpiry(
            String cron,
            boolean enabled,
            int warnDays,
            int cacheTtlSeconds
    ) {
    }

    /**
     * Time/policy-driven, not usage-count-driven -- SVC/hsm-core-service has no
     * visibility into how many individual values a caller actually encrypts with a
     * DEK it was handed (that happens client-side), so a lookup counter could never
     * be a trustworthy usage measure. Bounding the *age* a named DEK stays current
     * sidesteps that gap entirely instead of trying to solve it.
     */
    public record NamedDekRotation(
            String cron,
            boolean enabled,
            int maxAgeHours
    ) {
    }

    /**
     * Retires rotated named DEKs whose kek_registry policy sets an expiry_mode, once
     * their grace period has ended: moves them to edek_records_history (shred or
     * escrow), destroys escrow copies whose retention has ended, and ends expired
     * break-glass reactivations (V16, DekRetirementService). Defaults apply to
     * registry rows that leave grace_days / escrow_retention_days unset.
     */
    public record DekRetirement(
            String cron,
            boolean enabled,
            int defaultGraceDays,
            int defaultEscrowRetentionDays
    ) {
    }

    /**
     * Escrow side of break-glass (V16). Off by default: with enabled=false a
     * kek_registry row may not choose expiry_mode=escrow. escrowPublicKeyPem is the
     * public half of the break-glass KEK (an RSA key in a separate vault or HSM);
     * the service only ever wraps with it and has no way to unwrap. Reactivation is
     * the out-of-band hsm-edek-migrate break-glass command, under an Azure PIM role.
     */
    public record BreakGlass(
            boolean enabled,
            String escrowKekName,
            String escrowKekVersion,
            String escrowPublicKeyPem
    ) {
    }

    public record Redis(
            String url
    ) {
    }

    public record DekCache(
            boolean enabled,
            int ttlSeconds,
            String cekCurrentKeySecretName,
            String cekAlphaSecretName,
            String cekBetaSecretName,
            String excludedClassifications,
            int reloadIntervalSeconds
    ) {
    }

    /**
     * Phase 1 (enforce=false, default)/Phase 2 (enforce=true) toggle for
     * ClassificationGovernanceService -- see V15's migration comment and
     * that class's own javadoc. Defaults to false deliberately: flipping to
     * true the moment app_classification_grants exists would reject every
     * app that hasn't been backfilled into it yet, the same "would break
     * every existing app" concern V11's kek_registry javadoc already
     * documents for an analogous rollout. Flip only after shadow-mode
     * logging has been used to backfill real usage.
     */
    public record ClassificationGovernance(
            boolean enforce
    ) {
    }

    /**
     * DekNameRegistrationService: must a dek_name be registered (an exact
     * (app_id, dek_name) kek_registry row) before an app first uses it?
     * off: no check (behaviour before this setting). shadow (default): an
     * unregistered first use is logged and audited, and allowed. enforce: it is
     * refused with 403. Run shadow first, register what it reports, then enforce.
     * A name can be registered to one app only (POST /admin/kek-registry answers
     * 409 otherwise), so the row also makes the name that app's. This replaced
     * hsm.dek-name-reservation.enforce, which is no longer read.
     */
    public record DekNameRegistration(
            Mode mode
    ) {
        public enum Mode { OFF, SHADOW, ENFORCE }

        public DekNameRegistration {
            mode = mode == null ? Mode.SHADOW : mode;
        }
    }

    /**
     * KeyUseService (V17): may a DEK be used for something other than its key_use
     * (data, token or surrogate)? off: no check. warn: logged and audited, allowed.
     * enforce (default): refused with 422. /decrypt is never checked.
     */
    public record KeyUseCheck(
            Mode mode
    ) {
        public enum Mode { OFF, WARN, ENFORCE }

        public KeyUseCheck {
            mode = mode == null ? Mode.ENFORCE : mode;
        }
    }
}
