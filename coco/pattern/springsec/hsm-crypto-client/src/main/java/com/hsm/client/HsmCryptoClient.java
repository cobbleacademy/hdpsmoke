package com.hsm.client;

import com.hsm.client.crypto.DekCache;
import com.hsm.client.fileformat.EncryptedFileReader;
import com.hsm.client.fileformat.EncryptedFileWriter;
import com.hsm.client.svc.SvcClient;
import com.hsm.client.svc.SvcConfig;
import com.hsm.crypto.DekManager;
import com.hsm.crypto.FipsBootstrap;
import com.hsm.crypto.TransportWrapper;

import javax.crypto.AEADBadTagException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.security.PrivateKey;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Stateful, embeddable client for hsm-core-service's bulk DEK endpoints
 * (POST /dek/issue, POST /dek/unwrap) -- the "other JVM applications import
 * this and call encrypt/decrypt directly" entry point this module exists
 * for. The caller owns this object's lifecycle: build one, keep it around
 * for as long as encrypt/decrypt calls are needed (it holds a DEK cache and
 * an HTTP connection, so it is not meant to be built fresh per call), and
 * {@link #close()} it when done -- same contract as any pooled resource.
 *
 * <p><b>DEK lifecycle, why this can't be stateless static methods:</b> a
 * caller repeatedly encrypting under the same {@code dekName} needs to reuse
 * that DEK, not mint a new one (and pay a fresh /dek/issue round-trip plus
 * an RSA-OAEP unwrap) on every single call -- the same reasoning
 * hsm-bulk-client's DbBulkJob/FileBulkJob already apply for their own bulk
 * runs. This class keeps its own, independent encrypt-side (by dekName) and
 * decrypt-side (by edek_id) caches -- separate instances of this client
 * never share cached key material.
 *
 * <p><b>Ciphertext format:</b> {@link #encrypt} returns the exact same
 * {@code "v1...."} packed-token format hsm-core-service's own /encrypt
 * produces -- directly decryptable via hsm-core-service's /decrypt with no
 * awareness this client exists, and vice versa (see FileBulkJob's own class
 * javadoc and CoreBulkFileInteropTest for the same interoperability
 * guarantee this class relies on).
 *
 * <p>Not thread-hostile -- the internal caches are concurrent-safe, so one
 * instance may be shared across threads -- but each instance is a single
 * logical connection to one SVC deployment as one app_id; use a separate
 * instance per (appId, SVC deployment) pair if an embedding application
 * needs to act as more than one.
 *
 * <p>Registers the BC-FIPS security provider itself (see FipsBootstrap) the
 * first time this class is loaded -- an embedding application should never
 * need to know that DekManager/TransportWrapper are BC-FIPS-backed
 * internally, let alone remember to register the provider before using
 * this. hsm-bulk-client's own CLI did this via a static initializer on its
 * entry point (ClientApplication); an embedded caller has no equivalent
 * single entry point, so this class takes over that responsibility itself.
 */
public class HsmCryptoClient implements AutoCloseable {

    static {
        FipsBootstrap.register();
    }

    /** How often the background sweeper checks for expired cache entries -- independent of the configured TTL, since the sweeper's job is to catch entries that are never accessed again after caching (getOrLoad's own lazy expiry check only fires on access). */
    private static final Duration SWEEP_INTERVAL = Duration.ofSeconds(60);

    private final SvcClient svcClient;
    private final PrivateKey privateKey;
    private final String appId;

    private final DekCache<String, CachedDek> encryptCacheByName;
    private final DekCache<UUID, CachedUnwrappedDek> decryptCacheByEdekId;
    private final ScheduledExecutorService sweeper;

    private volatile boolean closed = false;

    /** Package-visible (not private) so HsmCryptoClientTest can inject a fake SvcClient -- no other reason to widen this. */
    HsmCryptoClient(SvcClient svcClient, PrivateKey privateKey, String appId, int dekCacheMaxSize, Duration dekCacheTtl) {
        this.svcClient = svcClient;
        this.privateKey = privateKey;
        this.appId = appId;
        this.encryptCacheByName = new DekCache<>(dekCacheMaxSize, dekCacheTtl, CachedDek::dek);
        this.decryptCacheByEdekId = new DekCache<>(dekCacheMaxSize, dekCacheTtl, CachedUnwrappedDek::dek);
        this.sweeper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "hsm-crypto-client-dek-cache-sweeper");
            t.setDaemon(true);
            return t;
        });
        this.sweeper.scheduleAtFixedRate(this::sweepExpired, SWEEP_INTERVAL.toSeconds(), SWEEP_INTERVAL.toSeconds(), TimeUnit.SECONDS);
    }

    private void sweepExpired() {
        try {
            encryptCacheByName.evictExpired();
            decryptCacheByEdekId.evictExpired();
        } catch (Exception e) {
            // Never let a sweep failure kill the scheduler -- next tick just retries.
        }
    }

    /**
     * A client from an existing {@link SvcConfig}, for callers that already bind one
     * (hsm-bulk-client). Uses the builder's default cache size and TTL.
     */
    public static HsmCryptoClient fromConfig(SvcConfig config) {
        if (config.privateKeyPem() == null || config.privateKeyPem().isBlank()) {
            throw new IllegalStateException("svc.private-key-pem is required -- unwraps what SVC returns from /dek/issue and /dek/unwrap");
        }
        Builder defaults = new Builder();
        return new HsmCryptoClient(new SvcClient(config), TransportWrapper.parsePrivateKeyPem(config.privateKeyPem()),
                config.appId(), defaults.dekCacheMaxSize, defaults.dekCacheTtl);
    }

    public static Builder builder() {
        return new Builder();
    }

    /**
     * ownerAppId is the record's permanent owner -- NOT necessarily this
     * client's own configured appId once a grant-authorized cross-app
     * dek_name reuse is in play. Must be used as the AES-GCM AAD, never
     * this.appId -- see SvcClient.IssueResult's javadoc for the full
     * reasoning and the confirmed bug this field exists to avoid.
     */
    private record CachedDek(UUID edekId, String ownerAppId, byte[] dek) {
    }

    /** Decrypt-side cache entry -- ownerAppId is required as the AES-GCM AAD, same reasoning as CachedDek. */
    private record CachedUnwrappedDek(String ownerAppId, byte[] dek) {
    }

    public static class HsmCryptoClientException extends RuntimeException {
        public HsmCryptoClientException(String message) {
            super(message);
        }

        public HsmCryptoClientException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /**
     * hsm-core answered that the DEK was retired under its name's expiry policy (HTTP 410
     * on /decrypt, or a {@code key_retired:} / {@code key_destroyed:} item on
     * /dek/unwrap). Retrying won't help. {@code key_retired} can be brought back for a
     * few hours with break-glass (escrow); {@code key_destroyed} can't.
     */
    public static class KeyGoneException extends HsmCryptoClientException {
        public static final String KEY_RETIRED = "key_retired";
        public static final String KEY_DESTROYED = "key_destroyed";

        private final String error;

        public KeyGoneException(String error, String message) {
            super(message);
            this.error = error;
        }

        /** {@link #KEY_RETIRED} or {@link #KEY_DESTROYED}. */
        public String error() {
            return error;
        }

        /** Whether break-glass could bring the key back (escrowed, not yet destroyed). */
        public boolean recoverable() {
            return KEY_RETIRED.equals(error);
        }

        /** The exception for an unwrap item's error detail, or null when the detail isn't a 410 reason. */
        static KeyGoneException fromDetail(String detail) {
            if (detail == null) {
                return null;
            }
            for (String error : new String[]{KEY_RETIRED, KEY_DESTROYED}) {
                if (detail.startsWith(error)) {
                    return new KeyGoneException(error, "dek/unwrap failed: " + detail);
                }
            }
            return null;
        }
    }

    // ---- encrypt ----

    /** Mints a fresh DEK for this call -- unset-dekName default, DEK-per-call, unchanged. */
    public String encrypt(byte[] plaintext) {
        return encrypt(plaintext, null, null);
    }

    /** Reuses the current DEK for dekName if one has already been issued by this client instance, else mints and caches one. */
    public String encrypt(byte[] plaintext, String dekName) {
        return encrypt(plaintext, dekName, null);
    }

    public String encrypt(byte[] plaintext, String dekName, String dataClassification) {
        checkOpen();
        boolean named = dekName != null && !dekName.isBlank();
        CachedDek cached = named
                ? encryptCacheByName.getOrLoad(dekName, name -> issueOne(name, dataClassification))
                : issueOne(null, dataClassification);

        DekManager.EncryptResult encrypted = DekManager.encrypt(plaintext, cached.dek(), cached.ownerAppId());
        return DekManager.packToken(cached.edekId(), encrypted.iv(), encrypted.tag(), encrypted.ciphertext());
    }

    /** UTF-8 convenience overload of {@link #encrypt(byte[])}. */
    public String encrypt(String plaintext) {
        return encrypt(plaintext.getBytes(StandardCharsets.UTF_8), null, null);
    }

    /** UTF-8 convenience overload of {@link #encrypt(byte[], String)}. */
    public String encrypt(String plaintext, String dekName) {
        return encrypt(plaintext.getBytes(StandardCharsets.UTF_8), dekName, null);
    }

    /** UTF-8 convenience overload of {@link #encrypt(byte[], String, String)}. */
    public String encrypt(String plaintext, String dekName, String dataClassification) {
        return encrypt(plaintext.getBytes(StandardCharsets.UTF_8), dekName, dataClassification);
    }

    private CachedDek issueOne(String dekName, String dataClassification) {
        List<SvcClient.IssueResult> results = svcClient.issue(
                List.of(new SvcClient.IssueItem("encrypt", dataClassification, dekName)));
        SvcClient.IssueResult result = results.get(0);
        if (!"success".equals(result.status())) {
            throw new HsmCryptoClientException("dek/issue failed: " + result.detail());
        }
        byte[] dek = TransportWrapper.unwrap(Base64.getDecoder().decode(result.wrappedDekB64()), privateKey);
        return new CachedDek(result.edekId(), result.ownerAppId(), dek);
    }

    // ---- decrypt ----

    /**
     * Single form, not multiple overloads -- unlike encrypt (which has a real
     * fresh-vs-reuse distinction), the packed ciphertext token already carries
     * everything (edek_id, iv, tag, ciphertext) needed to decrypt it, the same
     * design reason hsm-core-service's own /decrypt takes one field.
     */
    public byte[] decrypt(String ciphertextToken) {
        checkOpen();
        DekManager.UnpackedToken unpacked = DekManager.unpackToken(ciphertextToken);
        CachedUnwrappedDek cached = decryptCacheByEdekId.getOrLoad(unpacked.edekId(), this::unwrapOne);
        try {
            return DekManager.decrypt(unpacked.ciphertext(), unpacked.tag(), unpacked.iv(), cached.dek(), cached.ownerAppId());
        } catch (AEADBadTagException e) {
            throw new HsmCryptoClientException("ciphertext authentication failed: tampered or corrupt", e);
        }
    }

    /** UTF-8 convenience overload of {@link #decrypt(String)}. */
    public String decryptToString(String ciphertextToken) {
        return new String(decrypt(ciphertextToken), StandardCharsets.UTF_8);
    }

    /** A named DEK as hsm-core resolves it now, with the name's V16 policy (null fields from an older hsm-core). */
    public record NamedDek(String dekName, UUID edekId, String ownerAppId, String rotationPolicy, String validUntil) {
    }

    /**
     * hsm-core's current DEK for {@code dekName} (minting one if the name has none),
     * with its rotation policy and, for a calendar name, its window end. The wrapped
     * DEK in the answer is discarded; use {@link #unwrapDek} for the key itself.
     */
    public NamedDek currentNamedDek(String dekName) {
        return currentNamedDek(dekName, null);
    }

    /** {@link #currentNamedDek(String)} for a key of one use (data, token or surrogate): hsm-core refuses any other. */
    public NamedDek currentNamedDek(String dekName, String keyUse) {
        checkOpen();
        SvcClient.IssueResult r = svcClient.issueWithPolicy(List.of(new SvcClient.IssueItem("named-dek", null, dekName, keyUse))).get(0);
        if (!"success".equals(r.status())) {
            throw new HsmCryptoClientException("dek/issue failed for '" + dekName + "': " + r.detail());
        }
        return new NamedDek(dekName, r.edekId(), r.ownerAppId(), r.rotationPolicy(), r.validUntil());
    }

    /**
     * What hsm-core says about a DEK (V17). keyUse is null from an older hsm-core;
     * expiryMode is null when nothing will retire this DEK.
     */
    public record KeyInfo(UUID edekId, String keyUse, String dekName, String rotationPolicy, String validUntil,
                          String expiryMode, Integer graceDays) {
    }

    /**
     * Checks that {@code edekId} can be used as {@code keyUse} (data, token or surrogate)
     * and returns its details. Throws when it can't, or {@link KeyGoneException} when it
     * has been retired. One /dek/unwrap call; the wrapped DEK in the answer is discarded.
     */
    public KeyInfo keyInfo(UUID edekId, String keyUse) {
        checkOpen();
        SvcClient.UnwrapResult r = svcClient.unwrapWithPolicy(List.of(new SvcClient.UnwrapItem("key-info", edekId, keyUse))).get(0);
        if (!"success".equals(r.status())) {
            throw unwrapFailed(r.detail());
        }
        return new KeyInfo(edekId, r.keyUse(), r.dekName(), r.rotationPolicy(), r.validUntil(), r.expiryMode(), r.graceDays());
    }

    private static HsmCryptoClientException unwrapFailed(String detail) {
        KeyGoneException gone = KeyGoneException.fromDetail(detail);
        return gone != null ? gone : new HsmCryptoClientException("dek/unwrap failed: " + detail);
    }

    /**
     * The raw DEK for {@code edekId}, through the same decrypt cache (one /dek/unwrap
     * per edek_id per TTL). For callers that derive their own keys from a named DEK,
     * such as de-identification's tokenize and surrogate keys
     * ({@code com.hsm.client.deid.TokenKeyProvider}). Returns a private copy: the
     * caller must zero it ({@code DekManager.zeroDek}) when done.
     */
    public byte[] unwrapDek(UUID edekId) {
        checkOpen();
        CachedUnwrappedDek cached = decryptCacheByEdekId.getOrLoad(edekId, this::unwrapOne);
        return stableCopy(cached.dek(), () -> decryptCacheByEdekId.getOrLoad(edekId, this::unwrapOne).dek());
    }

    private CachedUnwrappedDek unwrapOne(UUID edekId) {
        List<SvcClient.UnwrapResult> results = svcClient.unwrap(List.of(new SvcClient.UnwrapItem("decrypt", edekId)));
        SvcClient.UnwrapResult result = results.get(0);
        if (!"success".equals(result.status())) {
            throw unwrapFailed(result.detail());
        }
        byte[] dek = TransportWrapper.unwrap(Base64.getDecoder().decode(result.wrappedDekB64()), privateKey);
        return new CachedUnwrappedDek(result.ownerAppId(), dek);
    }

    // ---- files (chunked layout, see EncryptedFileFormat / java/docs/FILE_FORMAT.md) ----

    /**
     * Encrypts a whole stream into the chunked file layout. dekName null/blank mints a
     * DEK for this file alone; set it to share one DEK across a data set (see
     * BULK_OPERATIONS.md "Key scope for high-volume file sets").
     */
    public EncryptedFileWriter.Result encryptFile(InputStream plaintext, OutputStream out, String dekName,
                                                  EncryptedFileWriter.Options options) {
        checkOpen();
        boolean named = dekName != null && !dekName.isBlank();
        CachedDek cached = named
                ? encryptCacheByName.getOrLoad(dekName, name -> issueOne(name, null))
                : issueOne(null, null);
        byte[] dek = named ? stableCopy(cached.dek(), () -> encryptCacheByName.getOrLoad(dekName, name -> issueOne(name, null)).dek()) : cached.dek();
        try {
            return EncryptedFileWriter.write(plaintext, out, cached.edekId(), dek, cached.ownerAppId(), options);
        } finally {
            DekManager.zeroDek(dek);
        }
    }

    /** Reads only the header -- lets a caller inspect file_id/version before any key is resolved or chunk decrypted. */
    public EncryptedFileReader.Session openEncryptedFile(InputStream in, EncryptedFileReader.Limits limits) {
        checkOpen();
        return EncryptedFileReader.open(in, limits);
    }

    /**
     * Decrypts the rest of an opened file into out. The DEK comes from this client's
     * decrypt cache (one /dek/unwrap per edek_id per TTL), copied for the duration of
     * the read so a cache eviction mid-file can't zero the key under a long stream.
     */
    public EncryptedFileReader.ReadResult decryptFile(EncryptedFileReader.Session session, OutputStream out) {
        checkOpen();
        UUID edekId = session.header().edekId();
        CachedUnwrappedDek cached = decryptCacheByEdekId.getOrLoad(edekId, this::unwrapOne);
        byte[] dek = stableCopy(cached.dek(), () -> decryptCacheByEdekId.getOrLoad(edekId, this::unwrapOne).dek());
        try {
            return session.decryptTo(out, dek, cached.ownerAppId());
        } finally {
            DekManager.zeroDek(dek);
        }
    }

    public EncryptedFileReader.ReadResult decryptFile(InputStream in, OutputStream out) {
        return decryptFile(openEncryptedFile(in, EncryptedFileReader.Limits.DEFAULT), out);
    }

    /**
     * Private copy of a cached DEK. If the cache zeroed the entry between lookup and
     * copy (TTL sweep racing this call), reload once instead of decrypting with an
     * all-zero key -- which would surface as a false "tampered" failure.
     */
    private static byte[] stableCopy(byte[] cachedDek, Supplier<byte[]> reload) {
        byte[] copy = cachedDek.clone();
        if (isAllZero(copy)) {
            copy = reload.get().clone();
        }
        return copy;
    }

    private static boolean isAllZero(byte[] b) {
        int acc = 0;
        for (byte x : b) {
            acc |= x;
        }
        return acc == 0;
    }

    // ---- lifecycle ----

    private void checkOpen() {
        if (closed) {
            throw new IllegalStateException("HsmCryptoClient is closed");
        }
    }

    /** Stops the background cache sweeper and zeroes every cached DEK. Idempotent; safe to call more than once. */
    @Override
    public void close() {
        closed = true;
        sweeper.shutdownNow();
        encryptCacheByName.clear();
        decryptCacheByEdekId.clear();
    }

    // ---- builder ----

    public static final class Builder {
        private String baseUrl;
        private String apiV1Prefix = SvcConfig.DEFAULT_API_V1_PREFIX;
        private String apiV2Prefix = SvcConfig.DEFAULT_API_V2_PREFIX;
        private SvcConfig.ApiVersion apiVersion = SvcConfig.ApiVersion.V1;
        private String appId;
        private String privateKeyPem;
        private SvcConfig.AuthMode authMode;
        private String staticToken;
        private String azureTokenScope;
        private String signingKeyPem;
        private String selfSignedAudience;
        private String mtlsCertPem;
        private String mtlsKeyPem;
        private int dekCacheMaxSize = 1000;
        private Duration dekCacheTtl = Duration.ofMinutes(30);
        private Supplier<String> correlationId;

        private Builder() {
        }

        /**
         * Optional: the id of the caller's current request (e.g. from its MDC), sent to
         * SVC as X-Correlation-Id so SVC logs/audits each call under the same id as the
         * caller -- see SvcClient. Read on the calling thread at every call; blank or
         * null sends nothing. Unset (the default) leaves requests exactly as before.
         */
        public Builder correlationId(Supplier<String> correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        /** Defaults to "/api/sensec/hsm/v1" -- must match SVC's own hsm.service.api-v1-prefix. */
        public Builder apiV1Prefix(String apiV1Prefix) {
            this.apiV1Prefix = apiV1Prefix;
            return this;
        }

        /** Defaults to "/api/sensec/hsm/v2" -- must match SVC's own hsm.service.api-v2-prefix. Only used with apiVersion(V2). */
        public Builder apiV2Prefix(String apiV2Prefix) {
            this.apiV2Prefix = apiV2Prefix;
            return this;
        }

        /**
         * Which SVC API version to call. Defaults to V1 (snake_case, apiV1Prefix) -- the
         * behavior before v2 existed. V2 calls apiV2Prefix with camelCase JSON. Both
         * versions share the same data: a ciphertext encrypted through either decrypts
         * through either.
         */
        public Builder apiVersion(SvcConfig.ApiVersion apiVersion) {
            this.apiVersion = apiVersion;
            return this;
        }

        public Builder appId(String appId) {
            this.appId = appId;
            return this;
        }

        /** PKCS#8 PEM -- the private half of the public key registered on app_registrations.public_key_pem for appId. Used locally to unwrap what SVC returns; never sent anywhere. Required regardless of auth mode. */
        public Builder privateKeyPem(String privateKeyPem) {
            this.privateKeyPem = privateKeyPem;
            return this;
        }

        /** A fixed bearer token, sent as-is on every call. Fine for demo/mock-mode tokens (never expire); a real Azure AD JWT here would expire mid-session. */
        public Builder staticToken(String token) {
            this.authMode = SvcConfig.AuthMode.STATIC;
            this.staticToken = token;
            return this;
        }

        /** Acquires a fresh Azure AD access token before each call via Workload Identity/Managed Identity/DefaultAzureCredential -- see AzureAdTokenProvider. scope must match SVC's own Azure AD app registration's exposed scope. */
        public Builder azureAdToken(String scope) {
            this.authMode = SvcConfig.AuthMode.AZURE_AD;
            this.azureTokenScope = scope;
            return this;
        }

        /**
         * Locally signs a short-lived bearer assertion with signingKeyPem instead of
         * acquiring a token from an external IdP -- "renewal" is pure local
         * computation, never a network call. See SelfSignedJwtTokenProvider.
         * signingKeyPem is PKCS#8 PEM, the private half of the key registered on
         * app_registrations.signing_public_key_pem (or public_key_pem, on the legacy
         * one-keypair fallback). audience must match SVC's own hsm.jwt.audience;
         * null/blank defaults to "hsm-core-service".
         */
        public Builder selfSignedJwt(String signingKeyPem, String audience) {
            this.authMode = SvcConfig.AuthMode.SELF_SIGNED_JWT;
            this.signingKeyPem = signingKeyPem;
            this.selfSignedAudience = audience;
            return this;
        }

        public Builder selfSignedJwt(String signingKeyPem) {
            return selfSignedJwt(signingKeyPem, null);
        }

        /**
         * Authenticates at the TLS handshake with a client certificate instead of a
         * bearer token -- see SelfIssuedRoutingJwtValidator's server-side counterpart,
         * MtlsAppIdAuthenticationFilter. No Authorization header is sent in this mode
         * at all. certPem's SHA-256 fingerprint must match what's registered on
         * app_registrations.mtls_cert_fingerprint for appId (POST /admin/apps/mtls-cert);
         * keyPem is PKCS#8 PEM, the private key matching certPem, never sent anywhere.
         * Fully optional and independent of the other three modes -- an app not using
         * mTLS is unaffected either way.
         */
        public Builder mtls(String certPem, String keyPem) {
            this.authMode = SvcConfig.AuthMode.MTLS;
            this.mtlsCertPem = certPem;
            this.mtlsKeyPem = keyPem;
            return this;
        }

        /**
         * Caps how many distinct DEKs (per cache -- encrypt-by-name and decrypt-by-edek_id
         * are sized independently) may be resident in memory at once. Default 1000.
         * Bounds worst-case exposure if this process's memory is ever dumped -- see
         * AUTHORIZATION.md's "mTLS does not address client-side DEK memory exposure".
         * Lower this for a caller handling many distinct dekNames/edek_ids where tighter
         * bounding matters more than avoiding occasional re-issue/re-unwrap round trips.
         */
        public Builder dekCacheMaxSize(int dekCacheMaxSize) {
            this.dekCacheMaxSize = dekCacheMaxSize;
            return this;
        }

        /**
         * How long a cached DEK may sit in memory before being zeroed and evicted,
         * even if still being actively reused. Default 30 minutes. A background
         * sweeper checks every 60 seconds, so actual exposure time is at most
         * ttl + 60s, not just ttl. Shortening this trades more frequent
         * /dek/issue-and-/dek/unwrap round trips for a smaller exposure window.
         */
        public Builder dekCacheTtl(Duration dekCacheTtl) {
            this.dekCacheTtl = dekCacheTtl;
            return this;
        }

        public HsmCryptoClient build() {
            if (baseUrl == null || baseUrl.isBlank()) {
                throw new IllegalStateException("baseUrl is required");
            }
            if (appId == null || appId.isBlank()) {
                throw new IllegalStateException("appId is required");
            }
            if (authMode == null) {
                throw new IllegalStateException("exactly one of staticToken(...)/azureAdToken(...)/selfSignedJwt(...)/mtls(...) is required");
            }
            if (privateKeyPem == null || privateKeyPem.isBlank()) {
                throw new IllegalStateException("privateKeyPem is required -- unwraps what SVC returns from /dek/issue and /dek/unwrap");
            }
            PrivateKey privateKey = TransportWrapper.parsePrivateKeyPem(privateKeyPem);
            SvcConfig config = new SvcConfig(
                    baseUrl, apiV1Prefix, appId, authMode,
                    staticToken, azureTokenScope,
                    1, // dekBatchMaxItems -- unused: this client always issues exactly one item per call
                    privateKeyPem, signingKeyPem, selfSignedAudience,
                    mtlsCertPem, mtlsKeyPem,
                    apiVersion, apiV2Prefix);
            SvcClient svcClient = new SvcClient(config, correlationId);
            return new HsmCryptoClient(svcClient, privateKey, appId, dekCacheMaxSize, dekCacheTtl);
        }
    }
}
