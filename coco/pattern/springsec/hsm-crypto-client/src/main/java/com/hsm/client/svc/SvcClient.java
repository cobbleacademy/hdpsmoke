package com.hsm.client.svc;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.hsm.crypto.TransportWrapper;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * HTTP client for SVC (hsm-core-service)'s POST /dek/issue and POST /dek/unwrap --
 * same request pattern already proven in BulkVsBatchBenchmark.postJson()
 * (java.net.http.HttpClient, Authorization: Bearer + X-App-ID headers), generalized
 * into typed request/response records instead of raw JSON node manipulation, since
 * this is the real client module, not a benchmark script.
 *
 * <p>Wire format follows {@link SvcConfig#apiVersion()}: snake_case on v1 (SVC's
 * spring.jackson.property-naming-strategy), camelCase -- the record component names
 * themselves -- on v2. Request/response records serialize/deserialize directly either
 * way, no manual field-name mapping needed.
 */
public class SvcClient {

    // Unknown response fields are ignored: hsm-core may add optional fields (contract
    // C10 "additive"), and a reader must not fail on them (COMPATIBILITY_CONTRACT.md
    // "ship readers first").
    private static final ObjectMapper V1_MAPPER = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    private static final ObjectMapper V2_MAPPER = new ObjectMapper()
            .configure(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private final ObjectMapper mapper;

    private final HttpClient http;
    private final SvcConfig config;
    /** Null only for authMode=MTLS -- that mode authenticates at the TLS handshake, not via a bearer token, so no Authorization header is sent at all. */
    private final TokenProvider tokenProvider;
    /** Null when the caller has no request of its own to correlate with -- see the two-arg constructor. */
    private final Supplier<String> correlationId;

    /** Header SVC (hsm-core-service) reads its correlation id from, and echoes back. */
    public static final String CORRELATION_ID_HEADER = "X-Correlation-Id";

    public SvcClient(SvcConfig config) {
        this(config, null);
    }

    /**
     * {@code correlationId}, when it returns a non-blank value at call time, is sent
     * as {@value #CORRELATION_ID_HEADER} on every call to SVC, so SVC logs and audits
     * the call under the caller's own request id instead of minting a new one: one
     * user request, one id, across both services. Called on the thread making the
     * call -- e.g. a supplier reading the caller's MDC. SVC validates the value
     * ({@code [A-Za-z0-9._:-]{1,128}}) and replaces anything else with a UUID.
     */
    public SvcClient(SvcConfig config, Supplier<String> correlationId) {
        this.config = config;
        this.mapper = config.apiVersion() == SvcConfig.ApiVersion.V2 ? V2_MAPPER : V1_MAPPER;
        this.correlationId = correlationId;
        this.tokenProvider = switch (config.authMode() == null ? SvcConfig.AuthMode.STATIC : config.authMode()) {
            case STATIC -> new StaticTokenProvider(config.token());
            case AZURE_AD -> new AzureAdTokenProvider(config.azureTokenScope());
            case SELF_SIGNED_JWT -> new SelfSignedJwtTokenProvider(
                    TransportWrapper.parsePrivateKeyPem(config.signingPrivateKeyPem()),
                    config.appId(),
                    config.selfSignedAudience());
            case MTLS -> null;
        };
        this.http = buildHttpClient(config);
    }

    /**
     * Builds two independent, orthogonal TLS behaviors from config: whether this
     * client trusts SVC's own presented certificate (SVC_INSECURE_TLS env var --
     * deliberately not a config field, so it can never be checked into a job.yml
     * and silently ship; testing/throwaway-deployment escape hatch only, prefer
     * importing the real certificate into the JVM's trust store instead), and
     * whether this client presents its own certificate during the handshake
     * (authMode=MTLS -- config.mtlsCertPem/mtlsKeyPem). Either, both, or neither
     * may apply to a given SvcClient instance.
     */
    private static HttpClient buildHttpClient(SvcConfig config) {
        HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5));
        boolean insecure = Boolean.parseBoolean(System.getenv("SVC_INSECURE_TLS"));
        boolean mtls = config.authMode() == SvcConfig.AuthMode.MTLS;
        if (!insecure && !mtls) {
            return builder.build();
        }
        try {
            KeyManager[] keyManagers = mtls
                    ? MtlsSupport.buildKeyManagers(config.mtlsCertPem(), config.mtlsKeyPem())
                    : null;
            TrustManager[] trustManagers = null;
            if (insecure) {
                System.err.println("WARNING: SVC_INSECURE_TLS=true -- TLS certificate verification to SVC is DISABLED. Testing only.");
                trustManagers = new TrustManager[]{ new X509TrustManager() {
                    public void checkClientTrusted(X509Certificate[] chain, String authType) { }
                    public void checkServerTrusted(X509Certificate[] chain, String authType) { }
                    public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
                } };
            }
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(keyManagers, trustManagers, new SecureRandom());
            builder.sslContext(sslContext);
            if (insecure) {
                SSLParameters sslParameters = new SSLParameters();
                sslParameters.setEndpointIdentificationAlgorithm(""); // also skip hostname verification
                builder.sslParameters(sslParameters);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Failed to configure TLS (SVC_INSECURE_TLS and/or authMode=MTLS)", e);
        }
        return builder.build();
    }

    /**
     * name is optional -- see SvcConfig's javadoc / ClientProperties.Db.ColumnMapping.dekName's javadoc for what it does.
     * keyUse (V17: data, token or surrogate) is what the DEK will be used for; hsm-core refuses a DEK of another use,
     * and takes null as data. Left out of the JSON when null: API v2 of an hsm-core older than V17 rejects the field.
     */
    public record IssueItem(String key, String dataClassification, String name,
                            @JsonInclude(JsonInclude.Include.NON_NULL) String keyUse) {
        public IssueItem(String key, String dataClassification, String name) {
            this(key, dataClassification, name, null);
        }
    }

    /**
     * ownerAppId is the record's permanent owner -- NOT necessarily the
     * calling app once a grant-authorized cross-app dek_name reuse is in
     * play. Callers MUST use this (never their own configured appId) as the
     * AES-GCM AAD for local encrypt; using the caller's own identity for a
     * cross-app reuse silently produces a ciphertext nothing can ever
     * decrypt again -- a real, confirmed bug fixed on the hsm-core-service
     * side of this exact response (EncryptionService.ResolvedDek's javadoc
     * has the full story) the same round this field was added here.
     */
    public record IssueResult(String key, String status, UUID edekId, String wrappedDekB64, String ownerAppId, String detail,
                              boolean reused, String rotationPolicy, String validUntil, String errorCode, String keyUse,
                              String algorithm, String dataClassification, String kekVersion, String expiryMode,
                              Integer graceDays) {

        /** Without the full-detail fields ({@link #issueWithPolicy} asks for them). */
        public IssueResult(String key, String status, UUID edekId, String wrappedDekB64, String ownerAppId, String detail,
                           boolean reused) {
            this(key, status, edekId, wrappedDekB64, ownerAppId, detail, reused, null, null, null, null, null, null, null, null, null);
        }
    }

    /** keyUse as on {@link IssueItem}, except that null means no check. */
    public record UnwrapItem(String key, UUID edekId, @JsonInclude(JsonInclude.Include.NON_NULL) String keyUse) {
        public UnwrapItem(String key, UUID edekId) {
            this(key, edekId, null);
        }
    }

    /** ownerAppId is the record's permanent owner -- required as the AES-GCM AAD for local decrypt; see IssueResult's javadoc for the identical reasoning on the encrypt side. */
    public record UnwrapResult(String key, String status, UUID edekId, String wrappedDekB64, String ownerAppId, String detail,
                               String errorCode, String keyUse, String algorithm, String dataClassification,
                               String kekVersion, String dekName, String rotationPolicy, String validUntil,
                               String expiryMode, Integer graceDays) {

        /** Without the full-detail fields ({@link #unwrapWithPolicy} asks for them). */
        public UnwrapResult(String key, String status, UUID edekId, String wrappedDekB64, String ownerAppId, String detail) {
            this(key, status, edekId, wrappedDekB64, ownerAppId, detail, null, null, null, null, null, null, null, null, null, null);
        }
    }

    private record ItemsRequest<T>(List<T> items) {
    }

    private record ItemsResponse<T>(List<T> items) {
    }

    public List<IssueResult> issue(List<IssueItem> items) {
        return post("/dek/issue", new ItemsRequest<>(items), IssueResult.class, false);
    }

    /**
     * {@link #issue}, asking hsm-core for each named DEK's rotation policy and window
     * end too, and from V17 its key use, algorithm, expiry and an error code
     * ({@code X-Response-Detail: full}). An older hsm-core leaves them null.
     */
    public List<IssueResult> issueWithPolicy(List<IssueItem> items) {
        return post("/dek/issue", new ItemsRequest<>(items), IssueResult.class, true);
    }

    public List<UnwrapResult> unwrap(List<UnwrapItem> items) {
        return post("/dek/unwrap", new ItemsRequest<>(items), UnwrapResult.class, false);
    }

    /** {@link #unwrap} with the same full-detail fields as {@link #issueWithPolicy}; null from an hsm-core older than V17. */
    public List<UnwrapResult> unwrapWithPolicy(List<UnwrapItem> items) {
        return post("/dek/unwrap", new ItemsRequest<>(items), UnwrapResult.class, true);
    }

    private <T, R> List<R> post(String path, ItemsRequest<T> body, Class<R> resultType, boolean fullDetail) {
        try {
            String json = mapper.writeValueAsString(body);
            HttpRequest.Builder requestBuilder = HttpRequest.newBuilder(URI.create(config.baseUrl() + config.apiPrefix() + path))
                    .timeout(Duration.ofSeconds(30))
                    .header("Content-Type", "application/json")
                    .header("X-App-ID", config.appId());
            // tokenProvider is null only for authMode=MTLS -- identity was already
            // established at the TLS handshake, no bearer token needed or sent.
            if (tokenProvider != null) {
                requestBuilder.header("Authorization", "Bearer " + tokenProvider.getBearerToken());
            }
            if (fullDetail) {
                requestBuilder.header("X-Response-Detail", "full");
            }
            String id = correlationId == null ? null : correlationId.get();
            if (id != null && !id.isBlank()) {
                requestBuilder.header(CORRELATION_ID_HEADER, id);
            }
            HttpRequest request = requestBuilder.POST(HttpRequest.BodyPublishers.ofString(json)).build();
            HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() >= 300) {
                throw new SvcClientException("POST " + path + " -> HTTP " + response.statusCode() + ": " + response.body());
            }
            var responseType = mapper.getTypeFactory().constructParametricType(ItemsResponse.class, resultType);
            ItemsResponse<R> parsed = mapper.readValue(response.body(), responseType);
            return parsed.items();
        } catch (SvcClientException e) {
            throw e;
        } catch (Exception e) {
            throw new SvcClientException("POST " + path + " failed: " + e.getMessage(), e);
        }
    }

    public static class SvcClientException extends RuntimeException {
        public SvcClientException(String message) {
            super(message);
        }

        public SvcClientException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
