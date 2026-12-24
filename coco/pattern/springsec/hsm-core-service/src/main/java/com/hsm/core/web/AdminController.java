package com.hsm.core.web;

import com.hsm.core.audit.AuditLogger;
import com.hsm.core.auth.AppRegistryException;
import com.hsm.core.auth.AppRegistryService;
import com.hsm.core.config.HsmProperties;
import com.hsm.core.crypto.KekClient;
import com.hsm.core.crypto.KekStatus;
import com.hsm.core.crypto.MockKekClient;
import com.hsm.core.dto.AppKeysRequest;
import com.hsm.core.dto.AppKeysResponse;
import com.hsm.core.dto.AppStatusRequest;
import com.hsm.core.dto.AppStatusResponse;
import com.hsm.core.dto.ClassificationGrantListResponse;
import com.hsm.core.dto.ClassificationGrantRequest;
import com.hsm.core.dto.ClassificationGrantResponse;
import com.hsm.core.dto.DekGrantListResponse;
import com.hsm.core.dto.DekGrantRequest;
import com.hsm.core.dto.DekGrantResponse;
import com.hsm.core.dto.EdekMetadataResponse;
import com.hsm.core.dto.GrantListResponse;
import com.hsm.core.dto.GrantRequest;
import com.hsm.core.dto.GrantResponse;
import com.hsm.core.dto.HealthResponse;
import com.hsm.core.dto.HealthStatus;
import com.hsm.core.dto.KekRegistryEntryListResponse;
import com.hsm.core.dto.KekRegistryEntryRequest;
import com.hsm.core.dto.KekRegistryEntryResponse;
import com.hsm.core.dto.LegalHoldRequest;
import com.hsm.core.dto.MtlsCertRequest;
import com.hsm.core.dto.MtlsCertResponse;
import com.hsm.core.dto.RekeyRequest;
import com.hsm.core.dto.RekeyResponse;
import com.hsm.core.dto.RevertRekeyRequest;
import com.hsm.core.dto.RotateKekResponse;
import com.hsm.core.model.AppClassificationGrant;
import com.hsm.core.model.AppDekGrant;
import com.hsm.core.model.AppGrant;
import com.hsm.core.model.AppRegistration;
import com.hsm.core.model.EdekRecord;
import com.hsm.core.model.KekRegistryEntry;
import com.hsm.core.model.EdekHistoryRecord;
import com.hsm.core.repository.EdekHistoryRepository;
import com.hsm.core.repository.EdekRecordRepository;
import com.hsm.core.service.ClassificationGovernanceService;
import com.hsm.core.service.KekExpiryMonitor;
import com.hsm.core.service.KekRegistryService;
import com.hsm.core.service.RotationService;
import com.hsm.crypto.TransportWrapper;
import io.swagger.v3.oas.annotations.security.SecurityRequirements;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Ported from app/routers/admin.py. Scope enforcement (rotate/grant/manage_apps
 * authorities) is declarative -- see hsm.security.access-rules (application.yml)
 * and com.hsm.core.security.SecurityConfig; a request without the needed
 * authority never reaches these methods. GET /admin/health is intentionally not
 * in the rule set -- it stays public for Kubernetes liveness/readiness probes, and so
 * returns only "ok" or "degraded"; the details are at GET /admin/health/details.
 */
@RestController
@Tag(name = "Admin", description = "KEK rotation/rekey, cross-app grants, classifications, kek_registry, app status/keys/mTLS certs, health. See ADMIN_OPERATIONS.md.")
public class AdminController {

    private final AppRegistryService appRegistry;
    private final KekClient kekClient;
    private final RotationService rotationService;
    private final AuditLogger auditLogger;
    private final JdbcTemplate jdbcTemplate;
    private final EdekRecordRepository edekRecordRepository;
    private final EdekHistoryRepository edekHistoryRepository;
    private final ClassificationGovernanceService classificationGovernance;
    private final KekRegistryService kekRegistryService;
    private final String healthCheckKekName;
    private final KekExpiryMonitor kekExpiryMonitor;

    public AdminController(AppRegistryService appRegistry, KekClient kekClient, RotationService rotationService,
                            AuditLogger auditLogger, JdbcTemplate jdbcTemplate, EdekRecordRepository edekRecordRepository,
                            ClassificationGovernanceService classificationGovernance, KekRegistryService kekRegistryService,
                            HsmProperties hsmProperties, KekExpiryMonitor kekExpiryMonitor,
                            EdekHistoryRepository edekHistoryRepository) {
        this.kekExpiryMonitor = kekExpiryMonitor;
        this.edekHistoryRepository = edekHistoryRepository;
        this.appRegistry = appRegistry;
        this.kekClient = kekClient;
        this.rotationService = rotationService;
        this.auditLogger = auditLogger;
        this.jdbcTemplate = jdbcTemplate;
        this.edekRecordRepository = edekRecordRepository;
        this.classificationGovernance = classificationGovernance;
        this.kekRegistryService = kekRegistryService;
        // The legacy single-KEK config value, repurposed purely as a reachability
        // ping target here -- health has never been about one specific business
        // KEK, just "is the vault/HSM endpoint up," so any resolvable key proves that.
        this.healthCheckKekName = hsmProperties.azure().kekName();
    }

    @PostMapping({"${hsm.service.api-v1-prefix}/admin/rotate-kek", "${hsm.service.api-v2-prefix}/admin/rotate-kek"})
    public RotateKekResponse rotateKek(@RequestParam(required = false) String kekName,
                                       @AuthenticationPrincipal AuthenticatedCaller caller) {
        // Demo HSM stand-in must mint a new key version itself; Azure does this via
        // its own rotation policy, so the real client has no such method. Multi-KEK
        // aware: every distinct demo key this instance has created so far gets a
        // fresh version, so the grouped sweep below has something to converge each
        // one's lagging EDEKs to -- not just "the one KEK" the way this worked
        // before kek_name existed. With ?kekName=, only that one demo key gets a new
        // version, so a single-KEK validation leaves every other KEK untouched.
        if (kekClient instanceof MockKekClient mock) {
            for (String knownKekName : mock.getKnownKekNames()) {
                if (kekName == null || kekName.equals(knownKekName)) {
                    mock.rotateToNewVersion(knownKekName);
                }
            }
        }

        return rotationService.rotateKek("api:" + caller.sub(), kekName);
    }

    /**
     * Manual, explicit -- compromise response or key decommissioning, not part
     * of any schedule. Moves every current EDEK under fromKekName to
     * toKekName; see RotationService.rekey.
     */
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/rekey-kek", "${hsm.service.api-v2-prefix}/admin/rekey-kek"})
    public RekeyResponse rekeyKek(@Valid @RequestBody RekeyRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        return rotationService.rekey(body.fromKekName(), body.toKekName(), "api:" + caller.sub());
    }

    /** Undoes the most recent rekey into kekName -- see RotationService.revertRekey. */
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/rekey-kek/revert", "${hsm.service.api-v2-prefix}/admin/rekey-kek/revert"})
    public RekeyResponse revertRekeyKek(@Valid @RequestBody RevertRekeyRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        return rotationService.revertRekey(body.kekName(), "api:" + caller.sub());
    }

    /**
     * Public (no token, no X-App-ID) for Kubernetes probes, so only "ok" or "degraded":
     * which dependency failed and when a KEK expires are for signed-in operators
     * ({@link #healthDetails()}). Always 200; probes read the status code, not the body.
     */
    @SecurityRequirements   // empty requirement overrides the global one in the spec
    @GetMapping({"${hsm.service.api-v1-prefix}/admin/health", "${hsm.service.api-v2-prefix}/admin/health"})
    public HealthStatus health() {
        return new HealthStatus(healthDetails().status());
    }

    /**
     * Vault and database reachability and KEK expiry. Needs the rotate or
     * manage_kek_registry scope (hsm.security.access-rules).
     */
    @GetMapping({"${hsm.service.api-v1-prefix}/admin/health/details",
            "${hsm.service.api-v2-prefix}/admin/health/details"})
    public HealthResponse healthDetails() {
        boolean vaultOk = false;
        boolean dbOk = false;
        try {
            // Reachability check only -- any resolvable key proves the vault/HSM
            // endpoint itself is up, this isn't about a specific business KEK.
            kekClient.getCurrentKekVersion(healthCheckKekName);
            vaultOk = true;
        } catch (Exception e) {
            // degraded
        }
        try {
            jdbcTemplate.execute("SELECT 1");
            dbOk = true;
        } catch (Exception e) {
            // degraded
        }
        // KEK expiry: a reachable vault isn't enough -- Key Vault refuses new wraps on an
        // expired or disabled latest version while reads of its metadata still work.
        // Cached (hsm.kek-expiry.cache-ttl-seconds), so probes don't call Key Vault per KEK.
        boolean kekOk = false;
        String kekExpiresAt = null;
        Long kekDaysLeft = null;
        try {
            KekExpiryMonitor.Snapshot snapshot = kekExpiryMonitor.snapshot();
            Instant now = kekExpiryMonitor.now();
            kekOk = snapshot.allUsable(now);
            Optional<KekStatus> soonest = snapshot.soonestExpiry();
            if (soonest.isPresent()) {
                kekExpiresAt = soonest.get().expiresOn().toInstant().toString();
                kekDaysLeft = soonest.get().daysLeft(now);
            }
        } catch (Exception e) {
            // degraded
        }
        String overall = (vaultOk && dbOk && kekOk) ? "ok" : "degraded";
        return new HealthResponse(overall, vaultOk, dbOk, kekOk, kekExpiresAt, kekDaysLeft);
    }

    /** Scopes a grant may meaningfully apply to today -- checked here at the API boundary,
     * not enforced by a DB constraint (see V14's own comment on why the scope column
     * itself is deliberately unconstrained free-text): rejecting an unknown value here
     * stops a typo'd or not-yet-supported scope from silently persisting a grant that no
     * enforcement code path will ever actually check, while still needing zero schema
     * migration the day a real third scope is added -- update this set alongside the
     * actual enforcement code for it, same day. */
    private static final Set<String> KNOWN_GRANT_SCOPES = Set.of("encrypt", "decrypt");

    private static void requireKnownScope(String scope) {
        if (!KNOWN_GRANT_SCOPES.contains(scope)) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "scope must be one of " + KNOWN_GRANT_SCOPES + " -- got '" + scope + "'");
        }
    }

    @ApiResponse(responseCode = "201", description = "Created")
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/grants", "${hsm.service.api-v2-prefix}/admin/grants"})
    public ResponseEntity<GrantResponse> addGrant(@Valid @RequestBody GrantRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        requireKnownScope(body.scope());
        AppGrant grant = appRegistry.addGrant(body.granteeAppId(), body.ownerAppId(), body.scope());
        auditLogger.log("grant_added", "app_id", caller.appId(), "sub", caller.sub(),
                "grantee_app_id", body.granteeAppId(), "owner_app_id", body.ownerAppId(), "scope", body.scope(), "status", "success");
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(new GrantResponse(grant.getGranteeAppId(), grant.getOwnerAppId(), grant.getScope(), grant.getCreatedAt()));
    }

    @DeleteMapping({"${hsm.service.api-v1-prefix}/admin/grants", "${hsm.service.api-v2-prefix}/admin/grants"})
    public ResponseEntity<Void> removeGrant(@Valid @RequestBody GrantRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        appRegistry.removeGrant(body.granteeAppId(), body.ownerAppId(), body.scope());
        auditLogger.log("grant_removed", "app_id", caller.appId(), "sub", caller.sub(),
                "grantee_app_id", body.granteeAppId(), "owner_app_id", body.ownerAppId(), "scope", body.scope(), "status", "success");
        return ResponseEntity.noContent().build();
    }

    @GetMapping({"${hsm.service.api-v1-prefix}/admin/grants", "${hsm.service.api-v2-prefix}/admin/grants"})
    public GrantListResponse listGrants(@AuthenticationPrincipal AuthenticatedCaller caller) {
        List<GrantResponse> grants = appRegistry.listGrants().stream()
                .map(g -> new GrantResponse(g.getGranteeAppId(), g.getOwnerAppId(), g.getScope(), g.getCreatedAt()))
                .toList();
        return new GrantListResponse(grants);
    }

    /** Fine-grained counterpart to the coarse endpoints above -- same 'grant' scope, since
     * managing cross-app authorization relationships is one admin capability regardless of
     * whether a given grant happens to be coarse or fine-grained. */
    @ApiResponse(responseCode = "201", description = "Created")
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/dek-grants", "${hsm.service.api-v2-prefix}/admin/dek-grants"})
    public ResponseEntity<DekGrantResponse> addDekGrant(@Valid @RequestBody DekGrantRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        requireKnownScope(body.scope());
        AppDekGrant grant = appRegistry.addDekGrant(body.granteeAppId(), body.ownerAppId(), body.dekName(), body.scope());
        auditLogger.log("dek_grant_added", "app_id", caller.appId(), "sub", caller.sub(),
                "grantee_app_id", body.granteeAppId(), "owner_app_id", body.ownerAppId(),
                "dek_name", body.dekName(), "scope", body.scope(), "status", "success");
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(new DekGrantResponse(grant.getGranteeAppId(), grant.getOwnerAppId(), grant.getDekName(), grant.getScope(), grant.getCreatedAt()));
    }

    @DeleteMapping({"${hsm.service.api-v1-prefix}/admin/dek-grants", "${hsm.service.api-v2-prefix}/admin/dek-grants"})
    public ResponseEntity<Void> removeDekGrant(@Valid @RequestBody DekGrantRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        appRegistry.removeDekGrant(body.granteeAppId(), body.ownerAppId(), body.dekName(), body.scope());
        auditLogger.log("dek_grant_removed", "app_id", caller.appId(), "sub", caller.sub(),
                "grantee_app_id", body.granteeAppId(), "owner_app_id", body.ownerAppId(),
                "dek_name", body.dekName(), "scope", body.scope(), "status", "success");
        return ResponseEntity.noContent().build();
    }

    @GetMapping({"${hsm.service.api-v1-prefix}/admin/dek-grants", "${hsm.service.api-v2-prefix}/admin/dek-grants"})
    public DekGrantListResponse listDekGrants(@AuthenticationPrincipal AuthenticatedCaller caller) {
        List<DekGrantResponse> grants = appRegistry.listDekGrants().stream()
                .map(g -> new DekGrantResponse(g.getGranteeAppId(), g.getOwnerAppId(), g.getDekName(), g.getScope(), g.getCreatedAt()))
                .toList();
        return new DekGrantListResponse(grants);
    }

    /**
     * Own scope (manage_classifications), not 'grant' -- approving which
     * data_classification an app may declare is a different power from
     * approving which dek_name it may touch (see ClassificationGovernanceService's
     * javadoc for why the two are orthogonal), so it doesn't inherit the
     * dek-name-grant scope by default. See V15's migration comment and
     * java/docs/ADMIN_OPERATIONS.md for the phased (shadow-mode, then
     * enforced) rollout this feeds.
     */
    @ApiResponse(responseCode = "201", description = "Created")
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/apps/classifications", "${hsm.service.api-v2-prefix}/admin/apps/classifications"})
    public ResponseEntity<ClassificationGrantResponse> addClassificationGrant(
            @Valid @RequestBody ClassificationGrantRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        AppClassificationGrant grant = classificationGovernance.addGrant(body.appId(), body.dataClassification(), "api:" + caller.sub());
        auditLogger.log("classification_grant_added", "app_id", caller.appId(), "sub", caller.sub(),
                "grantee_app_id", body.appId(), "data_classification", body.dataClassification(), "status", "success");
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(new ClassificationGrantResponse(grant.getAppId(), grant.getDataClassification(), grant.getGrantedBy(), grant.getCreatedAt()));
    }

    @DeleteMapping({"${hsm.service.api-v1-prefix}/admin/apps/classifications", "${hsm.service.api-v2-prefix}/admin/apps/classifications"})
    public ResponseEntity<Void> removeClassificationGrant(
            @Valid @RequestBody ClassificationGrantRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        classificationGovernance.removeGrant(body.appId(), body.dataClassification());
        auditLogger.log("classification_grant_removed", "app_id", caller.appId(), "sub", caller.sub(),
                "grantee_app_id", body.appId(), "data_classification", body.dataClassification(), "status", "success");
        return ResponseEntity.noContent().build();
    }

    @GetMapping({"${hsm.service.api-v1-prefix}/admin/apps/classifications", "${hsm.service.api-v2-prefix}/admin/apps/classifications"})
    public ClassificationGrantListResponse listClassificationGrants(@AuthenticationPrincipal AuthenticatedCaller caller) {
        List<ClassificationGrantResponse> grants = classificationGovernance.listGrants().stream()
                .map(g -> new ClassificationGrantResponse(g.getAppId(), g.getDataClassification(), g.getGrantedBy(), g.getCreatedAt()))
                .toList();
        return new ClassificationGrantListResponse(grants);
    }

    /**
     * Own scope (manage_kek_registry), not 'grant' -- provisioning/reserving
     * a dek_name is a different power from authorizing cross-app access to
     * one that already exists (same reasoning manage_classifications is kept
     * separate from grant). Lets an app be onboarded/register a dek_name via
     * API instead of a direct DB write. A dek_name can be registered to one
     * app only: 409 if another app already holds it. See
     * DekNameRegistrationService and java/docs/ADMIN_OPERATIONS.md.
     */
    @ApiResponse(responseCode = "201", description = "Created")
    @ApiResponse(responseCode = "409", description = "The dek_name is already registered to another app")
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/kek-registry", "${hsm.service.api-v2-prefix}/admin/kek-registry"})
    public ResponseEntity<KekRegistryEntryResponse> addKekRegistryEntry(
            @Valid @RequestBody KekRegistryEntryRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        KekRegistryEntry entry = kekRegistryService.addOrUpdateEntry(body.appId(), body.dekName(), body.dataClassification(), body.kekName(),
                new KekRegistryService.DekPolicyInput(body.rotationPolicy(), body.rotationPeriod(), body.strict(),
                        body.graceDays(), body.expiryMode(), body.escrowRetentionDays()),
                body.keyUse());
        auditLogger.log("kek_registry_entry_added", "app_id", caller.appId(), "sub", caller.sub(),
                "target_app_id", body.appId(), "dek_name", entry.getDekName(), "data_classification", entry.getDataClassification(),
                "kek_name", entry.getKekName(), "key_use", entry.getKeyUse(), "rotation_policy", entry.getRotationPolicy(),
                "rotation_period", entry.getRotationPeriod(), "strict", entry.isStrictWindow(),
                "grace_days", entry.getGraceDays(), "expiry_mode", entry.getExpiryMode(),
                "escrow_retention_days", entry.getEscrowRetentionDays(), "status", "success");
        return ResponseEntity.status(HttpStatus.CREATED).body(KekRegistryEntryResponse.from(entry));
    }

    /**
     * Sets or clears a dek_name's legal hold (V16). While held, none of the name's
     * DEKs is retired, and no escrow copy of it is destroyed. Own scope
     * (manage_legal_hold): a hold is a compliance decision, not a key-registration one.
     */
    @ApiResponse(responseCode = "200", description = "Hold set or cleared")
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/kek-registry/legal-hold", "${hsm.service.api-v2-prefix}/admin/kek-registry/legal-hold"})
    public KekRegistryEntryResponse setLegalHold(@Valid @RequestBody LegalHoldRequest body,
                                                 @AuthenticationPrincipal AuthenticatedCaller caller) {
        KekRegistryEntry entry = kekRegistryService.setLegalHold(body.appId(), body.dekName(), body.legalHold());
        auditLogger.log("legal_hold_changed", "app_id", caller.appId(), "sub", caller.sub(),
                "target_app_id", body.appId(), "dek_name", body.dekName(), "legal_hold", body.legalHold(), "status", "success");
        return KekRegistryEntryResponse.from(entry);
    }

    @DeleteMapping({"${hsm.service.api-v1-prefix}/admin/kek-registry", "${hsm.service.api-v2-prefix}/admin/kek-registry"})
    public ResponseEntity<Void> removeKekRegistryEntry(
            @Valid @RequestBody KekRegistryEntryRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        kekRegistryService.removeEntry(body.appId(), body.dekName(), body.dataClassification());
        auditLogger.log("kek_registry_entry_removed", "app_id", caller.appId(), "sub", caller.sub(),
                "target_app_id", body.appId(), "dek_name", body.dekName(), "data_classification", body.dataClassification(), "status", "success");
        return ResponseEntity.noContent().build();
    }

    @GetMapping({"${hsm.service.api-v1-prefix}/admin/kek-registry", "${hsm.service.api-v2-prefix}/admin/kek-registry"})
    public KekRegistryEntryListResponse listKekRegistryEntries(@AuthenticationPrincipal AuthenticatedCaller caller) {
        List<KekRegistryEntryResponse> entries = kekRegistryService.listEntries().stream()
                .map(KekRegistryEntryResponse::from)
                .toList();
        return new KekRegistryEntryListResponse(entries);
    }

    /**
     * Read-only ownership/metadata lookup for support, gated behind the same 'grant'
     * scope as the endpoints above -- whoever can already see and manage grants is
     * exactly who needs this to decide what to grant. Answers "who owns this EDEK,
     * and under what dek_name" (support's actual question on a cross-app decrypt
     * denial) without a DB query or a failed /decrypt attempt. Deliberately returns
     * no key material (edekBlob) or fingerprint -- this can only ever answer "who
     * owns it," never "what does it decrypt to," which is what makes it safe to grant
     * this scope to support tooling that must never see plaintext-adjacent material.
     */
    @GetMapping({"${hsm.service.api-v1-prefix}/admin/edek/{edekId}", "${hsm.service.api-v2-prefix}/admin/edek/{edekId}"})
    public EdekMetadataResponse getEdekMetadata(@PathVariable UUID edekId, @AuthenticationPrincipal AuthenticatedCaller caller) {
        EdekRecord record = edekRecordRepository.findById(edekId).orElse(null);
        if (record == null) {
            // Retired (V16): answer from history, without any key material.
            EdekHistoryRecord h = edekHistoryRepository.findById(edekId)
                    .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND, "EDEK not found"));
            auditLogger.log("edek_metadata_viewed", "app_id", caller.appId(), "sub", caller.sub(),
                    "edek_id", edekId.toString(), "owner_app_id", h.getAppId(), "retirement_status", h.getStatus(), "status", "success");
            return new EdekMetadataResponse(h.getEdekId(), h.getAppId(), h.getDataClassification(), null, null,
                    h.getKekName(), null, com.hsm.core.model.RotationStatus.ROTATED, h.getDekName(), null,
                    h.getCreatedAt(), h.getRotatedAt(), h.getValidFrom(), h.getValidUntil(), null,
                    h.getStatus(), h.getRetiredAt(), h.getEscrowUntil(), h.getKeyUse());
        }

        auditLogger.log("edek_metadata_viewed", "app_id", caller.appId(), "sub", caller.sub(),
                "edek_id", edekId.toString(), "owner_app_id", record.getAppId(), "status", "success");

        return new EdekMetadataResponse(
                record.getEdekId(), record.getAppId(), record.getDataClassification(),
                record.getAlgorithm(), record.getEncoding(), record.getKekName(), record.getKekVersion(),
                record.getRotationStatus(), record.getDekName(), record.getCurrentDekName(),
                record.getCreatedAt(), record.getRotatedAt(), record.getValidFrom(), record.getValidUntil(),
                record.getReactivatedUntil(), null, null, null, record.getKeyUse().wire());
    }

    /**
     * Block or restore an app. Intentionally a separate scope from 'grant' -- granting
     * a decrypt relationship and disabling another app's ability to act entirely are
     * different powers, and an incident response workflow shouldn't need both by default.
     */
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/apps/status", "${hsm.service.api-v2-prefix}/admin/apps/status"})
    public AppStatusResponse setAppStatus(@Valid @RequestBody AppStatusRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        try {
            appRegistry.setActive(body.appId(), body.active());
        } catch (AppRegistryException e) {
            throw new ApiException(HttpStatus.NOT_FOUND, e.getMessage());
        }

        auditLogger.log("app_status_changed", "app_id", caller.appId(), "sub", caller.sub(),
                "target_app_id", body.appId(), "active", body.active(), "status", "success");
        return new AppStatusResponse(body.appId(), body.active());
    }

    /**
     * Provisions or rotates an app's encryption key (DEK-transport-wrap,
     * TransportWrapper) and/or signing key (SelfSignedAppKeyJwtValidator).
     * Replaces the earlier no-admin-endpoint approach of writing
     * app_registrations.public_key_pem directly via SQL -- this validates the
     * PEM at write time instead of failing later at first use, and gives the
     * change a real audit trail. Own scope (provision_app_keys), not
     * manage_apps -- this key becomes part of the authentication trust
     * boundary once SelfSignedAppKeyJwtValidator is in play, not just DEK
     * confidentiality, a meaningfully bigger blast radius than the
     * active/inactive toggle above.
     */
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/apps/keys", "${hsm.service.api-v2-prefix}/admin/apps/keys"})
    public AppKeysResponse setAppKeys(@Valid @RequestBody AppKeysRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        if (body.encryptionPublicKeyPem() == null && body.signingPublicKeyPem() == null) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "at least one of encryption_public_key_pem or signing_public_key_pem is required");
        }
        if (body.encryptionPublicKeyPem() != null) {
            parsePublicKeyOrReject(body.encryptionPublicKeyPem(), "encryption_public_key_pem");
        }
        if (body.signingPublicKeyPem() != null) {
            parsePublicKeyOrReject(body.signingPublicKeyPem(), "signing_public_key_pem");
        }

        AppRegistration saved;
        try {
            saved = appRegistry.updateKeys(body.appId(), body.encryptionPublicKeyPem(), body.signingPublicKeyPem());
        } catch (AppRegistryException e) {
            throw new ApiException(HttpStatus.NOT_FOUND, e.getMessage());
        }

        auditLogger.log("app_keys_updated", "app_id", caller.appId(), "sub", caller.sub(),
                "target_app_id", body.appId(),
                "encryption_key_updated", body.encryptionPublicKeyPem() != null,
                "signing_key_updated", body.signingPublicKeyPem() != null,
                "status", "success");

        return new AppKeysResponse(
                saved.getAppId(),
                saved.getPublicKeyPem() != null && !saved.getPublicKeyPem().isBlank(),
                saved.getSigningPublicKeyPem() != null && !saved.getSigningPublicKeyPem().isBlank(),
                saved.getUpdatedAt());
    }

    private static void parsePublicKeyOrReject(String pem, String fieldName) {
        try {
            TransportWrapper.parsePublicKeyPem(pem);
        } catch (IllegalArgumentException e) {
            // Same detail text as before hsm-crypto-core ("invalid <field>: Invalid public_key_pem:
            // <parser detail>") -- an API response, so kept byte-identical for callers.
            String parserDetail = e.getCause() != null ? e.getCause().getMessage() : e.getMessage();
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "invalid " + fieldName + ": Invalid public_key_pem: " + parserDetail);
        }
    }

    /**
     * Provisions or rotates an app's mTLS client certificate -- the fourth,
     * optional authentication mechanism alongside STATIC/AZURE_AD/SELF_SIGNED_JWT
     * (see AUTHORIZATION.md's "mTLS as a fourth, optional authentication
     * mechanism"). Stores only the certificate's SHA-256 fingerprint, computed
     * here at write time, not the certificate itself -- MtlsAppIdAuthenticationFilter
     * only ever compares fingerprints against whatever cert was presented at the
     * TLS handshake. Same scope as key provisioning (provision_app_keys, not
     * manage_apps): this is another authentication-trust-boundary credential,
     * the same blast-radius category as the signing key above, not a new one.
     */
    @PostMapping({"${hsm.service.api-v1-prefix}/admin/apps/mtls-cert", "${hsm.service.api-v2-prefix}/admin/apps/mtls-cert"})
    public MtlsCertResponse setMtlsCert(@Valid @RequestBody MtlsCertRequest body, @AuthenticationPrincipal AuthenticatedCaller caller) {
        String fingerprint = fingerprintOrReject(body.certPem());

        AppRegistration saved;
        try {
            saved = appRegistry.updateMtlsCertFingerprint(body.appId(), fingerprint);
        } catch (AppRegistryException e) {
            throw new ApiException(HttpStatus.NOT_FOUND, e.getMessage());
        }

        auditLogger.log("app_mtls_cert_updated", "app_id", caller.appId(), "sub", caller.sub(),
                "target_app_id", body.appId(), "fingerprint", fingerprint, "status", "success");

        return new MtlsCertResponse(saved.getAppId(), saved.getMtlsCertFingerprint(), saved.getUpdatedAt());
    }

    /** SHA-256 of the DER-encoded certificate, lowercase hex -- same fingerprint MtlsAppIdAuthenticationFilter computes from the TLS peer certificate at request time. */
    private static String fingerprintOrReject(String certPem) {
        try {
            CertificateFactory factory = CertificateFactory.getInstance("X.509");
            X509Certificate cert = (X509Certificate) factory.generateCertificate(
                    new ByteArrayInputStream(certPem.getBytes(StandardCharsets.UTF_8)));
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(cert.getEncoded()));
        } catch (CertificateException | java.security.NoSuchAlgorithmException | ClassCastException e) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "invalid cert_pem: " + e.getMessage());
        }
    }
}
