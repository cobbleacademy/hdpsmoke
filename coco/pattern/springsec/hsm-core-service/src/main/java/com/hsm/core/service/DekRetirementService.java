package com.hsm.core.service;

import com.hsm.chassis.lock.JobLock;
import com.hsm.core.audit.AuditLogger;
import com.hsm.core.config.HsmProperties;
import com.hsm.core.crypto.DekCache;
import com.hsm.core.crypto.KekClient;
import com.hsm.core.lock.JobAlreadyRunningException;
import com.hsm.core.model.EdekHistoryRecord;
import com.hsm.core.model.EdekRecord;
import com.hsm.core.model.KekRegistryEntry;
import com.hsm.core.model.RotationStatus;
import com.hsm.core.repository.EdekHistoryRepository;
import com.hsm.core.repository.EdekRecordRepository;
import com.hsm.core.repository.KekRegistryEntryRepository;
import com.hsm.crypto.DekManager;
import com.hsm.crypto.TransportWrapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.security.PublicKey;
import java.time.OffsetDateTime;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Moves rotated DEKs whose grace period has ended out of edek_records into
 * edek_records_history (V16), and keeps that table honest afterwards. One sweep:
 * <ol>
 *   <li>ends break-glass reactivations whose time is up (deletes the hot copy;
 *       the history row is still there);</li>
 *   <li>retires every rotated DEK of a name with an expiry_mode, past its life end
 *       plus grace, not under legal hold, created after the expiry took effect:
 *       shred keeps no key material; escrow keeps the DEK wrapped only under the
 *       break-glass KEK's public key;</li>
 *   <li>destroys escrow copies whose retention has ended, unless the name is now
 *       under legal hold.</li>
 * </ol>
 * Runs under the KEK-wrap job lock (the cross-pod Postgres advisory lock that KEK
 * rotate and rekey use), so it never overlaps them and only one pod or release
 * sweeps at a time. Each row is its own transaction under a row lock: a failure
 * rolls back that row only, and the history primary key keeps a re-run from
 * duplicating anything. Cached DEKs are evicted after each commit.
 */
@Service
public class DekRetirementService {

    private static final Logger log = LoggerFactory.getLogger(DekRetirementService.class);
    static final int MAX_CONSECUTIVE_ROW_FAILURES = 5;

    private final EdekRecordRepository edekRecordRepository;
    private final EdekHistoryRepository historyRepository;
    private final KekRegistryEntryRepository registryRepository;
    private final DekPolicyService dekPolicyService;
    private final RotationService rotationService;
    private final KekRegistryService kekRegistryService;
    private final KekClient kekClient;
    private final DekCache dekCache;
    private final AuditLogger auditLogger;
    private final JobLock jobLock;
    private final TransactionTemplate tx;
    private final HsmProperties properties;

    public DekRetirementService(EdekRecordRepository edekRecordRepository, EdekHistoryRepository historyRepository,
                                KekRegistryEntryRepository registryRepository, DekPolicyService dekPolicyService,
                                RotationService rotationService, KekRegistryService kekRegistryService,
                                KekClient kekClient, DekCache dekCache, AuditLogger auditLogger, JobLock jobLock,
                                PlatformTransactionManager transactionManager, HsmProperties properties) {
        this.edekRecordRepository = edekRecordRepository;
        this.historyRepository = historyRepository;
        this.registryRepository = registryRepository;
        this.dekPolicyService = dekPolicyService;
        this.rotationService = rotationService;
        this.kekRegistryService = kekRegistryService;
        this.kekClient = kekClient;
        this.dekCache = dekCache;
        this.auditLogger = auditLogger;
        this.jobLock = jobLock;
        this.tx = new TransactionTemplate(transactionManager);
        this.properties = properties;
    }

    /** Counts from one sweep. */
    public record Result(int reactivationsEnded, int retired, int destroyed, int skipped, int failed) {
    }

    /** One full sweep under the KEK-wrap lock; JobAlreadyRunningException when another holder has it. */
    public Result sweep(String triggeredBy) {
        String lockKey = rotationService.kekWrapLockKey();
        Supplier<Result> work = () -> doSweep(OffsetDateTime.now());
        return jobLock.tryRun(lockKey, work).orElseThrow(() -> {
            log.info("dek_retirement_skipped reason=already_running lock={} triggered_by={}", lockKey, triggeredBy);
            auditLogger.log("dek_retirement_skipped", "reason", "already_running", "lock", lockKey,
                    "triggered_by", triggeredBy, "status", "skipped");
            return new JobAlreadyRunningException("dek retirement skipped: lock " + lockKey + " is held by another job");
        });
    }

    Result doSweep(OffsetDateTime now) {
        Counter c = new Counter();

        for (EdekRecord r : edekRecordRepository.findByReactivatedUntilBefore(now)) {
            c.run(r.getEdekId(), () -> endReactivation(r.getEdekId(), now), Counter.Kind.REACTIVATION_ENDED);
            if (c.aborted) break;
        }

        for (KekRegistryEntry entry : c.aborted ? List.<KekRegistryEntry>of() : registryRepository.findByExpiryModeIsNotNull()) {
            DekPolicy policy = dekPolicyService.toPolicy(entry);
            if (policy.expiry() == null || policy.legalHold() || KekRegistryEntry.UNSET.equals(entry.getDekName())) {
                continue;
            }
            for (EdekRecord r : edekRecordRepository.findByAppIdAndDekNameAndRotationStatus(
                    entry.getAppId(), entry.getDekName(), RotationStatus.ROTATED)) {
                if (r.getReactivatedUntil() != null || !DekAvailabilityGuard.isPastGrace(r, policy, now)) {
                    continue;
                }
                c.run(r.getEdekId(), () -> retire(r.getEdekId(), policy, now), Counter.Kind.RETIRED);
                if (c.aborted) break;
            }
            if (c.aborted) break;
        }

        if (!c.aborted) {
            for (EdekHistoryRecord h : historyRepository.findByStatusAndEscrowUntilBefore(EdekHistoryRecord.STATUS_RETIRED, now)) {
                c.run(h.getEdekId(), () -> destroyEscrow(h.getEdekId(), now), Counter.Kind.DESTROYED);
                if (c.aborted) break;
            }
        }

        Result result = new Result(c.reactivationsEnded, c.retired, c.destroyed, c.skipped, c.failed);
        String status = c.aborted ? "aborted" : c.failed > 0 ? "partial_failure" : "success";
        auditLogger.log("dek_retirement_completed", "reactivations_ended", result.reactivationsEnded(),
                "retired", result.retired(), "destroyed", result.destroyed(), "skipped", result.skipped(),
                "failed", result.failed(), "status", status);
        log.info("dek_retirement_completed reactivations_ended={} retired={} destroyed={} skipped={} failed={} status={}",
                result.reactivationsEnded(), result.retired(), result.destroyed(), result.skipped(), result.failed(), status);
        return result;
    }

    /** true = done, false = skipped (state changed meanwhile, or escrow not possible). */
    private boolean endReactivation(UUID edekId, OffsetDateTime now) {
        Boolean done = tx.execute(s -> {
            EdekRecord locked = edekRecordRepository.findByIdForUpdate(edekId).orElse(null);
            if (locked == null || locked.getReactivatedUntil() == null || now.isBefore(locked.getReactivatedUntil())) {
                return false;
            }
            if (!historyRepository.existsById(edekId)) {
                // A reactivated row must have its history row; refuse to drop the only copy.
                throw new IllegalStateException("reactivated EDEK " + edekId + " has no history row");
            }
            edekRecordRepository.delete(locked);
            return true;
        });
        if (Boolean.TRUE.equals(done)) {
            dekCache.delete(edekId.toString());
            auditLogger.log("break_glass_reactivation_ended", "edek_id", edekId.toString(), "status", "success");
        }
        return Boolean.TRUE.equals(done);
    }

    private boolean retire(UUID edekId, DekPolicy policy, OffsetDateTime now) {
        if (policy.expiry() == DekPolicy.Expiry.ESCROW && escrowKey() == null) {
            // Decrypts are already refused (DekAvailabilityGuard); the row just stays in
            // edek_records until an escrow copy can be made.
            log.warn("dek_retirement_row_skipped edek_id={} reason=escrow_unavailable "
                    + "(break-glass disabled or no escrow public key)", edekId);
            return false;
        }
        String[] audit = new String[3];
        Boolean done = tx.execute(s -> {
            EdekRecord locked = edekRecordRepository.findByIdForUpdate(edekId).orElse(null);
            if (locked == null || locked.getRotationStatus() != RotationStatus.ROTATED || locked.getReactivatedUntil() != null) {
                return false;
            }
            if (historyRepository.existsById(edekId)) {
                throw new IllegalStateException("EDEK " + edekId + " is both current and in history");
            }
            EdekHistoryRecord h = EdekHistoryRecord.retiring(locked, policy.expiry().name().toLowerCase(java.util.Locale.ROOT), now);
            if (policy.expiry() == DekPolicy.Expiry.SHRED) {
                h.shred(now);
            } else {
                HsmProperties.BreakGlass bg = properties.breakGlass();
                String kekName = locked.getKekName() == null ? kekRegistryService.getLegacyDefaultKekName() : locked.getKekName();
                byte[] dek = kekClient.unwrapDek(Base64.getDecoder().decode(locked.getEdekBlob()), kekName, locked.getKekVersion());
                try {
                    String escrowBlob = Base64.getEncoder().encodeToString(TransportWrapper.wrap(dek, escrowKey()));
                    h.escrow(bg.escrowKekName(), bg.escrowKekVersion(), escrowBlob, now.plusDays(policy.escrowRetentionDays()));
                } finally {
                    DekManager.zeroDek(dek);
                }
            }
            historyRepository.save(h);
            edekRecordRepository.delete(locked);
            audit[0] = locked.getAppId();
            audit[1] = locked.getDekName();
            audit[2] = h.getStatus();
            return true;
        });
        if (Boolean.TRUE.equals(done)) {
            dekCache.delete(edekId.toString());
            auditLogger.log("dek_retired", "edek_id", edekId.toString(), "owner_app_id", audit[0], "dek_name", audit[1],
                    "expiry_mode", policy.expiry().name().toLowerCase(java.util.Locale.ROOT), "history_status", audit[2],
                    "status", "success");
        }
        return Boolean.TRUE.equals(done);
    }

    private boolean destroyEscrow(UUID edekId, OffsetDateTime now) {
        Boolean done = tx.execute(s -> {
            EdekHistoryRecord h = historyRepository.findById(edekId).orElse(null);
            if (h == null || h.isDestroyed() || h.getEscrowUntil() == null || now.isBefore(h.getEscrowUntil())) {
                return false;
            }
            boolean held = h.getDekName() != null && registryRepository
                    .findByAppIdAndDekNameAndDataClassification(h.getAppId(), h.getDekName(), KekRegistryEntry.UNSET)
                    .map(KekRegistryEntry::isLegalHold).orElse(false);
            if (held) {
                return false;
            }
            h.destroyEscrow(now);
            historyRepository.save(h);
            return true;
        });
        if (Boolean.TRUE.equals(done)) {
            auditLogger.log("dek_destroyed", "edek_id", edekId.toString(), "reason", "escrow_retention_ended", "status", "success");
        }
        return Boolean.TRUE.equals(done);
    }

    /** The break-glass KEK's public key, or null when break-glass is off or not configured. */
    private PublicKey escrowKey() {
        HsmProperties.BreakGlass bg = properties.breakGlass();
        if (bg == null || !bg.enabled() || bg.escrowPublicKeyPem() == null || bg.escrowPublicKeyPem().isBlank()) {
            return null;
        }
        return TransportWrapper.parsePublicKeyPem(bg.escrowPublicKeyPem());
    }

    /** Per-row bookkeeping shared by the three phases: counts, and the consecutive-failure stop. */
    private final class Counter {
        enum Kind { REACTIVATION_ENDED, RETIRED, DESTROYED }

        int reactivationsEnded;
        int retired;
        int destroyed;
        int skipped;
        int failed;
        int consecutiveFailures;
        boolean aborted;

        void run(UUID edekId, Supplier<Boolean> work, Kind kind) {
            try {
                if (work.get()) {
                    switch (kind) {
                        case REACTIVATION_ENDED -> reactivationsEnded++;
                        case RETIRED -> retired++;
                        case DESTROYED -> destroyed++;
                    }
                } else {
                    skipped++;
                }
                consecutiveFailures = 0;
            } catch (RuntimeException e) {
                failed++;
                consecutiveFailures++;
                log.error("dek_retirement_row_failed edek_id={} phase={} error={}", edekId, kind, e.getMessage(), e);
                auditLogger.log("dek_retirement_row_failed", "edek_id", edekId.toString(), "phase", kind.name().toLowerCase(java.util.Locale.ROOT),
                        "error_type", e.getClass().getSimpleName(), "status", "failure");
                if (consecutiveFailures >= MAX_CONSECUTIVE_ROW_FAILURES) {
                    aborted = true;
                    log.error("dek_retirement_aborted consecutive_failures={}", consecutiveFailures);
                }
            }
        }
    }
}
