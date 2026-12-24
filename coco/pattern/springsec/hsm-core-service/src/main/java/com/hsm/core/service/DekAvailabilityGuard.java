package com.hsm.core.service;

import com.hsm.core.model.EdekRecord;
import com.hsm.core.model.RotationStatus;
import com.hsm.core.repository.EdekHistoryRepository;
import com.hsm.core.web.ApiException;
import com.hsm.core.web.KeyGoneException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * Decides whether decrypt and /dek/unwrap may use an EDEK's DEK (V16). Enforced on
 * every request, so a DEK past its grace period is refused even before the nightly
 * retirement job has moved it to history:
 * <ul>
 *   <li>not in edek_records but in history: 410 (key_retired or key_destroyed);</li>
 *   <li>a break-glass reactivation whose time is up: 410 key_retired;</li>
 *   <li>a rotated DEK of a name with an expiry_mode, past its life end plus grace
 *       and not under legal hold: 410.</li>
 * </ul>
 * Rows of names without an expiry_mode (every row before V16) are never refused.
 */
@Service
public class DekAvailabilityGuard {

    private final EdekHistoryRepository historyRepository;
    private final DekPolicyService dekPolicyService;

    public DekAvailabilityGuard(EdekHistoryRepository historyRepository, DekPolicyService dekPolicyService) {
        this.historyRepository = historyRepository;
        this.dekPolicyService = dekPolicyService;
    }

    /** The exception for an edek_id missing from edek_records: 410 when history has it, else 404. */
    public ApiException missing(UUID edekId) {
        return historyRepository.findById(edekId)
                .<ApiException>map(h -> h.isDestroyed() ? KeyGoneException.destroyed() : KeyGoneException.retired())
                .orElseGet(() -> new ApiException(HttpStatus.NOT_FOUND, "edek_not_found", "EDEK not found"));
    }

    /** Throws 410 when this hot row's DEK may no longer be used. */
    public void checkUsable(EdekRecord record) {
        OffsetDateTime now = OffsetDateTime.now();
        if (record.getReactivatedUntil() != null) {
            if (!now.isBefore(record.getReactivatedUntil())) {
                throw KeyGoneException.retired();
            }
            return;
        }
        if (record.getRotationStatus() != RotationStatus.ROTATED || record.getDekName() == null) {
            return;
        }
        DekPolicy policy = dekPolicyService.policyFor(record.getAppId(), record.getDekName());
        if (isPastGrace(record, policy, now)) {
            throw policy.expiry() == DekPolicy.Expiry.ESCROW ? KeyGoneException.retired() : KeyGoneException.destroyed();
        }
    }

    /** Whether this DEK was made before its name got an expiry_mode, which then never applies to it. */
    static boolean exemptFromExpiry(EdekRecord record, DekPolicy policy) {
        return policy.expiryEffectiveAt() != null && record.getCreatedAt() != null
                && record.getCreatedAt().isBefore(policy.expiryEffectiveAt());
    }

    /** Whether a rotated row is due for retirement under its policy. */
    static boolean isPastGrace(EdekRecord record, DekPolicy policy, OffsetDateTime now) {
        if (policy.expiry() == null || policy.legalHold()) {
            return false;
        }
        if (exemptFromExpiry(record, policy)) {
            return false;
        }
        OffsetDateTime lifeEnd = record.lifeEnd();
        return lifeEnd != null && !now.isBefore(lifeEnd.plusDays(policy.graceDays()));
    }
}
