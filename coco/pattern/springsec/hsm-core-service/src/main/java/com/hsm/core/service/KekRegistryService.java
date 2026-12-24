package com.hsm.core.service;

import com.hsm.core.config.HsmProperties;
import com.hsm.core.model.EdekRecord;
import com.hsm.core.model.KekRegistryEntry;
import com.hsm.core.model.KeyUse;
import com.hsm.core.model.RotationStatus;
import com.hsm.core.repository.EdekRecordRepository;
import com.hsm.core.repository.KekRegistryEntryRepository;
import com.hsm.core.web.ApiException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;

/**
 * Resolves which KEK a brand-new EDEK should be wrapped under, from
 * (app_id, dek_name, data_classification). Consulted exactly once, at encrypt
 * time when minting a new EDEK -- see EncryptionService.resolveDek and
 * EdekRecord's own javadoc for why nothing downstream of that (decrypt,
 * rotation) ever calls back into this class.
 *
 * <p>Three-tier resolution, most specific first:
 * <ol>
 *   <li>exact (app_id, dek_name) match</li>
 *   <li>(app_id, data_classification) match, when dek_name wasn't set or tier 1 missed</li>
 *   <li>(app_id) per-app default -- (app_id, "", "")</li>
 * </ol>
 * If nothing at all is registered for this app_id, falls back to the legacy
 * single-KEK config value (hsm.service.azure.kek-name) -- identical to how
 * every app behaved before multi-KEK support existed, so an app that hasn't
 * opted into per-purpose KEKs sees no behavior change. This is the one
 * exception to "unprovisioned combinations fail closed": failing closed here
 * would break every existing app the moment this table exists, since none of
 * them would have any rows in it yet.
 *
 * <p>Resolution only picks a KEK -- it makes no admission decision. A tier-1
 * (exact dek_name) row also registers that dek_name to its app: the admin
 * surface (addOrUpdateEntry) refuses a second app's tier-1 row for the same
 * dek_name, and DekNameRegistrationService decides whether an app may mint a
 * name. See KekRegistryEntry's javadoc for the ownership / KEK-selection
 * distinction.
 */
@Service
public class KekRegistryService {

    private final KekRegistryEntryRepository repository;
    private final EdekRecordRepository edekRecordRepository;
    private final DekPolicyService dekPolicyService;
    private final String legacyDefaultKekName;

    public KekRegistryService(KekRegistryEntryRepository repository, EdekRecordRepository edekRecordRepository,
                              DekPolicyService dekPolicyService, HsmProperties properties) {
        this.repository = repository;
        this.edekRecordRepository = edekRecordRepository;
        this.dekPolicyService = dekPolicyService;
        this.legacyDefaultKekName = properties.azure().kekName();
    }

    /**
     * Lifecycle fields of a kek_registry upsert (V16). A null field keeps the row's
     * current value (or the default on a new row), so a caller that only sends
     * kekName, as every caller before V16 did, never changes a policy.
     */
    public record DekPolicyInput(String rotationPolicy, String rotationPeriod, Boolean strict,
                                 Integer graceDays, String expiryMode, Integer escrowRetentionDays) {
        public static final DekPolicyInput NONE = new DekPolicyInput(null, null, null, null, null, null);

        boolean isEmpty() {
            return rotationPolicy == null && rotationPeriod == null && strict == null
                    && graceDays == null && expiryMode == null && escrowRetentionDays == null;
        }
    }

    public String resolve(String appId, String dekName, String dataClassification) {
        boolean hasDekName = dekName != null && !dekName.isBlank();
        boolean hasClassification = dataClassification != null && !dataClassification.isBlank();

        if (hasDekName) {
            Optional<KekRegistryEntry> tier1 = repository.findByAppIdAndDekNameAndDataClassification(
                    appId, dekName, KekRegistryEntry.UNSET);
            if (tier1.isPresent()) {
                return tier1.get().getKekName();
            }
        }

        if (hasClassification) {
            Optional<KekRegistryEntry> tier2 = repository.findByAppIdAndDekNameAndDataClassification(
                    appId, KekRegistryEntry.UNSET, dataClassification);
            if (tier2.isPresent()) {
                return tier2.get().getKekName();
            }
        }

        Optional<KekRegistryEntry> tier3 = repository.findByAppIdAndDekNameAndDataClassification(
                appId, KekRegistryEntry.UNSET, KekRegistryEntry.UNSET);
        if (tier3.isPresent()) {
            return tier3.get().getKekName();
        }

        return legacyDefaultKekName;
    }

    /** For decrypt of pre-multi-KEK rows where EdekRecord.kekName is NULL -- see EdekRecord's javadoc. */
    public String getLegacyDefaultKekName() {
        return legacyDefaultKekName;
    }

    /**
     * Admin surface -- POST /admin/kek-registry. dekName/dataClassification
     * default to KekRegistryEntry.UNSET when null/blank, same normalization
     * the constructor already applies -- lets a caller register a per-app
     * default (both unset), a classification-tier row (dekName unset), or
     * an exact-dek_name (tier 1) row without needing to know the UNSET
     * sentinel itself. An exact-dek_name row registers that dek_name to the
     * app (see DekNameRegistrationService), so a dek_name can be registered to
     * one app only: a tier-1 row for a name another app already holds is
     * refused with 409. Idempotent on kekName: re-registering the same
     * (app_id, dek_name, data_classification) updates kekName in place rather
     * than erroring.
     */
    public KekRegistryEntry addOrUpdateEntry(String appId, String dekName, String dataClassification, String kekName) {
        return addOrUpdateEntry(appId, dekName, dataClassification, kekName, DekPolicyInput.NONE);
    }

    @Transactional
    public KekRegistryEntry addOrUpdateEntry(String appId, String dekName, String dataClassification, String kekName,
                                             DekPolicyInput policy) {
        return addOrUpdateEntry(appId, dekName, dataClassification, kekName, policy, null);
    }

    /** {@code keyUse} (V17): data, token or surrogate; null keeps the row's current one. */
    @Transactional
    public KekRegistryEntry addOrUpdateEntry(String appId, String dekName, String dataClassification, String kekName,
                                             DekPolicyInput policy, String keyUse) {
        if (kekName == null || kekName.isBlank()) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "kek_name is required");
        }
        String normalizedDekName = dekName == null || dekName.isBlank() ? KekRegistryEntry.UNSET : dekName;
        String normalizedClassification = dataClassification == null || dataClassification.isBlank() ? KekRegistryEntry.UNSET : dataClassification;

        if (!KekRegistryEntry.UNSET.equals(normalizedDekName) && KekRegistryEntry.UNSET.equals(normalizedClassification)) {
            repository.findFirstByDekNameAndDataClassificationAndAppIdNot(normalizedDekName, KekRegistryEntry.UNSET, appId)
                    .ifPresent(other -> {
                        throw new ApiException(HttpStatus.CONFLICT, "dek_name '" + normalizedDekName
                                + "' is already registered to app '" + other.getAppId() + "'");
                    });
        }

        DekPolicyInput input = policy == null ? DekPolicyInput.NONE : policy;
        boolean tier1 = !KekRegistryEntry.UNSET.equals(normalizedDekName) && KekRegistryEntry.UNSET.equals(normalizedClassification);
        if (!input.isEmpty() && !tier1) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "rotation and expiry settings apply to a dek_name row only (dek_name set, data_classification empty)");
        }

        boolean hasKeyUse = keyUse != null && !keyUse.isBlank();
        KeyUse requestedUse = hasKeyUse ? KeyUseService.parseRequested(keyUse) : null;
        if (hasKeyUse && !tier1) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "key_use applies to a dek_name row only (dek_name set, data_classification empty)");
        }

        KekRegistryEntry.Key key = new KekRegistryEntry.Key(appId, normalizedDekName, normalizedClassification);
        KekRegistryEntry existing = repository.findById(key).orElse(null);
        KekRegistryEntry entry = existing != null ? existing
                : new KekRegistryEntry(appId, normalizedDekName, normalizedClassification, kekName);
        if (existing != null) {
            existing.setKekName(kekName);
        }
        if (tier1) {
            applyKeyUse(entry, existing != null, requestedUse);
        }
        if (!input.isEmpty()) {
            applyPolicy(entry, existing != null, input);
        }
        return repository.save(entry);
    }

    /**
     * A name's use is fixed by its first DEK: the same key must never do two jobs. A row
     * added for a name that already has a DEK takes that DEK's use.
     */
    private void applyKeyUse(KekRegistryEntry entry, boolean existed, KeyUse requested) {
        KeyUse ofDek = edekRecordRepository.findByCurrentDekName(entry.getDekName())
                .filter(r -> r.getAppId().equals(entry.getAppId()))
                .map(EdekRecord::getKeyUse).orElse(null);
        if (requested == null) {
            if (!existed && ofDek != null) {
                entry.setKeyUse(ofDek);
            }
            return;
        }
        if (ofDek != null && ofDek != requested) {
            throw new ApiException(HttpStatus.CONFLICT, "dek_name '" + entry.getDekName() + "' already has a DEK with key_use '"
                    + ofDek.wire() + "'; register a new dek_name for key_use '" + requested.wire() + "'");
        }
        entry.setKeyUse(requested);
    }

    /**
     * Validates and applies a policy change. Changes only ever lengthen the life of
     * DEKs that already exist: grace and escrow retention can't shrink, escrow can't
     * become shred, and expiry added to a name applies only to DEKs created from now
     * on (expiry_effective_at). Moving a name onto calendar windows lets its current
     * DEK run to the end of the window it is in.
     */
    private void applyPolicy(KekRegistryEntry entry, boolean existed, DekPolicyInput in) {
        DekPolicy before = existed ? dekPolicyService.toPolicy(entry) : null;
        DekPolicy.Rotation rotation;
        DekPolicy.Expiry expiry;
        try {
            rotation = in.rotationPolicy() != null ? DekPolicy.Rotation.parse(in.rotationPolicy())
                    : DekPolicy.Rotation.parse(entry.getRotationPolicy());
            expiry = in.expiryMode() != null ? DekPolicy.Expiry.parse(in.expiryMode())
                    : DekPolicy.Expiry.parse(entry.getExpiryMode());
        } catch (IllegalArgumentException e) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, e.getMessage());
        }
        String period = in.rotationPeriod() != null ? in.rotationPeriod().trim().toUpperCase(java.util.Locale.ROOT)
                : entry.getRotationPeriod();
        boolean strict = in.strict() != null ? in.strict() : entry.isStrictWindow();
        Integer grace = in.graceDays() != null ? in.graceDays() : entry.getGraceDays();
        Integer escrowDays = in.escrowRetentionDays() != null ? in.escrowRetentionDays() : entry.getEscrowRetentionDays();

        if (rotation == DekPolicy.Rotation.CALENDAR) {
            try {
                DekPolicy.months(period);
            } catch (IllegalArgumentException e) {
                throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, e.getMessage());
            }
        } else {
            if (in.rotationPeriod() != null || Boolean.TRUE.equals(in.strict())) {
                throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                        "rotation_period and strict apply to calendar rotation only");
            }
            period = null;
            strict = false;
        }
        if (grace != null && grace < 0) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "grace_days must be 0 or more");
        }
        if (escrowDays != null && escrowDays < 1) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "escrow_retention_days must be 1 or more");
        }
        if (expiry != null && rotation == DekPolicy.Rotation.NONE) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "expiry_mode needs a rotating policy (age or calendar): with none nothing is ever rotated out");
        }
        if (expiry == DekPolicy.Expiry.ESCROW && !dekPolicyService.breakGlassEnabled()) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                    "expiry_mode escrow needs break-glass to be enabled (BREAK_GLASS_ENABLED) -- use shred, or none");
        }
        if (expiry != DekPolicy.Expiry.ESCROW) {
            escrowDays = null;
        }

        OffsetDateTime effectiveAt = entry.getExpiryEffectiveAt();
        if (before != null && before.expiry() != null && expiry != null) {
            int newGrace = grace != null ? grace : dekPolicyService.defaultGraceDays();
            if (newGrace < before.graceDays()) {
                throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "grace_days can't be shortened (was "
                        + before.graceDays() + "): that would retire existing DEKs earlier than promised");
            }
            if (before.expiry() == DekPolicy.Expiry.ESCROW && expiry == DekPolicy.Expiry.SHRED) {
                throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT,
                        "expiry_mode can't change from escrow to shred: existing DEKs were promised a break-glass copy");
            }
            if (before.expiry() == DekPolicy.Expiry.ESCROW) {
                int newEscrow = escrowDays != null ? escrowDays : dekPolicyService.defaultEscrowRetentionDays();
                if (newEscrow < before.escrowRetentionDays()) {
                    throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "escrow_retention_days can't be shortened (was "
                            + before.escrowRetentionDays() + ")");
                }
            }
        } else if (expiry != null) {
            // Expiry newly added: it applies only to DEKs created from now on.
            effectiveAt = OffsetDateTime.now();
        }
        if (expiry == null) {
            effectiveAt = null;
        }

        entry.setPolicy(rotation.wire(), period, strict, grace, expiry == null ? null : expiry.wire(), escrowDays, effectiveAt);

        if (rotation == DekPolicy.Rotation.CALENDAR) {
            // The current DEK of a name moving onto calendar windows runs to the end of
            // the window it is in, rather than rotating at once.
            OffsetDateTime now = OffsetDateTime.now();
            edekRecordRepository.findByCurrentDekName(entry.getDekName())
                    .filter(r -> r.getAppId().equals(entry.getAppId()) && r.getRotationStatus() == RotationStatus.CURRENT)
                    .filter(r -> r.getValidUntil() == null)
                    .ifPresent(r -> {
                        r.setWindow(r.getCreatedAt(), DekPolicy.windowAt(entry.getRotationPeriod(), now).until());
                        edekRecordRepository.save(r);
                    });
        }
    }

    /** Sets or clears a dek_name's legal hold (own scope: manage_legal_hold). 404 when the name isn't registered. */
    @Transactional
    public KekRegistryEntry setLegalHold(String appId, String dekName, boolean legalHold) {
        if (dekName == null || dekName.isBlank()) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "dek_name is required");
        }
        KekRegistryEntry entry = repository.findByAppIdAndDekNameAndDataClassification(appId, dekName, KekRegistryEntry.UNSET)
                .orElseThrow(() -> new ApiException(HttpStatus.NOT_FOUND,
                        "dek_name '" + dekName + "' is not registered to app '" + appId + "'"));
        entry.setLegalHold(legalHold);
        return repository.save(entry);
    }

    /** Admin surface -- DELETE /admin/kek-registry. Same UNSET normalization as addOrUpdateEntry. */
    @Transactional
    public void removeEntry(String appId, String dekName, String dataClassification) {
        String normalizedDekName = dekName == null || dekName.isBlank() ? KekRegistryEntry.UNSET : dekName;
        String normalizedClassification = dataClassification == null || dataClassification.isBlank() ? KekRegistryEntry.UNSET : dataClassification;
        repository.deleteById(new KekRegistryEntry.Key(appId, normalizedDekName, normalizedClassification));
    }

    /** Admin surface -- GET /admin/kek-registry. */
    public List<KekRegistryEntry> listEntries() {
        return repository.findAll();
    }
}
