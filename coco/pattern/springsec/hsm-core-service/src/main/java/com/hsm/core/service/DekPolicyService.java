package com.hsm.core.service;

import com.hsm.core.config.HsmProperties;
import com.hsm.core.dto.DekDetails;
import com.hsm.core.model.EdekRecord;
import com.hsm.core.model.KekRegistryEntry;
import com.hsm.core.repository.KekRegistryEntryRepository;
import org.springframework.stereotype.Service;

import java.time.OffsetDateTime;

/**
 * Reads a dek_name's lifecycle policy from its tier-1 kek_registry row (V16) and
 * applies its calendar window to new EDEK rows. Callers never pass a time or a
 * window: the server works it out from the policy and the clock.
 */
@Service
public class DekPolicyService {

    private final KekRegistryEntryRepository registry;
    private final HsmProperties properties;

    public DekPolicyService(KekRegistryEntryRepository registry, HsmProperties properties) {
        this.registry = registry;
        this.properties = properties;
    }

    /** Policy of {@code dekName} as registered by its owner app; DEFAULT when unnamed or unregistered. */
    public DekPolicy policyFor(String ownerAppId, String dekName) {
        if (ownerAppId == null || dekName == null || dekName.isBlank()) {
            return DekPolicy.DEFAULT;
        }
        return registry.findByAppIdAndDekNameAndDataClassification(ownerAppId, dekName, KekRegistryEntry.UNSET)
                .map(this::toPolicy)
                .orElse(DekPolicy.DEFAULT);
    }

    public DekPolicy toPolicy(KekRegistryEntry e) {
        DekPolicy.Rotation rotation = DekPolicy.Rotation.parse(e.getRotationPolicy());
        DekPolicy.Expiry expiry = DekPolicy.Expiry.parse(e.getExpiryMode());
        int grace = e.getGraceDays() != null ? e.getGraceDays() : defaultGraceDays();
        int escrowDays = e.getEscrowRetentionDays() != null ? e.getEscrowRetentionDays() : defaultEscrowRetentionDays();
        return new DekPolicy(rotation, e.getRotationPeriod(), e.isStrictWindow(), grace, expiry, escrowDays,
                e.isLegalHold(), e.getExpiryEffectiveAt());
    }

    /** Sets a new row's window when its name rotates by calendar; a no-op otherwise. */
    public void stampWindow(EdekRecord record, OffsetDateTime now) {
        DekPolicy.Window window = policyFor(record.getAppId(), record.getDekName()).windowFor(now);
        if (window != null) {
            record.setWindow(window.from(), window.until());
        }
    }

    /** The full-detail fields of a /dek/issue or /dek/unwrap item for this DEK. */
    public DekDetails details(EdekRecord r) {
        boolean named = r.getDekName() != null && !r.getDekName().isBlank();
        DekPolicy policy = named ? policyFor(r.getAppId(), r.getDekName()) : null;
        boolean expires = policy != null && policy.expiry() != null && !DekAvailabilityGuard.exemptFromExpiry(r, policy);
        return new DekDetails(r.getKeyUse().wire(), r.getAlgorithm(), r.getDataClassification(), r.getKekVersion(),
                r.getDekName(), named ? policy.rotation().wire() : null, r.getValidUntil(),
                expires ? policy.expiry().wire() : null, expires ? policy.graceDays() : null);
    }

    public int defaultGraceDays() {
        HsmProperties.DekRetirement r = properties.dekRetirement();
        return r == null ? 30 : r.defaultGraceDays();
    }

    public int defaultEscrowRetentionDays() {
        HsmProperties.DekRetirement r = properties.dekRetirement();
        return r == null ? 2555 : r.defaultEscrowRetentionDays();
    }

    public boolean breakGlassEnabled() {
        HsmProperties.BreakGlass b = properties.breakGlass();
        return b != null && b.enabled();
    }
}
