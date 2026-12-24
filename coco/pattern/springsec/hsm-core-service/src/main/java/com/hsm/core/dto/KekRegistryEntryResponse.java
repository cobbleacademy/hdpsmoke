package com.hsm.core.dto;

import com.hsm.core.model.KekRegistryEntry;

import java.time.OffsetDateTime;

/** A kek_registry row, with its DEK lifecycle policy (V16). */
public record KekRegistryEntryResponse(
        String appId, String dekName, String dataClassification, String kekName,
        OffsetDateTime createdAt, OffsetDateTime updatedAt,
        String rotationPolicy, String rotationPeriod, boolean strict, Integer graceDays,
        String expiryMode, Integer escrowRetentionDays, boolean legalHold, OffsetDateTime expiryEffectiveAt,
        String keyUse
) {
    public static KekRegistryEntryResponse from(KekRegistryEntry e) {
        return new KekRegistryEntryResponse(e.getAppId(), e.getDekName(), e.getDataClassification(), e.getKekName(),
                e.getCreatedAt(), e.getUpdatedAt(), e.getRotationPolicy(), e.getRotationPeriod(), e.isStrictWindow(),
                e.getGraceDays(), e.getExpiryMode(), e.getEscrowRetentionDays(), e.isLegalHold(), e.getExpiryEffectiveAt(),
                e.getKeyUse());
    }
}
