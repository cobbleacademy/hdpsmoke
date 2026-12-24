package com.hsm.core.dto;

import jakarta.validation.constraints.NotBlank;

/**
 * Upsert of a kek_registry row. The lifecycle fields (V16) are optional and apply
 * to a dek_name row only (dekName set, dataClassification empty); a field left
 * out keeps the row's current value, so a request carrying only kekName never
 * changes a policy. Legal hold has its own endpoint and scope.
 *
 * @param rotationPolicy      age (default: the global max age) | none | calendar
 * @param rotationPeriod      calendar only: P1M | P3M | P6M | P1Y, UTC-aligned
 * @param strict              calendar only: enforce the window on every request
 * @param graceDays           days a rotated DEK still decrypts (default 30)
 * @param expiryMode          none (default) | shred | escrow (needs break-glass)
 * @param escrowRetentionDays escrow only: days the break-glass copy is kept
 * @param keyUse              data (default) | token | surrogate (V17); a dek_name row only, fixed once
 *                            the name has a DEK
 */
public record KekRegistryEntryRequest(
        @NotBlank String appId,
        String dekName,
        String dataClassification,
        String kekName,
        String rotationPolicy,
        String rotationPeriod,
        Boolean strict,
        Integer graceDays,
        String expiryMode,
        Integer escrowRetentionDays,
        String keyUse
) {
}
