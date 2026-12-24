package com.hsm.core.dto;

import java.time.OffsetDateTime;

/**
 * What a /dek/issue or /dek/unwrap item says about its DEK with X-Response-Detail: full.
 * rotationPolicy is null for an unnamed DEK, validUntil outside a calendar window, and
 * expiryMode/graceDays when nothing will ever retire this DEK.
 */
public record DekDetails(
        String keyUse, String algorithm, String dataClassification, String kekVersion, String dekName,
        String rotationPolicy, OffsetDateTime validUntil, String expiryMode, Integer graceDays
) {
}
