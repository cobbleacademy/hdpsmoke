package com.hsm.core.dto;

import com.fasterxml.jackson.annotation.JsonView;
import com.hsm.core.web.ResponseViews;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * {@code ownerAppId} is the record's permanent owner. The caller MUST use
 * this (never its own app_id) as the AES-GCM AAD for its local decrypt,
 * matching what DecryptionService uses server-side for /decrypt -- see
 * DekIssueResultItem's javadoc for the identical reasoning on the encrypt
 * side of this same bug class.
 */
public record DekUnwrapResultItem(
        @JsonView(ResponseViews.Minimal.class) String key,
        @JsonView(ResponseViews.Minimal.class) String status,
        @JsonView(ResponseViews.Minimal.class) UUID edekId,
        @JsonView(ResponseViews.Minimal.class) String wrappedDekB64,
        @JsonView(ResponseViews.Minimal.class) String ownerAppId,
        @JsonView(ResponseViews.Minimal.class) String detail,
        // V17, full view only, for the same reason as on DekIssueResultItem.
        @JsonView(ResponseViews.Full.class) String errorCode,
        @JsonView(ResponseViews.Full.class) String keyUse,
        @JsonView(ResponseViews.Full.class) String algorithm,
        @JsonView(ResponseViews.Full.class) String dataClassification,
        @JsonView(ResponseViews.Full.class) String kekVersion,
        @JsonView(ResponseViews.Full.class) String dekName,
        @JsonView(ResponseViews.Full.class) String rotationPolicy,
        @JsonView(ResponseViews.Full.class) OffsetDateTime validUntil,
        @JsonView(ResponseViews.Full.class) String expiryMode,
        @JsonView(ResponseViews.Full.class) Integer graceDays
) {
    /** {@code d} is null when the caller didn't ask for full detail. */
    public static DekUnwrapResultItem success(String key, UUID edekId, String wrappedDekB64, String ownerAppId, DekDetails d) {
        return d == null
                ? new DekUnwrapResultItem(key, "success", edekId, wrappedDekB64, ownerAppId, null, null,
                        null, null, null, null, null, null, null, null, null)
                : new DekUnwrapResultItem(key, "success", edekId, wrappedDekB64, ownerAppId, null, null,
                        d.keyUse(), d.algorithm(), d.dataClassification(), d.kekVersion(), d.dekName(),
                        d.rotationPolicy(), d.validUntil(), d.expiryMode(), d.graceDays());
    }

    public static DekUnwrapResultItem error(String key, String errorCode, String detail) {
        return new DekUnwrapResultItem(key, "error", null, null, null, detail, errorCode,
                null, null, null, null, null, null, null, null, null);
    }
}
