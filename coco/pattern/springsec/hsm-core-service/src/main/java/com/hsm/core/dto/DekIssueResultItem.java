package com.hsm.core.dto;

import com.fasterxml.jackson.annotation.JsonView;
import com.hsm.core.web.ResponseViews;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * One result of a batch /dek/issue call, correlated back by {@code key}.
 * Exactly one of (edekId+wrappedDekB64+ownerAppId) / detail is populated,
 * selected by {@code status} ("success" | "error") -- same partial-failure
 * shape as BatchEncryptResultItem.
 *
 * <p>{@code ownerAppId} is the record's permanent owner -- not necessarily
 * this caller, once V14 cross-app encrypt grants are in play. The caller
 * MUST use this (never its own app_id) as the AES-GCM AAD for its local
 * encrypt, exactly matching what EncryptionService uses server-side for the
 * /encrypt path. Omitting this field was a real, confirmed bug: a
 * grant-authorized cross-app reuse of a dek_name via /dek/issue previously
 * gave the caller no way to learn the true owner, so any caller using its
 * own app_id (the obvious, only thing it actually had) produced a token
 * nothing could ever decrypt again -- see EncryptionService.ResolvedDek's
 * javadoc for the full reasoning and how this was reproduced end-to-end.
 */
public record DekIssueResultItem(
        @JsonView(ResponseViews.Minimal.class) String key,
        @JsonView(ResponseViews.Minimal.class) String status,
        @JsonView(ResponseViews.Minimal.class) UUID edekId,
        @JsonView(ResponseViews.Minimal.class) String wrappedDekB64,
        @JsonView(ResponseViews.Minimal.class) String ownerAppId,
        @JsonView(ResponseViews.Minimal.class) String detail,
        @JsonView(ResponseViews.Minimal.class) boolean reused,
        // Full view only (X-Response-Detail: full): clients built before V16 map this
        // item strictly and would fail on fields they don't know. errorCode is set on an
        // error, the rest on a success; see DekDetails for when one is null.
        @JsonView(ResponseViews.Full.class) String errorCode,
        @JsonView(ResponseViews.Full.class) String keyUse,
        @JsonView(ResponseViews.Full.class) String algorithm,
        @JsonView(ResponseViews.Full.class) String dataClassification,
        @JsonView(ResponseViews.Full.class) String kekVersion,
        @JsonView(ResponseViews.Full.class) String rotationPolicy,
        @JsonView(ResponseViews.Full.class) OffsetDateTime validUntil,
        @JsonView(ResponseViews.Full.class) String expiryMode,
        @JsonView(ResponseViews.Full.class) Integer graceDays
) {
    public static DekIssueResultItem success(String key, UUID edekId, String wrappedDekB64, String ownerAppId,
                                             boolean reused, DekDetails d) {
        return new DekIssueResultItem(key, "success", edekId, wrappedDekB64, ownerAppId, null, reused, null,
                d.keyUse(), d.algorithm(), d.dataClassification(), d.kekVersion(), d.rotationPolicy(), d.validUntil(),
                d.expiryMode(), d.graceDays());
    }

    public static DekIssueResultItem error(String key, String errorCode, String detail) {
        return new DekIssueResultItem(key, "error", null, null, null, detail, false, errorCode,
                null, null, null, null, null, null, null, null);
    }
}
