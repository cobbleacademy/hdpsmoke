package com.hsm.core.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

/**
 * One item of a POST /dek/unwrap request. {@code keyUse} (V17, optional): what the caller
 * will use the DEK for; a DEK of another use is refused. Left out, nothing is checked.
 */
public record DekUnwrapItem(
        @NotBlank @Size(max = 256) String key,
        @NotNull UUID edekId,
        @Size(max = 16) String keyUse
) {
    public DekUnwrapItem(String key, UUID edekId) {
        this(key, edekId, null);
    }
}
