package com.hsm.core.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/** Sets or clears the legal hold on a registered dek_name: while held, none of its DEKs is retired or destroyed. */
public record LegalHoldRequest(
        @NotBlank String appId,
        @NotBlank String dekName,
        @NotNull Boolean legalHold
) {
}
