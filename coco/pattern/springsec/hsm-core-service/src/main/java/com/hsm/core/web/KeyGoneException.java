package com.hsm.core.web;

import org.springframework.http.HttpStatus;

/**
 * 410 Gone for an EDEK whose DEK has been retired (V16). {@code error} is
 * key_retired (a break-glass escrow copy still exists) or key_destroyed (no copy
 * exists anywhere); {@code recoverable} says the same as a boolean. Rendered by
 * GlobalExceptionHandler as {"detail", "error", "recoverable"}.
 */
public class KeyGoneException extends ApiException {

    public static final String KEY_RETIRED = "key_retired";
    public static final String KEY_DESTROYED = "key_destroyed";

    private final String error;

    public KeyGoneException(String error, String message) {
        super(HttpStatus.GONE, error, message);
        this.error = error;
    }

    public static KeyGoneException retired() {
        return new KeyGoneException(KEY_RETIRED,
                "The DEK for this EDEK was retired; only a break-glass recovery can restore it");
    }

    public static KeyGoneException destroyed() {
        return new KeyGoneException(KEY_DESTROYED, "The DEK for this EDEK was destroyed and can't be recovered");
    }

    public String getError() {
        return error;
    }

    public boolean isRecoverable() {
        return KEY_RETIRED.equals(error);
    }
}
