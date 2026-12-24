package com.hsm.core.model;

import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * What a DEK may be used for (V17). One key, one job: a data key encrypts directly with
 * AES-256-GCM; a token or surrogate key is only ever the input of HKDF-SHA256, which
 * derives de-identification's own keys (java/docs/DEIDENTIFICATION.md section 7).
 */
public enum KeyUse {
    DATA("data", "AES-256-GCM"),
    TOKEN("token", "HKDF-SHA256"),
    SURROGATE("surrogate", "HKDF-SHA256");

    private final String wire;
    private final String algorithm;

    KeyUse(String wire, String algorithm) {
        this.wire = wire;
        this.algorithm = algorithm;
    }

    /** The name in the database and the API. */
    public String wire() {
        return wire;
    }

    /** What the raw DEK itself is used with; stored in edek_records.algorithm. */
    public String algorithm() {
        return algorithm;
    }

    /** Blank or null is DATA. Throws IllegalArgumentException, with the allowed values, for anything unknown. */
    public static KeyUse parse(String value) {
        if (value == null || value.isBlank()) {
            return DATA;
        }
        String v = value.trim().toLowerCase(Locale.ROOT);
        return Arrays.stream(values()).filter(u -> u.wire.equals(v)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("key_use must be one of "
                        + Arrays.stream(values()).map(KeyUse::wire).collect(Collectors.joining(", ")) + " (got '" + value + "')"));
    }
}
