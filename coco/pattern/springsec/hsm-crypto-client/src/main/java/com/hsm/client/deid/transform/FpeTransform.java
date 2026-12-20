package com.hsm.client.deid.transform;

import com.hsm.client.deid.ColumnTransform;
import com.hsm.client.deid.DeidException;
import com.hsm.client.deid.FieldOptions;
import com.hsm.client.deid.FieldStats;
import com.hsm.crypto.Ff1;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * {@code fpe}: FF1 format-preserving encryption (DEIDENTIFICATION.md section 4.8).
 *
 * <pre>
 * key   = HKDF-SHA256(token DEK, info = "hsm-deid-fpe-ff1-v1", L = 32)
 * tweak = UTF-8(domain)
 * ssn: 123-45-6789  →  804-71-2265     (digits encrypted, the dashes stay where they were)
 * </pre>
 *
 * <ul>
 *   <li>Characters in the {@code alphabet} are encrypted together as one FF1 numeral
 *       string; every other character stays in place, so the output keeps the
 *       value's length and layout and passes the same format checks.</li>
 *   <li>Deterministic per key and domain, so it joins across files; reversible with
 *       the key ({@link #reverse}). A calendar token key gives each window its own
 *       outputs.</li>
 *   <li>FF1 needs at least {@link Ff1#minLength} alphabet characters (6 digits); a
 *       shorter value fails the run rather than be sent weakly protected.</li>
 *   <li>Derived from the value, so not allowed on a Safe Harbor identifier (as
 *       {@code tokenize}).</li>
 * </ul>
 * Pinned by {@code deid-test-vectors.json} ("fpe").
 */
public final class FpeTransform implements ColumnTransform {

    /** The {@code alphabet} option's values. */
    enum Alphabet {
        DIGITS("digits", "0123456789"),
        UPPER("upper", "ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
        LOWER("lower", "abcdefghijklmnopqrstuvwxyz"),
        ALNUM_UPPER("alnum-upper", "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"),
        ALNUM_LOWER("alnum-lower", "0123456789abcdefghijklmnopqrstuvwxyz"),
        ALNUM("alnum", "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz");

        final String label;
        final String chars;

        Alphabet(String label, String chars) {
            this.label = label;
            this.chars = chars;
        }

        static Alphabet fromLabel(String label) {
            for (Alphabet a : values()) {
                if (a.label.equals(label)) {
                    return a;
                }
            }
            throw new IllegalArgumentException("fpe alphabet must be digits, upper, lower, alnum-upper, alnum-lower or alnum");
        }
    }

    private final Alphabet alphabet;
    private final byte[] key;
    private final byte[] tweak;
    private final String domain;

    private FpeTransform(Alphabet alphabet, byte[] key, String domain) {
        this.alphabet = alphabet;
        this.key = key;
        this.domain = domain;
        this.tweak = domain.getBytes(StandardCharsets.UTF_8);
    }

    /** @param key the derived fpe key, owned by the TokenKeyProvider; not copied */
    public static FpeTransform create(FieldOptions options, byte[] key, String domain) {
        Alphabet alphabet = Alphabet.fromLabel(options.string("alphabet", "digits").toLowerCase(Locale.ROOT));
        options.rejectUnknown("fpe");
        return new FpeTransform(alphabet, key, domain);
    }

    @Override
    public Method method() {
        return Method.FPE;
    }

    @Override
    public String apply(String value, Map<String, String> record, FieldStats stats) {
        return run(value, true);
    }

    /** The original value of an {@code fpe} output, with the same key and domain. */
    public String reverse(String value) {
        return run(value, false);
    }

    private String run(String value, boolean encrypt) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        int[] positions = new int[value.length()];
        byte[] numerals = new byte[value.length()];
        int n = 0;
        for (int i = 0; i < value.length(); i++) {
            int idx = alphabet.chars.indexOf(value.charAt(i));
            if (idx >= 0) {
                positions[n] = i;
                numerals[n++] = (byte) idx;
            }
        }
        int radix = alphabet.chars.length();
        if (n < Ff1.minLength(radix)) {
            throw DeidException.badValue("fpe needs at least " + Ff1.minLength(radix) + " characters from the "
                    + alphabet.label + " alphabet, found " + n);
        }
        byte[] in = java.util.Arrays.copyOf(numerals, n);
        byte[] out = encrypt ? Ff1.encrypt(key, radix, tweak, in) : Ff1.decrypt(key, radix, tweak, in);
        char[] result = value.toCharArray();
        for (int j = 0; j < n; j++) {
            result[positions[j]] = alphabet.chars.charAt(out[j]);
        }
        return new String(result);
    }

    @Override
    public Map<String, Object> describe() {
        Map<String, Object> d = new LinkedHashMap<>();
        d.put("domain", domain);
        d.put("alphabet", alphabet.label);
        return d;
    }
}
