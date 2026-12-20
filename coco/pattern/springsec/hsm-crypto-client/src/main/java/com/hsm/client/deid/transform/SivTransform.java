package com.hsm.client.deid.transform;

import com.hsm.client.deid.ColumnTransform;
import com.hsm.client.deid.DeidException;
import com.hsm.client.deid.FieldOptions;
import com.hsm.client.deid.FieldStats;
import com.hsm.crypto.AesSiv;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * {@code siv}: AES-SIV deterministic encryption (DEIDENTIFICATION.md section 4.9).
 *
 * <pre>
 * key   = HKDF-SHA256(token DEK, info = "hsm-deid-siv-v1", L = 64)    -- AES-256-SIV
 * token = prefix + base64url_nopad( AES-SIV(key, AD = UTF-8(domain), normalize(value)) )
 * member_id=M1234567  →  sv_kq3V…    (16-byte SIV + the value's length)
 * </pre>
 *
 * <ul>
 *   <li>Like {@code tokenize}, the same value, key and domain give the same token, so
 *       vendors can join on it; unlike {@code tokenize}, the key holder can turn it
 *       back into the value ({@link #reverse}) and any change to a token is detected.</li>
 *   <li>The token's length follows the value's length.</li>
 *   <li>Derived from the value, so not allowed on a Safe Harbor identifier.</li>
 * </ul>
 * Pinned by {@code deid-test-vectors.json} ("siv").
 */
public final class SivTransform implements ColumnTransform {

    static final String DEFAULT_PREFIX = "sv_";

    private final Normalize normalize;
    private final String prefix;
    private final byte[] key;
    private final byte[] associatedData;
    private final String domain;

    private SivTransform(Normalize normalize, String prefix, byte[] key, String domain) {
        this.normalize = normalize;
        this.prefix = prefix;
        this.key = key;
        this.domain = domain;
        this.associatedData = domain.getBytes(StandardCharsets.UTF_8);
    }

    /** @param key the derived 64-byte siv key, owned by the TokenKeyProvider; not copied */
    public static SivTransform create(FieldOptions options, byte[] key, String domain) {
        Normalize normalize = Normalize.fromLabel(options.string("normalize", "trim"));
        String prefix = options.string("prefix", DEFAULT_PREFIX);
        options.rejectUnknown("siv");
        return new SivTransform(normalize, prefix, key, domain);
    }

    @Override
    public Method method() {
        return Method.SIV;
    }

    @Override
    public String apply(String value, Map<String, String> record, FieldStats stats) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        byte[] out = AesSiv.encrypt(key, normalize.apply(value).getBytes(StandardCharsets.UTF_8), associatedData);
        return prefix + Base64.getUrlEncoder().withoutPadding().encodeToString(out);
    }

    /** The normalized original value of an {@code siv} token, with the same key and domain. */
    public String reverse(String token) {
        if (token == null || token.isEmpty()) {
            return token;
        }
        if (!token.startsWith(prefix)) {
            throw DeidException.badValue("not an siv token (no '" + prefix + "' prefix)");
        }
        try {
            byte[] in = Base64.getUrlDecoder().decode(token.substring(prefix.length()));
            return new String(AesSiv.decrypt(key, in, associatedData), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw DeidException.badValue("siv token can't be decrypted with this key and domain (" + e.getMessage() + ")");
        }
    }

    @Override
    public Map<String, Object> describe() {
        Map<String, Object> d = new LinkedHashMap<>();
        d.put("domain", domain);
        d.put("normalize", normalize.label());
        return d;
    }
}
