package com.hsm.crypto;

import org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider;
import org.bouncycastle.jcajce.spec.FPEParameterSpec;

import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;
import java.security.GeneralSecurityException;

/**
 * FF1 format-preserving encryption (NIST SP 800-38G Rev. 1) with AES, through BC-FIPS
 * in approved-only mode. Input and output are numeral strings: each byte is one
 * numeral in {@code [0, radix)}, and the output has the same length and radix.
 *
 * <ul>
 *   <li>Deterministic: the same key, tweak and input always give the same output. The
 *       tweak (public, like a domain name) separates uses of one key.</li>
 *   <li>Reversible with the key: {@link #decrypt} returns the input.</li>
 *   <li>SP 800-38G Rev. 1 requires {@code radix^length >= 1,000,000}; shorter inputs are
 *       refused ({@link #minLength}).</li>
 * </ul>
 * Pinned by the NIST SP 800-38G sample vectors in {@code FpeSivVectorsTest}.
 */
public final class Ff1 {

    /** SP 800-38G Rev. 1: the smallest domain size allowed. */
    public static final long MIN_DOMAIN_SIZE = 1_000_000L;
    public static final int MIN_RADIX = 2;
    /** Numerals are bytes here. */
    public static final int MAX_RADIX = 256;

    private static final String TRANSFORMATION = "AES/FF1/NoPadding";

    static {
        FipsBootstrap.register();
    }

    private Ff1() {
    }

    public static byte[] encrypt(byte[] key, int radix, byte[] tweak, byte[] numerals) {
        return run(Cipher.ENCRYPT_MODE, key, radix, tweak, numerals);
    }

    public static byte[] decrypt(byte[] key, int radix, byte[] tweak, byte[] numerals) {
        return run(Cipher.DECRYPT_MODE, key, radix, tweak, numerals);
    }

    /** The fewest numerals FF1 accepts for {@code radix}: the smallest n with radix^n >= 1,000,000. */
    public static int minLength(int radix) {
        checkRadix(radix);
        int n = 0;
        long size = 1;
        while (size < MIN_DOMAIN_SIZE) {
            size *= radix;
            n++;
        }
        return n;
    }

    private static byte[] run(int mode, byte[] key, int radix, byte[] tweak, byte[] numerals) {
        checkRadix(radix);
        if (key == null || (key.length != 16 && key.length != 24 && key.length != 32)) {
            throw new IllegalArgumentException("FF1 key must be 16, 24 or 32 bytes");
        }
        if (numerals == null || numerals.length < minLength(radix)) {
            throw new IllegalArgumentException("FF1 needs at least " + minLength(radix) + " numerals for radix " + radix);
        }
        for (byte b : numerals) {
            if ((b & 0xff) >= radix) {
                throw new IllegalArgumentException("numeral out of range for radix " + radix);
            }
        }
        try {
            Cipher c = Cipher.getInstance(TRANSFORMATION, BouncyCastleFipsProvider.PROVIDER_NAME);
            c.init(mode, new SecretKeySpec(key, "AES"), new FPEParameterSpec(radix, tweak == null ? new byte[0] : tweak));
            return c.doFinal(numerals);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("FF1 failed", e);
        }
    }

    private static void checkRadix(int radix) {
        if (radix < MIN_RADIX || radix > MAX_RADIX) {
            throw new IllegalArgumentException("FF1 radix must be " + MIN_RADIX + ".." + MAX_RADIX);
        }
    }
}
