package com.hsm.crypto;

import org.bouncycastle.jcajce.provider.BouncyCastleFipsProvider;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Arrays;

/**
 * AES-SIV (RFC 5297): deterministic authenticated encryption. The same key, associated
 * data and plaintext always give the same output, so equal values stay joinable, and
 * the key holder can decrypt and detect tampering.
 *
 * <pre>
 * key = K1 ‖ K2   (32 bytes: AES-128-SIV, 64 bytes: AES-256-SIV)
 * V   = S2V(K1, AD1 … ADn, plaintext)          -- AES-CMAC chain
 * C   = AES-CTR(K2, V with bits 63 and 31 cleared, plaintext)
 * out = V ‖ C     (16 bytes longer than the plaintext)
 * </pre>
 *
 * Built from AES-CMAC (SP 800-38B) and AES-CTR (SP 800-38A) in BC-FIPS approved-only
 * mode. SIV as a mode is not itself in a NIST publication; it is used here for
 * de-identification tokens, never for data at rest (that stays AES-256-GCM).
 * Pinned by the RFC 5297 appendix A vectors in {@code FpeSivVectorsTest}.
 */
public final class AesSiv {

    public static final int SIV_LENGTH = 16;
    private static final int BLOCK = 16;
    private static final String CMAC = "AESCMAC";
    private static final String CTR = "AES/CTR/NoPadding";

    static {
        FipsBootstrap.register();
    }

    private AesSiv() {
    }

    /** {@code V ‖ C}. {@code associatedData} may be empty; each element is one S2V input, in order. */
    public static byte[] encrypt(byte[] key, byte[] plaintext, byte[]... associatedData) {
        checkKey(key);
        byte[] k1 = Arrays.copyOfRange(key, 0, key.length / 2);
        byte[] k2 = Arrays.copyOfRange(key, key.length / 2, key.length);
        try {
            byte[] v = s2v(k1, plaintext, associatedData);
            byte[] c = ctr(k2, v, plaintext);
            byte[] out = Arrays.copyOf(v, SIV_LENGTH + c.length);
            System.arraycopy(c, 0, out, SIV_LENGTH, c.length);
            return out;
        } finally {
            Arrays.fill(k1, (byte) 0);
            Arrays.fill(k2, (byte) 0);
        }
    }

    /**
     * The plaintext of {@code V ‖ C}.
     *
     * @throws IllegalArgumentException when the input is too short or fails authentication
     *                                  (wrong key, wrong associated data, or changed)
     */
    public static byte[] decrypt(byte[] key, byte[] sivAndCiphertext, byte[]... associatedData) {
        checkKey(key);
        if (sivAndCiphertext == null || sivAndCiphertext.length < SIV_LENGTH) {
            throw new IllegalArgumentException("AES-SIV input is shorter than the 16-byte SIV");
        }
        byte[] k1 = Arrays.copyOfRange(key, 0, key.length / 2);
        byte[] k2 = Arrays.copyOfRange(key, key.length / 2, key.length);
        try {
            byte[] v = Arrays.copyOf(sivAndCiphertext, SIV_LENGTH);
            byte[] plaintext = ctr(k2, v, Arrays.copyOfRange(sivAndCiphertext, SIV_LENGTH, sivAndCiphertext.length));
            byte[] expected = s2v(k1, plaintext, associatedData);
            if (!MessageDigest.isEqual(expected, v)) {
                Arrays.fill(plaintext, (byte) 0);
                throw new IllegalArgumentException("AES-SIV authentication failed");
            }
            return plaintext;
        } finally {
            Arrays.fill(k1, (byte) 0);
            Arrays.fill(k2, (byte) 0);
        }
    }

    /** RFC 5297 section 2.4, with the plaintext as the last string. */
    static byte[] s2v(byte[] k1, byte[] plaintext, byte[][] associatedData) {
        try {
            Mac mac = Mac.getInstance(CMAC, BouncyCastleFipsProvider.PROVIDER_NAME);
            mac.init(new SecretKeySpec(k1, "AES"));
            byte[] d = mac.doFinal(new byte[BLOCK]);
            for (byte[] ad : associatedData) {
                d = xor(dbl(d), mac.doFinal(ad));
            }
            byte[] t;
            if (plaintext.length >= BLOCK) {
                t = plaintext.clone();
                int off = t.length - BLOCK;
                for (int i = 0; i < BLOCK; i++) {
                    t[off + i] ^= d[i];
                }
            } else {
                byte[] padded = Arrays.copyOf(plaintext, BLOCK);
                padded[plaintext.length] = (byte) 0x80;
                t = xor(dbl(d), padded);
            }
            byte[] v = mac.doFinal(t);
            Arrays.fill(t, (byte) 0);
            return v;
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("AES-CMAC failed", e);
        }
    }

    private static byte[] ctr(byte[] k2, byte[] v, byte[] input) {
        byte[] q = v.clone();
        q[8] &= 0x7f;
        q[12] &= 0x7f;
        try {
            Cipher c = Cipher.getInstance(CTR, BouncyCastleFipsProvider.PROVIDER_NAME);
            c.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(k2, "AES"), new IvParameterSpec(q));
            return c.doFinal(input);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("AES-CTR failed", e);
        }
    }

    /** Doubling in GF(2^128), RFC 5297 section 2.3. */
    static byte[] dbl(byte[] s) {
        byte[] out = new byte[BLOCK];
        int carry = 0;
        for (int i = BLOCK - 1; i >= 0; i--) {
            int b = s[i] & 0xff;
            out[i] = (byte) ((b << 1) | carry);
            carry = b >>> 7;
        }
        if ((s[0] & 0x80) != 0) {
            out[BLOCK - 1] ^= (byte) 0x87;
        }
        return out;
    }

    private static byte[] xor(byte[] a, byte[] b) {
        byte[] out = new byte[a.length];
        for (int i = 0; i < a.length; i++) {
            out[i] = (byte) (a[i] ^ b[i]);
        }
        return out;
    }

    private static void checkKey(byte[] key) {
        if (key == null || (key.length != 32 && key.length != 48 && key.length != 64)) {
            throw new IllegalArgumentException("AES-SIV key must be 32, 48 or 64 bytes (two AES keys)");
        }
    }
}
