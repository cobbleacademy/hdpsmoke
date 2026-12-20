package com.hsm.crypto;

import org.junit.jupiter.api.Test;

import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * FF1 against the NIST SP 800-38G sample vectors (AES-128 samples 1-3, AES-256 samples
 * 7-9), and AES-SIV against RFC 5297 appendix A.1 (deterministic) and A.2 (with a nonce
 * as associated data).
 */
class FpeSivVectorsTest {

    private static final HexFormat HEX = HexFormat.of();
    private static final String ALPHABET36 = "0123456789abcdefghijklmnopqrstuvwxyz";
    private static final byte[] K128 = HEX.parseHex("2b7e151628aed2a6abf7158809cf4f3c");
    private static final byte[] K256 = HEX.parseHex("2b7e151628aed2a6abf7158809cf4f3cef4359d8d580aa4f7f036d6f04fc6a94");
    private static final byte[] TWEAK_10 = HEX.parseHex("39383736353433323130");
    private static final byte[] TWEAK_11 = HEX.parseHex("3737373770717273373737");

    private static byte[] numerals(String s) {
        byte[] out = new byte[s.length()];
        for (int i = 0; i < s.length(); i++) {
            out[i] = (byte) ALPHABET36.indexOf(s.charAt(i));
        }
        return out;
    }

    private static String text(byte[] n) {
        StringBuilder b = new StringBuilder();
        for (byte x : n) {
            b.append(ALPHABET36.charAt(x));
        }
        return b.toString();
    }

    private static void ff1(byte[] key, int radix, byte[] tweak, String pt, String ct) {
        assertEquals(ct, text(Ff1.encrypt(key, radix, tweak, numerals(pt))));
        assertEquals(pt, text(Ff1.decrypt(key, radix, tweak, numerals(ct))));
    }

    @Test
    void ff1NistSamples() {
        ff1(K128, 10, new byte[0], "0123456789", "2433477484");
        ff1(K128, 10, TWEAK_10, "0123456789", "6124200773");
        ff1(K128, 36, TWEAK_11, "0123456789abcdefghi", "a9tv40mll9kdu509eum");
        ff1(K256, 10, new byte[0], "0123456789", "6657667009");
        ff1(K256, 10, TWEAK_10, "0123456789", "1001623463");
        ff1(K256, 36, TWEAK_11, "0123456789abcdefghi", "xs8a0azh2avyalyzuwd");
    }

    @Test
    void ff1RefusesTooSmallADomainAndOutOfRangeNumerals() {
        assertEquals(6, Ff1.minLength(10));
        assertEquals(4, Ff1.minLength(36));
        assertThrows(IllegalArgumentException.class, () -> Ff1.encrypt(K256, 10, new byte[0], numerals("12345")));
        assertThrows(IllegalArgumentException.class, () -> Ff1.encrypt(K256, 10, new byte[0], numerals("12345a")));
        assertThrows(IllegalArgumentException.class, () -> Ff1.encrypt(new byte[15], 10, new byte[0], numerals("123456")));
    }

    @Test
    void sivRfc5297A1Deterministic() {
        byte[] key = HEX.parseHex("fffefdfcfbfaf9f8f7f6f5f4f3f2f1f0f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff");
        byte[] ad = HEX.parseHex("101112131415161718191a1b1c1d1e1f2021222324252627");
        byte[] pt = HEX.parseHex("112233445566778899aabbccddee");
        byte[] expected = HEX.parseHex("85632d07c6e8f37f950acd320a2ecc9340c02b9690c4dc04daef7f6afe5c");

        assertArrayEquals(expected, AesSiv.encrypt(key, pt, ad));
        assertArrayEquals(pt, AesSiv.decrypt(key, expected, ad));
    }

    @Test
    void sivRfc5297A2WithNonce() {
        byte[] key = HEX.parseHex("7f7e7d7c7b7a79787776757473727170404142434445464748494a4b4c4d4e4f");
        byte[] ad1 = HEX.parseHex("00112233445566778899aabbccddeeffdeaddadadeaddadaffeeddccbbaa99887766554433221100");
        byte[] ad2 = HEX.parseHex("102030405060708090a0");
        byte[] nonce = HEX.parseHex("09f911029d74e35bd84156c5635688c0");
        byte[] pt = HEX.parseHex("7468697320697320736f6d6520706c61696e7465787420746f20656e6372797074207573696e67205349562d414553");
        byte[] expected = HEX.parseHex("7bdb6e3b432667eb06f4d14bff2fbd0fcb900f2fddbe404326601965c889bf17"
                + "dba77ceb094fa663b7a3f748ba8af829ea64ad544a272e9c485b62a3fd5c0d");

        assertArrayEquals(expected, AesSiv.encrypt(key, pt, ad1, ad2, nonce));
        assertArrayEquals(pt, AesSiv.decrypt(key, expected, ad1, ad2, nonce));
    }

    @Test
    void sivRejectsTamperingWrongAssociatedDataAndShortInput() {
        byte[] key = new byte[64];
        byte[] out = AesSiv.encrypt(key, "123-45-6789".getBytes(), "ssn".getBytes());
        assertEquals(16 + 11, out.length);
        byte[] tampered = out.clone();
        tampered[20] ^= 1;
        assertThrows(IllegalArgumentException.class, () -> AesSiv.decrypt(key, tampered, "ssn".getBytes()));
        assertThrows(IllegalArgumentException.class, () -> AesSiv.decrypt(key, out, "member".getBytes()));
        assertThrows(IllegalArgumentException.class, () -> AesSiv.decrypt(key, new byte[15]));
        assertThrows(IllegalArgumentException.class, () -> AesSiv.encrypt(new byte[16], new byte[1]));
        assertArrayEquals(out, AesSiv.encrypt(key, "123-45-6789".getBytes(), "ssn".getBytes()), "deterministic");
    }
}
