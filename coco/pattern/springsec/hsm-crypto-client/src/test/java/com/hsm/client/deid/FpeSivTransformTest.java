package com.hsm.client.deid;

import com.fasterxml.jackson.databind.JsonNode;
import com.hsm.client.deid.transform.FpeTransform;
import com.hsm.client.deid.transform.SivTransform;
import org.junit.jupiter.api.Test;

import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.hsm.client.deid.DeidTestSupport.OTHER_VENDOR_KEY_ID;
import static com.hsm.client.deid.DeidTestSupport.TOKEN_KEY_ID;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** fpe (FF1) and siv (AES-SIV): the shared vectors, reversal, format, and the profile rules. */
class FpeSivTransformTest {

    private final TokenKeyProvider keys = new TokenKeyProvider(DeidTestSupport.standardKeys());

    private FpeTransform fpe(String domain, String alphabet, UUID keyId) {
        return FpeTransform.create(new FieldOptions(Map.of("alphabet", alphabet)),
                keys.key(keyId, TokenKeyProvider.FPE_LABEL), domain);
    }

    private SivTransform siv(String domain, Map<String, Object> options, UUID keyId) {
        return SivTransform.create(new FieldOptions(options),
                keys.key(keyId, TokenKeyProvider.SIV_LABEL, TokenKeyProvider.SIV_KEY_LENGTH), domain);
    }

    private static String run(ColumnTransform t, String value) {
        return t.apply(value, Map.of(), new FieldStats());
    }

    @Test
    void derivedKeysMatchTheVectors() {
        JsonNode v = DeidTestSupport.vectors();
        assertEquals(v.get("fpe_key").get("key_hex").asText(),
                HexFormat.of().formatHex(keys.key(TOKEN_KEY_ID, TokenKeyProvider.FPE_LABEL)));
        assertEquals(v.get("siv_key").get("key_hex").asText(), HexFormat.of().formatHex(
                keys.key(TOKEN_KEY_ID, TokenKeyProvider.SIV_LABEL, TokenKeyProvider.SIV_KEY_LENGTH)));
    }

    @Test
    void fpeMatchesTheIndependentVectorsAndReverses() {
        JsonNode cases = DeidTestSupport.vectors().get("fpe");
        assertTrue(cases.size() >= 5);
        for (JsonNode c : cases) {
            FpeTransform t = fpe(c.get("domain").asText(), c.get("alphabet").asText(), TOKEN_KEY_ID);
            String value = c.get("value").asText();
            String output = run(t, value);
            assertEquals(c.get("output").asText(), output, c.toString());
            assertEquals(value, t.reverse(output));
        }
    }

    @Test
    void fpeKeepsLayoutAndCharacterClasses() {
        String out = run(fpe("ssn", "digits", TOKEN_KEY_ID), "123-45-6789");
        assertTrue(out.matches("\\d{3}-\\d{2}-\\d{4}"), out);
        String plate = run(fpe("plate", "alnum-upper", TOKEN_KEY_ID), "AB 1234");
        assertTrue(plate.matches("[0-9A-Z]{2} [0-9A-Z]{4}"), plate);
    }

    @Test
    void fpeDiffersByDomainAndVendorKey() {
        String a = run(fpe("ssn", "digits", TOKEN_KEY_ID), "123-45-6789");
        assertNotEquals(a, run(fpe("ssn-2027q1", "digits", TOKEN_KEY_ID), "123-45-6789"));
        assertNotEquals(a, run(fpe("ssn", "digits", OTHER_VENDOR_KEY_ID), "123-45-6789"));
    }

    @Test
    void fpeRefusesTooFewCharactersAndUnknownOptions() {
        FpeTransform t = fpe("zip", "digits", TOKEN_KEY_ID);
        DeidException e = assertThrows(DeidException.class, () -> run(t, "12-345"));
        assertTrue(e.getMessage().contains("at least 6"), e.getMessage());
        assertTrue(!e.getMessage().contains("12-345"), "never the value");
        assertThrows(IllegalArgumentException.class, () -> fpe("ssn", "hex", TOKEN_KEY_ID));
        assertThrows(IllegalArgumentException.class, () -> FpeTransform.create(
                new FieldOptions(Map.of("keep-last", 4)), new byte[32], "ssn"));
        assertNull(run(t, null));
        assertEquals("", run(t, ""));
    }

    @Test
    void sivMatchesTheIndependentVectorsAndReverses() {
        JsonNode cases = DeidTestSupport.vectors().get("siv");
        assertTrue(cases.size() >= 4);
        for (JsonNode c : cases) {
            SivTransform t = siv(c.get("domain").asText(), Map.of("normalize", c.get("normalize").asText()), TOKEN_KEY_ID);
            String token = run(t, c.get("value").asText());
            assertEquals(c.get("token").asText(), token, c.toString());
            assertEquals(c.get("value").asText().strip(), t.reverse(token));
        }
    }

    @Test
    void sivDetectsTamperingAndTheWrongDomain() {
        String token = run(siv("member", Map.of(), TOKEN_KEY_ID), "M1234567");
        char last = token.charAt(token.length() - 1);
        String tampered = token.substring(0, token.length() - 1) + (last == 'A' ? 'B' : 'A');
        assertThrows(DeidException.class, () -> siv("member", Map.of(), TOKEN_KEY_ID).reverse(tampered));
        assertThrows(DeidException.class, () -> siv("email", Map.of(), TOKEN_KEY_ID).reverse(token));
        assertThrows(DeidException.class, () -> siv("member", Map.of(), TOKEN_KEY_ID).reverse("tk_abc"));
        String custom = run(siv("member", Map.of("prefix", "acme_"), TOKEN_KEY_ID), "M1234567");
        assertTrue(custom.startsWith("acme_"));
    }

    @Test
    void profileAcceptsADekNameAndRefusesBothKeyForms() {
        DeidProfile byName = DeidTestSupport.profile("""
                id: cal
                version: 1
                hipaa-basis: expert-determination
                expert-report: ER-1
                token-key-dek-name: deid-giftcard-zen-tok
                token-domain: member
                fields:
                  - {name: ssn, phi: ssn, method: fpe}
                  - {name: member_id, method: siv}
                output: {file: out.csv}
                """);
        assertEquals("deid-giftcard-zen-tok", byName.tokenKeyDekName());
        assertNull(byName.tokenKeyEdekId());
        assertEquals(List.of(), ProfileValidator.problems(byName, null));
        assertEquals(TOKEN_KEY_ID, byName.withTokenKeyEdekId(TOKEN_KEY_ID).tokenKeyEdekId());

        DeidValidationException both = assertThrows(DeidValidationException.class, () -> DeidTestSupport.profile("""
                id: both
                version: 1
                hipaa-basis: expert-determination
                expert-report: ER-1
                token-key-dek-name: deid-giftcard-zen-tok
                token-key-edek-id: 6f1c0000-0000-4000-8000-000000000001
                fields: [{name: a, method: siv, domain: d}]
                output: {file: out.csv}
                """));
        assertTrue(both.problems().contains("set token-key-edek-id or token-key-dek-name, not both"), both.problems().toString());
    }

    @Test
    void validatorTreatsFpeAndSivLikeTokenize() {
        DeidProfile noKey = DeidTestSupport.profile("""
                id: nokey
                version: 1
                hipaa-basis: safe-harbor
                token-domain: member
                fields:
                  - {name: account_no, phi: account, method: fpe}
                  - {name: member_id, method: siv}
                output: {file: out.csv}
                """);
        List<String> problems = ProfileValidator.problems(noKey, null);
        assertTrue(problems.stream().anyMatch(p -> p.contains("fpe needs token-key-edek-id or token-key-dek-name")), problems.toString());
        assertTrue(problems.stream().anyMatch(p -> p.contains("siv needs token-key-edek-id or token-key-dek-name")), problems.toString());
        assertTrue(problems.stream().anyMatch(p -> p.contains("safe-harbor allows only drop or surrogate")
                && p.contains("derived from the value")), problems.toString());
    }
}
