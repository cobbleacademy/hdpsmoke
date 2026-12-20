package com.hsm.core;

import com.hsm.core.model.EdekHistoryRecord;
import com.hsm.core.model.EdekRecord;
import com.hsm.core.model.RotationStatus;
import com.hsm.core.repository.EdekHistoryRepository;
import com.hsm.core.repository.EdekRecordRepository;
import com.hsm.core.service.DekPolicy;
import com.hsm.core.service.DekRetirementService;
import com.hsm.core.service.KekRegistryService;
import com.hsm.core.service.KekRegistryService.DekPolicyInput;
import com.hsm.core.service.RotationService;
import com.hsm.core.web.ApiException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * DEK lifecycle policy per dek_name (V16), end to end through /encrypt and /decrypt:
 * calendar windows (strict and not), never-rotate names, retirement with shred,
 * grace, legal hold, the registry's validation rules -- and that a name with no
 * policy behaves exactly as before (age rotation, old tokens keep decrypting).
 * Each test uses its own dek_name, so tests never see each other's rows.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureTestRestTemplate
@ActiveProfiles("demo")
class DekPolicyLifecycleTest {

    private static final String APP = "payments-svc";

    @DynamicPropertySource
    static void overrideDatasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:h2:mem:dekpolicy-" + System.nanoTime() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
    }

    @Autowired
    private TestRestTemplate rest;
    @Autowired
    private EdekRecordRepository edeks;
    @Autowired
    private EdekHistoryRepository history;
    @Autowired
    private KekRegistryService registry;
    @Autowired
    private RotationService rotation;
    @Autowired
    private DekRetirementService retirement;

    private static String name(String label) {
        return "policy." + label + "." + UUID.randomUUID().toString().substring(0, 8);
    }

    private void register(String dekName, DekPolicyInput policy) {
        registry.addOrUpdateEntry(APP, dekName, null, registry.getLegacyDefaultKekName(), policy);
    }

    private static HttpHeaders headers(String token, String appId) {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        h.set("Authorization", "Bearer " + token);
        h.set("X-App-ID", appId);
        h.set("X-Response-Detail", "full");
        return h;
    }

    private Map<?, ?> encrypt(String plaintext, String dekName) {
        ResponseEntity<Map> resp = rest.postForEntity("/api/sensec/hsm/v1/encrypt", new HttpEntity<>(
                Map.of("plaintext", plaintext, "dek_name", dekName), headers("demo-token-payments-svc", APP)), Map.class);
        assertEquals(HttpStatus.CREATED, resp.getStatusCode(), String.valueOf(resp.getBody()));
        return resp.getBody();
    }

    private ResponseEntity<Map> decrypt(Map<?, ?> encrypted) {
        return rest.postForEntity("/api/sensec/hsm/v1/decrypt", new HttpEntity<>(
                Map.of("ciphertext", encrypted.get("ciphertext")), headers("demo-token-payments-svc", APP)), Map.class);
    }

    private static UUID edekId(Map<?, ?> encrypted) {
        return UUID.fromString((String) encrypted.get("edek_id"));
    }

    private EdekRecord row(UUID id) {
        return edeks.findById(id).orElseThrow();
    }

    // ---- calendar windows -------------------------------------------------------

    @Test
    void calendarNameGetsTheCurrentUtcQuarterOnFirstMint() {
        String n = name("cal-stamp");
        register(n, new DekPolicyInput("calendar", "P3M", false, null, null, null));

        EdekRecord r = row(edekId(encrypt("v", n)));

        DekPolicy.Window expected = DekPolicy.windowAt("P3M", OffsetDateTime.now());
        assertEquals(expected.from().toInstant(), r.getValidFrom().toInstant());
        assertEquals(expected.until().toInstant(), r.getValidUntil().toInstant());
    }

    @Test
    void strictCalendarRotatesOnTheRequestAfterTheWindowEnds() {
        String n = name("cal-strict");
        register(n, new DekPolicyInput("calendar", "P1M", true, null, null, null));
        Map<?, ?> first = encrypt("first", n);
        UUID oldId = edekId(first);
        EdekRecord old = row(oldId);
        old.setWindow(OffsetDateTime.now().minusMonths(1), OffsetDateTime.now().minusMinutes(1));
        edeks.save(old);

        Map<?, ?> second = encrypt("second", n);

        assertNotEquals(oldId, edekId(second), "the ended window's DEK must not be reused");
        assertEquals(RotationStatus.ROTATED, row(oldId).getRotationStatus());
        assertTrue(row(edekId(second)).getValidUntil().isAfter(OffsetDateTime.now()));
        assertEquals(HttpStatus.OK, decrypt(first).getStatusCode(), "no expiry set: old data still decrypts");
    }

    @Test
    void nonStrictCalendarWaitsForTheScheduler() {
        String n = name("cal-lazy");
        register(n, new DekPolicyInput("calendar", "P1M", false, null, null, null));
        UUID oldId = edekId(encrypt("first", n));
        EdekRecord old = row(oldId);
        old.setWindow(OffsetDateTime.now().minusMonths(1), OffsetDateTime.now().minusMinutes(1));
        edeks.save(old);

        assertEquals(oldId, edekId(encrypt("second", n)), "not strict: reused until the scheduler runs");
        rotation.rotateNamedDeks(1_000_000);   // age cutoff far away: only the calendar sweep can rotate it
        assertEquals(RotationStatus.ROTATED, row(oldId).getRotationStatus());
    }

    // ---- none / age -------------------------------------------------------------

    @Test
    void noneIsNeverRotatedByAge() {
        String n = name("none");
        register(n, new DekPolicyInput("none", null, null, null, null, null));
        UUID id = edekId(encrypt("v", n));

        rotation.rotateNamedDeks(0);

        assertEquals(RotationStatus.CURRENT, row(id).getRotationStatus());
    }

    @Test
    void unregisteredNameStillRotatesByAgeAndOldTokensDecrypt() {
        String n = name("legacy");
        Map<?, ?> first = encrypt("before rotation", n);

        rotation.rotateNamedDeks(0);

        assertEquals(RotationStatus.ROTATED, row(edekId(first)).getRotationStatus());
        assertNotEquals(edekId(first), edekId(encrypt("after", n)));
        ResponseEntity<Map> dec = decrypt(first);
        assertEquals(HttpStatus.OK, dec.getStatusCode());
        assertEquals("before rotation", dec.getBody().get("plaintext"));
    }

    // ---- retirement -------------------------------------------------------------

    @Test
    void shredRetiresAfterGraceAndDecryptAnswers410Destroyed() {
        String n = name("shred");
        register(n, new DekPolicyInput("age", null, null, 0, "shred", null));
        Map<?, ?> first = encrypt("secret", n);
        UUID id = edekId(first);
        rotation.rotateNamedDeks(0);

        ResponseEntity<Map> beforeSweep = decrypt(first);
        assertEquals(HttpStatus.GONE, beforeSweep.getStatusCode(), "refused on every request, even before the sweep");
        assertEquals("key_destroyed", beforeSweep.getBody().get("error"));

        DekRetirementService.Result result = retirement.sweep("test");

        assertTrue(result.retired() >= 1);
        assertFalse(edeks.existsById(id), "moved out of edek_records");
        EdekHistoryRecord h = history.findById(id).orElseThrow();
        assertEquals(EdekHistoryRecord.STATUS_DESTROYED, h.getStatus());
        assertEquals(null, h.getEscrowBlob());
        ResponseEntity<Map> after = decrypt(first);
        assertEquals(HttpStatus.GONE, after.getStatusCode());
        assertEquals("key_destroyed", after.getBody().get("error"));
        assertEquals(Boolean.FALSE, after.getBody().get("recoverable"));
    }

    @Test
    void withinGraceTheRotatedDekStillDecrypts() {
        String n = name("grace");
        register(n, new DekPolicyInput("age", null, null, 30, "shred", null));
        Map<?, ?> first = encrypt("secret", n);
        rotation.rotateNamedDeks(0);

        retirement.sweep("test");

        assertTrue(edeks.existsById(edekId(first)));
        assertEquals(HttpStatus.OK, decrypt(first).getStatusCode());
    }

    @Test
    void legalHoldBlocksRetirement() {
        String n = name("hold");
        register(n, new DekPolicyInput("age", null, null, 0, "shred", null));
        registry.setLegalHold(APP, n, true);
        Map<?, ?> first = encrypt("secret", n);
        rotation.rotateNamedDeks(0);

        retirement.sweep("test");

        assertTrue(edeks.existsById(edekId(first)));
        assertEquals(HttpStatus.OK, decrypt(first).getStatusCode());
    }

    @Test
    void expiryAppliesOnlyToDeksCreatedAfterItWasSet() {
        String n = name("late-expiry");
        Map<?, ?> before = encrypt("minted before expiry was set", n);
        register(n, new DekPolicyInput("age", null, null, 0, "shred", null));
        rotation.rotateNamedDeks(0);

        retirement.sweep("test");

        assertTrue(edeks.existsById(edekId(before)), "a DEK minted under the old terms is never shortened");
        assertEquals(HttpStatus.OK, decrypt(before).getStatusCode());
    }

    // ---- registry rules ---------------------------------------------------------

    @Test
    void registryRejectsInvalidOrShorteningPolicies() {
        String n = name("rules");
        assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, assertThrows(ApiException.class,
                () -> register(n, new DekPolicyInput("calendar", null, null, null, null, null))).getStatus(),
                "calendar needs a period");
        assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, assertThrows(ApiException.class,
                () -> register(n, new DekPolicyInput("age", null, null, null, "escrow", null))).getStatus(),
                "escrow needs break-glass enabled");
        assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, assertThrows(ApiException.class,
                () -> register(n, new DekPolicyInput("none", null, null, null, "shred", null))).getStatus(),
                "nothing to retire when nothing rotates");
        assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, assertThrows(ApiException.class,
                () -> registry.addOrUpdateEntry(APP, null, "pii", registry.getLegacyDefaultKekName(),
                        new DekPolicyInput("none", null, null, null, null, null))).getStatus(),
                "policy belongs on a dek_name row only");

        register(n, new DekPolicyInput("age", null, null, 30, "shred", null));
        assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, assertThrows(ApiException.class,
                () -> register(n, new DekPolicyInput(null, null, null, 10, null, null))).getStatus(),
                "grace can't shrink");
        register(n, new DekPolicyInput(null, null, null, 60, null, null));   // lengthening is fine
        registry.addOrUpdateEntry(APP, n, null, registry.getLegacyDefaultKekName());   // kekName-only update keeps the policy
        assertEquals(60, registry.listEntries().stream().filter(e -> e.getDekName().equals(n)).findFirst().orElseThrow().getGraceDays());
    }

    @Test
    void legalHoldEndpointNeedsItsOwnScope() {
        String n = name("hold-api");
        register(n, DekPolicyInput.NONE);
        Map<String, Object> body = Map.of("app_id", APP, "dek_name", n, "legal_hold", true);

        ResponseEntity<Map> denied = rest.postForEntity("/api/sensec/hsm/v1/admin/kek-registry/legal-hold",
                new HttpEntity<>(body, headers("demo-token-payments-svc", APP)), Map.class);
        ResponseEntity<Map> allowed = rest.postForEntity("/api/sensec/hsm/v1/admin/kek-registry/legal-hold",
                new HttpEntity<>(body, headers("demo-token-ops-admin", "ops-admin")), Map.class);

        assertEquals(HttpStatus.FORBIDDEN, denied.getStatusCode());
        assertEquals(HttpStatus.OK, allowed.getStatusCode(), String.valueOf(allowed.getBody()));
        assertEquals(Boolean.TRUE, allowed.getBody().get("legal_hold"));
    }
}
