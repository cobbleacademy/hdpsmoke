package com.hsm.core.service;

import com.hsm.core.crypto.KekClient;
import com.hsm.core.model.EdekHistoryRecord;
import com.hsm.core.model.EdekRecord;
import com.hsm.core.model.RotationStatus;
import com.hsm.core.repository.EdekHistoryRepository;
import com.hsm.core.repository.EdekRecordRepository;
import com.hsm.core.service.KekRegistryService.DekPolicyInput;
import com.hsm.crypto.TransportWrapper;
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

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.time.OffsetDateTime;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Escrow retirement with break-glass enabled: the escrow copy opens only with the
 * break-glass private key (which the service never holds), decrypt answers 410
 * key_retired (recoverable), a reactivated hot copy decrypts until its time is up
 * and the sweep then removes it, and the escrow copy is destroyed when retention
 * ends -- unless the name is under legal hold.
 * In this package so the test can run a sweep "in the future" (doSweep(now)).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureTestRestTemplate
@ActiveProfiles("demo")
class DekEscrowRetirementTest {

    private static final String APP = "payments-svc";
    private static final KeyPair ESCROW_KEYS = rsaKeyPair();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:h2:mem:dekescrow-" + System.nanoTime() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
        registry.add("hsm.break-glass.enabled", () -> "true");
        registry.add("hsm.break-glass.escrow-kek-name", () -> "test-break-glass-kek");
        registry.add("hsm.break-glass.escrow-kek-version", () -> "v1");
        registry.add("hsm.break-glass.escrow-public-key-pem", DekEscrowRetirementTest::publicKeyPem);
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
    @Autowired
    private KekClient kekClient;

    private static KeyPair rsaKeyPair() {
        try {
            KeyPairGenerator g = KeyPairGenerator.getInstance("RSA");
            g.initialize(2048);
            return g.generateKeyPair();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String publicKeyPem() {
        return "-----BEGIN PUBLIC KEY-----\n"
                + Base64.getMimeEncoder(64, "\n".getBytes()).encodeToString(ESCROW_KEYS.getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n";
    }

    private static String name(String label) {
        return "escrow." + label + "." + UUID.randomUUID().toString().substring(0, 8);
    }

    private static HttpHeaders headers() {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        h.set("Authorization", "Bearer demo-token-payments-svc");
        h.set("X-App-ID", APP);
        h.set("X-Response-Detail", "full");
        return h;
    }

    private Map<?, ?> encrypt(String plaintext, String dekName) {
        ResponseEntity<Map> resp = rest.postForEntity("/api/sensec/hsm/v1/encrypt", new HttpEntity<>(
                Map.of("plaintext", plaintext, "dek_name", dekName), headers()), Map.class);
        assertEquals(HttpStatus.CREATED, resp.getStatusCode(), String.valueOf(resp.getBody()));
        return resp.getBody();
    }

    private ResponseEntity<Map> decrypt(Map<?, ?> encrypted) {
        return rest.postForEntity("/api/sensec/hsm/v1/decrypt", new HttpEntity<>(
                Map.of("ciphertext", encrypted.get("ciphertext")), headers()), Map.class);
    }

    private String kekNameOf(EdekRecord r) {
        return r.getKekName() == null ? registry.getLegacyDefaultKekName() : r.getKekName();
    }

    private byte[] plainDek(EdekRecord r) {
        return kekClient.unwrapDek(Base64.getDecoder().decode(r.getEdekBlob()), kekNameOf(r), r.getKekVersion());
    }

    /** Encrypt under an escrow name, rotate it away, and retire it; returns the token and the hot row as it was. */
    private Object[] retiredUnderEscrow(String n, int retentionDays) {
        registry.addOrUpdateEntry(APP, n, null, registry.getLegacyDefaultKekName(),
                new DekPolicyInput("age", null, null, 0, "escrow", retentionDays));
        Map<?, ?> token = encrypt("escrowed secret", n);
        UUID id = UUID.fromString((String) token.get("edek_id"));
        rotation.rotateNamedDeks(0);
        EdekRecord hot = edeks.findById(id).orElseThrow();
        assertTrue(retirement.sweep("test").retired() >= 1);
        return new Object[]{token, hot};
    }

    @Test
    void escrowCopyOpensOnlyWithTheBreakGlassPrivateKeyAndDecryptAnswers410Retired() {
        String n = name("retire");
        registry.addOrUpdateEntry(APP, n, null, registry.getLegacyDefaultKekName(),
                new DekPolicyInput("age", null, null, 0, "escrow", 30));
        Map<?, ?> token = encrypt("escrowed secret", n);
        UUID id = UUID.fromString((String) token.get("edek_id"));
        rotation.rotateNamedDeks(0);
        byte[] originalDek = plainDek(edeks.findById(id).orElseThrow());

        DekRetirementService.Result result = retirement.sweep("test");

        assertTrue(result.retired() >= 1);
        assertFalse(edeks.existsById(id));
        EdekHistoryRecord h = history.findById(id).orElseThrow();
        assertEquals(EdekHistoryRecord.STATUS_RETIRED, h.getStatus());
        assertEquals("escrow", h.getExpiryMode());
        assertEquals("test-break-glass-kek", h.getEscrowKekName());
        assertNotNull(h.getEscrowUntil());
        assertTrue(h.getEscrowUntil().isAfter(OffsetDateTime.now().plusDays(29)));
        byte[] escrowed = TransportWrapper.unwrap(Base64.getDecoder().decode(h.getEscrowBlob()), ESCROW_KEYS.getPrivate());
        assertArrayEquals(originalDek, escrowed, "the escrow blob is the same DEK, wrapped for the break-glass key");

        ResponseEntity<Map> dec = decrypt(token);
        assertEquals(HttpStatus.GONE, dec.getStatusCode());
        assertEquals("key_retired", dec.getBody().get("error"));
        assertEquals(Boolean.TRUE, dec.getBody().get("recoverable"));
    }

    @Test
    void reactivatedCopyDecryptsUntilItsTimeIsUpThenTheSweepRemovesIt() {
        String n = name("reactivate");
        Object[] r = retiredUnderEscrow(n, 30);
        Map<?, ?> token = (Map<?, ?>) r[0];
        EdekRecord was = (EdekRecord) r[1];
        EdekHistoryRecord h = history.findById(was.getEdekId()).orElseThrow();

        // What the break-glass CLI does: escrow -> plain DEK -> wrapped under the normal KEK, hot row with a deadline.
        byte[] dek = TransportWrapper.unwrap(Base64.getDecoder().decode(h.getEscrowBlob()), ESCROW_KEYS.getPrivate());
        KekClient.WrapResult wrapped = kekClient.wrapDek(dek, kekNameOf(was));
        EdekRecord hot = new EdekRecord(was.getEdekId(), was.getAppId(),
                Base64.getEncoder().encodeToString(wrapped.edekBytes()), wrapped.kekVersion(), was.getKekName(),
                was.getAlgorithm(), was.getEncoding(), was.getDataClassification(), was.getFingerprint(), was.getDekName());
        hot.clearCurrentDekName();
        hot.setRotationStatus(RotationStatus.ROTATED);
        hot.setRotatedAt(was.getRotatedAt());
        hot.setReactivatedUntil(OffsetDateTime.now().plusHours(1));
        edeks.save(hot);

        ResponseEntity<Map> during = decrypt(token);
        assertEquals(HttpStatus.OK, during.getStatusCode(), String.valueOf(during.getBody()));
        assertEquals("escrowed secret", during.getBody().get("plaintext"));
        assertEquals(0, retirement.sweep("test").reactivationsEnded(), "still inside the reactivation window");

        EdekRecord expired = edeks.findById(was.getEdekId()).orElseThrow();
        expired.setReactivatedUntil(OffsetDateTime.now().minusMinutes(1));
        edeks.save(expired);
        ResponseEntity<Map> after = decrypt(token);
        assertEquals(HttpStatus.GONE, after.getStatusCode(), "refused as soon as the time is up, before any sweep");
        assertEquals("key_retired", after.getBody().get("error"));

        assertEquals(1, retirement.sweep("test").reactivationsEnded());
        assertFalse(edeks.existsById(was.getEdekId()));
        assertEquals(EdekHistoryRecord.STATUS_RETIRED, history.findById(was.getEdekId()).orElseThrow().getStatus(),
                "the escrow copy is untouched");
    }

    @Test
    void escrowCopyIsDestroyedWhenRetentionEndsUnlessUnderLegalHold() {
        String held = name("held");
        String free = name("free");
        UUID heldId = ((EdekRecord) retiredUnderEscrow(held, 10)[1]).getEdekId();
        Object[] freeRun = retiredUnderEscrow(free, 10);
        UUID freeId = ((EdekRecord) freeRun[1]).getEdekId();
        registry.setLegalHold(APP, held, true);

        DekRetirementService.Result result = retirement.doSweep(OffsetDateTime.now().plusDays(11));

        assertTrue(result.destroyed() >= 1);
        EdekHistoryRecord destroyed = history.findById(freeId).orElseThrow();
        assertEquals(EdekHistoryRecord.STATUS_DESTROYED, destroyed.getStatus());
        assertNull(destroyed.getEscrowBlob());
        assertNotNull(destroyed.getDestroyedAt());
        EdekHistoryRecord kept = history.findById(heldId).orElseThrow();
        assertEquals(EdekHistoryRecord.STATUS_RETIRED, kept.getStatus());
        assertNotNull(kept.getEscrowBlob());

        ResponseEntity<Map> dec = decrypt((Map<?, ?>) freeRun[0]);
        assertEquals(HttpStatus.GONE, dec.getStatusCode());
        assertEquals("key_destroyed", dec.getBody().get("error"));
    }
}
