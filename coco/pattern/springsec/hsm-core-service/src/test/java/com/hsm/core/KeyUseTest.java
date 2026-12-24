package com.hsm.core;

import com.hsm.core.model.AppRegistration;
import com.hsm.core.model.EdekHistoryRecord;
import com.hsm.core.model.EdekRecord;
import com.hsm.core.model.KeyUse;
import com.hsm.core.repository.AppRegistrationRepository;
import com.hsm.core.repository.EdekRecordRepository;
import com.hsm.core.service.KekRegistryService;
import com.hsm.core.service.KekRegistryService.DekPolicyInput;
import com.hsm.core.service.RotationService;
import com.hsm.core.web.ApiException;
import org.junit.jupiter.api.BeforeEach;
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

import java.security.KeyPairGenerator;
import java.time.OffsetDateTime;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** key_use (V17) end to end with the default mode, enforce, and the full-detail /dek responses. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureTestRestTemplate
@ActiveProfiles("demo")
class KeyUseTest {

    private static final String APP = "payments-svc";
    private static final String V1 = "/api/sensec/hsm/v1";

    @DynamicPropertySource
    static void overrideDatasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:h2:mem:keyuse-" + System.nanoTime() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
    }

    @Autowired
    private TestRestTemplate rest;
    @Autowired
    private EdekRecordRepository edeks;
    @Autowired
    private AppRegistrationRepository apps;
    @Autowired
    private KekRegistryService registry;
    @Autowired
    private RotationService rotation;

    @BeforeEach
    void publicKey() throws Exception {
        AppRegistration app = apps.findById(APP).orElseThrow();
        if (app.getPublicKeyPem() == null) {
            KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
            gen.initialize(2048);
            app.setPublicKeyPem("-----BEGIN PUBLIC KEY-----\n"
                    + Base64.getEncoder().encodeToString(gen.generateKeyPair().getPublic().getEncoded())
                    + "\n-----END PUBLIC KEY-----\n");
            apps.save(app);
        }
    }

    private static String name(String label) {
        return "keyuse." + label + "." + UUID.randomUUID().toString().substring(0, 8);
    }

    private String registered(String label, String keyUse, DekPolicyInput policy) {
        String n = name(label);
        registry.addOrUpdateEntry(APP, n, null, registry.getLegacyDefaultKekName(), policy, keyUse);
        return n;
    }

    private ResponseEntity<Map> post(String path, Object body, boolean full) {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        h.set("Authorization", "Bearer demo-token-payments-svc");
        h.set("X-App-ID", APP);
        if (full) {
            h.set("X-Response-Detail", "full");
        }
        return rest.postForEntity(path, new HttpEntity<>(body, h), Map.class);
    }

    private Map<?, ?> item(String path, Map<String, ?> item, boolean full) {
        ResponseEntity<Map> r = post(V1 + path, Map.of("items", List.of(item)), full);
        assertEquals(HttpStatus.OK, r.getStatusCode(), String.valueOf(r.getBody()));
        return (Map<?, ?>) ((List<?>) r.getBody().get("items")).get(0);
    }

    private Map<?, ?> issue(String dekName, String keyUse, boolean full) {
        Map<String, Object> item = new HashMap<>(Map.of("key", "k", "name", dekName));
        if (keyUse != null) {
            item.put("key_use", keyUse);
        }
        return item("/dek/issue", item, full);
    }

    private Map<?, ?> unwrap(Object edekId, String keyUse, boolean full) {
        Map<String, Object> item = new HashMap<>(Map.of("key", "k", "edek_id", edekId));
        if (keyUse != null) {
            item.put("key_use", keyUse);
        }
        return item("/dek/unwrap", item, full);
    }

    private static void assertRefused(Map<?, ?> item, String code) {
        assertEquals("error", item.get("status"), String.valueOf(item));
        assertEquals(code, item.get("error_code"), String.valueOf(item));
        assertNull(item.get("wrapped_dek_b64"));
    }

    @Test
    void aTokenKeyIsIssuedOnlyAsATokenKey() {
        String n = registered("tok", "token", DekPolicyInput.NONE);

        assertRefused(issue(n, null, true), "key_use_mismatch");
        assertRefused(issue(n, "surrogate", true), "key_use_mismatch");
        assertTrue(edeks.findByCurrentDekName(n).isEmpty(), "a refused item mints nothing");

        Map<?, ?> first = issue(n, "token", true);
        assertEquals("success", first.get("status"), String.valueOf(first));
        assertEquals("token", first.get("key_use"));
        assertEquals("HKDF-SHA256", first.get("algorithm"));
        assertEquals(Boolean.TRUE, issue(n, "token", true).get("reused"));
        assertRefused(issue(n, null, true), "key_use_mismatch");
        EdekRecord row = edeks.findByCurrentDekName(n).orElseThrow();
        assertEquals(KeyUse.TOKEN, row.getKeyUse());
        assertEquals("HKDF-SHA256", row.getAlgorithm());
    }

    @Test
    void encryptRefusesTokenAndSurrogateKeysBeforeAndAfterTheyExist() {
        for (String use : List.of("token", "surrogate")) {
            String n = registered(use, use, DekPolicyInput.NONE);
            Map<String, String> body = Map.of("plaintext", "v", "dek_name", n);
            assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, post(V1 + "/encrypt", body, false).getStatusCode());
            assertTrue(edeks.findByCurrentDekName(n).isEmpty());
            assertEquals("success", issue(n, use, false).get("status"));
            assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, post(V1 + "/encrypt", body, false).getStatusCode());
        }
    }

    @Test
    void dataNamesWorkAsBeforeAndDecryptNeverChecks() {
        String n = name("data");
        ResponseEntity<Map> enc = post(V1 + "/encrypt", Map.of("plaintext", "v", "dek_name", n), true);
        assertEquals(HttpStatus.CREATED, enc.getStatusCode(), String.valueOf(enc.getBody()));
        assertRefused(issue(n, "token", true), "key_use_mismatch");
        Map<?, ?> issued = issue(n, null, true);
        assertEquals("data", issued.get("key_use"));
        assertEquals("AES-256-GCM", issued.get("algorithm"));

        // Even with the wrong label on the row, stored data stays readable.
        EdekRecord row = edeks.findByCurrentDekName(n).orElseThrow();
        org.springframework.test.util.ReflectionTestUtils.setField(row, "keyUse", "token");
        edeks.save(row);
        assertEquals(HttpStatus.OK, post(V1 + "/decrypt", Map.of("ciphertext", enc.getBody().get("ciphertext")), false).getStatusCode());
    }

    @Test
    void unwrapChecksOnlyAStatedUse() {
        Object id = issue(registered("unwrap", "surrogate", DekPolicyInput.NONE), "surrogate", false).get("edek_id");
        assertEquals("success", unwrap(id, null, true).get("status"));
        assertEquals("success", unwrap(id, "surrogate", true).get("status"));
        assertRefused(unwrap(id, "token", true), "key_use_mismatch");
        assertRefused(unwrap(id, "nonsense", true), "key_use_invalid");
        assertRefused(unwrap(UUID.randomUUID(), "token", true), "edek_not_found");
    }

    @Test
    void fullDetailShowsThePolicyAndDefaultDetailShowsNothingNew() {
        String n = registered("detail", "token", new DekPolicyInput("calendar", "P3M", false, 14, "shred", null));
        Map<?, ?> issued = issue(n, "token", true);
        Map<?, ?> unwrapped = unwrap(issued.get("edek_id"), "token", true);
        for (Map<?, ?> m : List.of(issued, unwrapped)) {
            assertEquals("token", m.get("key_use"));
            assertEquals("calendar", m.get("rotation_policy"));
            assertEquals("shred", m.get("expiry_mode"));
            assertEquals(14, m.get("grace_days"));
            assertTrue(m.get("valid_until") != null && m.get("kek_version") != null, String.valueOf(m));
        }
        assertEquals(n, unwrapped.get("dek_name"));
        assertFalse(issued.containsKey("dek_name"), "the caller sent the name; issue doesn't repeat it");

        for (Map<?, ?> m : List.of(issue(n, "token", false), unwrap(issued.get("edek_id"), "token", false), issue(n, null, false))) {
            for (String field : List.of("key_use", "algorithm", "data_classification", "kek_version", "expiry_mode",
                    "grace_days", "rotation_policy", "valid_until", "error_code", "dek_name")) {
                assertFalse(m.containsKey(field), field + " in " + m);
            }
        }
    }

    @Test
    void v2UsesCamelCase() {
        String n = registered("v2", "token", DekPolicyInput.NONE);
        ResponseEntity<Map> r = post("/api/sensec/hsm/v2/dek/issue",
                Map.of("items", List.of(Map.of("key", "k", "name", n, "keyUse", "token"))), true);
        assertEquals(HttpStatus.OK, r.getStatusCode(), String.valueOf(r.getBody()));
        assertEquals("token", ((Map<?, ?>) ((List<?>) r.getBody().get("items")).get(0)).get("keyUse"));
    }

    @Test
    void rotationAndRetirementKeepTheUse() {
        String n = registered("rotate", "token", DekPolicyInput.NONE);
        UUID old = UUID.fromString((String) issue(n, "token", false).get("edek_id"));
        rotation.rotateNamedDeks(0);
        EdekRecord fresh = edeks.findByCurrentDekName(n).orElseThrow();
        assertNotEquals(old, fresh.getEdekId());
        assertEquals(KeyUse.TOKEN, fresh.getKeyUse());
        assertEquals("HKDF-SHA256", fresh.getAlgorithm());
        assertEquals("token", EdekHistoryRecord.retiring(fresh, "shred", OffsetDateTime.now()).getKeyUse());
    }

    @Test
    void theRegistryFixesANamesUseWithItsFirstDek() {
        String kek = registry.getLegacyDefaultKekName();
        String n = registered("registry", null, DekPolicyInput.NONE);
        assertEquals("token", registry.addOrUpdateEntry(APP, n, null, kek, DekPolicyInput.NONE, "token").getKeyUse());
        assertEquals("token", registry.addOrUpdateEntry(APP, n, null, kek).getKeyUse(), "left out keeps it");
        issue(n, "token", false);
        assertEquals(HttpStatus.CONFLICT, assertThrows(ApiException.class,
                () -> registry.addOrUpdateEntry(APP, n, null, kek, DekPolicyInput.NONE, "data")).getStatus());
        assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, assertThrows(ApiException.class,
                () -> registry.addOrUpdateEntry(APP, name("bad"), null, kek, DekPolicyInput.NONE, "tokens")).getStatus());
        assertEquals(HttpStatus.UNPROCESSABLE_CONTENT, assertThrows(ApiException.class,
                () -> registry.addOrUpdateEntry(APP, null, "pii", kek, DekPolicyInput.NONE, "token")).getStatus());
    }
}
