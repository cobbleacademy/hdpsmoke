package com.hsm.core.service;

import com.hsm.core.dto.DekIssueItem;
import com.hsm.core.dto.DekIssueRequest;
import com.hsm.core.dto.DekIssueResponse;
import com.hsm.core.model.AppRegistration;
import com.hsm.core.model.KekRegistryEntry;
import com.hsm.core.repository.AppRegistrationRepository;
import com.hsm.core.repository.EdekRecordRepository;
import com.hsm.core.repository.KekRegistryEntryRepository;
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
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * hsm.dek-name-registration.mode=enforce end to end: a dek_name must have an exact
 * kek_registry row for the calling app before its first use, on /encrypt and /dek/issue.
 * A name registered to another app is refused too. Names that already have a DEK, and
 * calls without a name, are not checked.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureTestRestTemplate
@ActiveProfiles("demo")
class DekNameRegistrationEnforcedTest {

    private static final String APP = "payments-svc";
    private static final String KEK = "hsm-master-kek";

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:h2:mem:deknamereg-enforced-" + System.nanoTime() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
        registry.add("hsm.dek-name-registration.mode", () -> "enforce");
    }

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private KekRegistryEntryRepository kekRegistry;

    @Autowired
    private EdekRecordRepository edekRecords;

    @Autowired
    private AppRegistrationRepository appRegistrations;

    @Autowired
    private DekIssueService dekIssueService;

    private ResponseEntity<Map> encrypt(String dekName) {
        HttpHeaders h = new HttpHeaders();
        h.setContentType(MediaType.APPLICATION_JSON);
        h.set("Authorization", "Bearer demo-token-payments-svc");
        h.set("X-App-ID", APP);
        Map<String, Object> body = new HashMap<>();
        body.put("plaintext", "4111");
        if (dekName != null) {
            body.put("dek_name", dekName);
        }
        return rest.postForEntity("/api/sensec/hsm/v1/encrypt", new HttpEntity<>(body, h), Map.class);
    }

    @Test
    void anUnregisteredNameIsRefusedAndNothingIsMinted() {
        String name = "customers.dnreg-random";

        ResponseEntity<Map> response = encrypt(name);

        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
        assertEquals("dek_name '" + name + "' is not registered for app '" + APP + "' in kek_registry",
                response.getBody().get("detail"));
        assertTrue(edekRecords.findByCurrentDekName(name).isEmpty());
    }

    @Test
    void aRegisteredNameIsMintedUnderItsKekAndStaysUsableAfterTheRowIsRemoved() {
        String name = "customers.dnreg-registered";
        KekRegistryEntry row = kekRegistry.save(new KekRegistryEntry(APP, name, KekRegistryEntry.UNSET, KEK));

        assertEquals(HttpStatus.CREATED, encrypt(name).getStatusCode());
        assertEquals(KEK, edekRecords.findByCurrentDekName(name).orElseThrow().getKekName());

        kekRegistry.delete(row);   // the name has a DEK now; reuse isn't checked
        assertEquals(HttpStatus.CREATED, encrypt(name).getStatusCode());
    }

    @Test
    void aNameRegisteredToAnotherAppIsRefused() {
        String name = "customers.dnreg-held-by-other";
        kekRegistry.save(new KekRegistryEntry("reporting-app", name, KekRegistryEntry.UNSET, KEK));

        ResponseEntity<Map> response = encrypt(name);

        assertEquals(HttpStatus.FORBIDDEN, response.getStatusCode());
        assertTrue(edekRecords.findByCurrentDekName(name).isEmpty());
    }

    @Test
    void anEncryptWithoutANameIsNotChecked() {
        assertEquals(HttpStatus.CREATED, encrypt(null).getStatusCode());
    }

    @Test
    void dekIssueRefusesAnUnregisteredNamePerItem() throws Exception {
        String appId = "dnreg-bulk-app";
        KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
        gen.initialize(2048);
        AppRegistration reg = new AppRegistration(appId, "dek_issue,dek_unwrap", "test app", true);
        reg.setPublicKeyPem("-----BEGIN PUBLIC KEY-----\n"
                + Base64.getEncoder().encodeToString(gen.generateKeyPair().getPublic().getEncoded())
                + "\n-----END PUBLIC KEY-----\n");
        appRegistrations.save(reg);
        kekRegistry.save(new KekRegistryEntry(appId, "orders.dnreg-ok", KekRegistryEntry.UNSET, KEK));

        DekIssueResponse response = dekIssueService.issue(new DekIssueRequest(List.of(
                new DekIssueItem("random", null, "orders.dnreg-random"),
                new DekIssueItem("registered", null, "orders.dnreg-ok"),
                new DekIssueItem("unnamed", null, null))), appId, "test-sub", "127.0.0.1");

        assertEquals("error", response.items().get(0).status());
        assertTrue(response.items().get(0).detail().contains("is not registered"));
        assertEquals("success", response.items().get(1).status());
        assertEquals("success", response.items().get(2).status());
    }
}
