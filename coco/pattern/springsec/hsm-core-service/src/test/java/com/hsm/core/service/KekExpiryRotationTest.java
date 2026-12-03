package com.hsm.core.service;

import com.hsm.core.crypto.KekClient;
import com.hsm.core.crypto.KekStatus;
import com.hsm.core.dto.HealthResponse;
import com.hsm.core.dto.RotateKekResponse;
import com.hsm.core.model.EdekRecord;
import com.hsm.core.repository.EdekRecordRepository;
import com.hsm.core.web.AdminController;
import com.hsm.core.web.ApiException;
import com.hsm.crypto.DekManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;

/**
 * A KEK whose latest version can't wrap (expired, disabled, not yet valid) is caught
 * before any row is touched: rotation of that KEK alone and rekey into it answer 409,
 * a full sweep skips it and still rotates the others, and /admin/health/details reports it.
 *
 * <p>Demo profile: the KEK client is a spy over MockKekClient, with getKekStatus
 * stubbed to the attributes Key Vault would report.
 */
@SpringBootTest
@ActiveProfiles("demo")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class KekExpiryRotationTest {

    @DynamicPropertySource
    static void overrideDatasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:h2:mem:kekexpiry-" + System.nanoTime() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
    }

    @Autowired
    private RotationService rotationService;

    @Autowired
    private EdekRecordRepository edekRecordRepository;

    @Autowired
    private AdminController adminController;

    @MockitoSpyBean
    private KekClient kekClient;

    private UUID seed(String kekName) {
        byte[] dek = DekManager.generateDek();
        KekClient.WrapResult wrapResult = kekClient.wrapDek(dek, kekName);
        UUID edekId = UUID.randomUUID();
        edekRecordRepository.save(new EdekRecord(
                edekId, "kek-expiry-app", Base64.getEncoder().encodeToString(wrapResult.edekBytes()),
                wrapResult.kekVersion(), kekName, DekManager.ALGORITHM, "utf8", null, null, null));
        return edekId;
    }

    private EdekRecord load(UUID edekId) {
        return edekRecordRepository.findById(edekId).orElseThrow();
    }

    private static OffsetDateTime fromNow(Duration d) {
        return Instant.now().plus(d).atOffset(ZoneOffset.UTC);
    }

    /** Key Vault reports a newer latest version for kekName, with the given attributes. */
    private void latestVersionIs(String kekName, boolean enabled, OffsetDateTime notBefore, OffsetDateTime expiresOn) {
        doReturn(new KekStatus(kekName, "kv-v2", enabled, notBefore, expiresOn)).when(kekClient).getKekStatus(kekName);
    }

    @Test
    void rotatingAnExpiredKekAloneIs409AndTouchesNoRow() {
        String kek = "expired-rotate-kek";
        UUID id = seed(kek);
        String blobBefore = load(id).getEdekBlob();
        latestVersionIs(kek, true, null, fromNow(Duration.ofDays(-1)));

        ApiException e = assertThrows(ApiException.class, () -> rotationService.rotateKek("test", kek));

        assertEquals(HttpStatus.CONFLICT, e.getStatus());
        assertTrue(e.getMessage().contains("expired"), e.getMessage());
        assertEquals(blobBefore, load(id).getEdekBlob());
    }

    @Test
    void aFullSweepSkipsTheUnusableKekAndRotatesTheOthers() {
        String expired = "sweep-expired-kek";
        String disabled = "sweep-disabled-kek";
        String fine = "sweep-fine-kek";
        UUID expiredRow = seed(expired);
        seed(disabled);
        UUID fineRow = seed(fine);
        String expiredVersionBefore = load(expiredRow).getKekVersion();
        latestVersionIs(expired, true, null, fromNow(Duration.ofDays(-1)));
        latestVersionIs(disabled, false, null, null);

        RotateKekResponse response = rotationService.rotateKek("test");

        Map<String, RotateKekResponse.KekRotationResult> byKek = response.results().stream()
                .collect(Collectors.toMap(RotateKekResponse.KekRotationResult::kekName, Function.identity()));
        assertEquals("skipped", byKek.get(expired).status());
        assertEquals("expired", byKek.get(expired).skipReason());
        assertEquals("skipped", byKek.get(disabled).status());
        assertEquals("disabled", byKek.get(disabled).skipReason());
        assertEquals("rotated", byKek.get(fine).status());
        assertEquals(expiredVersionBefore, load(expiredRow).getKekVersion(), "skipped KEK's rows untouched");
        assertNotNull(load(fineRow).getKekVersion());
    }

    @Test
    void rekeyIntoANotYetValidKekIs409AndTouchesNoRow() {
        String from = "rekey-from-kek";
        String to = "rekey-not-yet-valid-kek";
        UUID id = seed(from);
        latestVersionIs(to, true, fromNow(Duration.ofHours(2)), fromNow(Duration.ofDays(365)));

        ApiException e = assertThrows(ApiException.class, () -> rotationService.rekey(from, to, "test"));

        assertEquals(HttpStatus.CONFLICT, e.getStatus());
        assertTrue(e.getMessage().contains("not_yet_valid"), e.getMessage());
        assertEquals(from, load(id).getKekName());
    }

    @Test
    void anExpiringKekStillRotates() {
        String kek = "expiring-kek";
        seed(kek);
        // Wraps still work inside the warning window: the mock wraps under its own
        // current version, so report that one with an expiry ten days out.
        String current = kekClient.getCurrentKekVersion(kek);
        doReturn(new KekStatus(kek, current, true, null, fromNow(Duration.ofDays(10)))).when(kekClient).getKekStatus(kek);

        RotateKekResponse response = rotationService.rotateKek("test", kek);

        assertEquals("rotated", response.results().get(0).status());
    }

    @Test
    void healthIsDegradedWhileAKekInUseIsExpired() {
        String kek = "health-expired-kek";
        seed(kek);
        latestVersionIs(kek, true, null, fromNow(Duration.ofDays(-3).plusHours(1)));

        HealthResponse health = adminController.healthDetails();

        assertEquals("degraded", health.status());
        assertFalse(health.kekOk());
        assertTrue(health.vaultReachable());
        assertEquals(-3L, health.kekDaysLeft());
        assertNotNull(health.kekExpiresAt());
    }

    @Test
    void healthIsOkWithAnExpiryAheadAndReportsIt() {
        String kek = "health-ok-kek";
        seed(kek);
        latestVersionIs(kek, true, null, fromNow(Duration.ofDays(90).plusHours(1)));

        HealthResponse health = adminController.healthDetails();

        assertEquals("ok", health.status());
        assertTrue(health.kekOk());
        assertEquals(90L, health.kekDaysLeft());
    }
}
