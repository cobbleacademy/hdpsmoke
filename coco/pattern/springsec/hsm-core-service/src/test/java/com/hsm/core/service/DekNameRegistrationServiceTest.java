package com.hsm.core.service;

import com.hsm.core.audit.AuditLogger;
import com.hsm.core.config.HsmProperties;
import com.hsm.core.config.HsmProperties.DekNameRegistration;
import com.hsm.core.config.HsmProperties.DekNameRegistration.Mode;
import com.hsm.core.model.KekRegistryEntry;
import com.hsm.core.repository.KekRegistryEntryRepository;
import com.hsm.core.web.ApiException;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** The three modes of hsm.dek-name-registration.mode, without a Spring context. */
class DekNameRegistrationServiceTest {

    private final KekRegistryEntryRepository repository = mock(KekRegistryEntryRepository.class);
    private final AuditLogger audit = mock(AuditLogger.class);

    private DekNameRegistrationService service(Mode mode) {
        HsmProperties properties = mock(HsmProperties.class);
        when(properties.dekNameRegistration()).thenReturn(new DekNameRegistration(mode));
        return new DekNameRegistrationService(repository, audit, properties);
    }

    private void registered(String appId, String dekName) {
        when(repository.findByAppIdAndDekNameAndDataClassification(appId, dekName, KekRegistryEntry.UNSET))
                .thenReturn(Optional.of(new KekRegistryEntry(appId, dekName, KekRegistryEntry.UNSET, "kek-a")));
    }

    private void heldBy(String holder, String dekName, String caller) {
        when(repository.findFirstByDekNameAndDataClassificationAndAppIdNot(dekName, KekRegistryEntry.UNSET, caller))
                .thenReturn(Optional.of(new KekRegistryEntry(holder, dekName, KekRegistryEntry.UNSET, "kek-b")));
    }

    @Test
    void enforceRefusesAnUnregisteredName() {
        ApiException e = assertThrows(ApiException.class,
                () -> service(Mode.ENFORCE).checkRegistered("app-a", "customers.random"));

        assertEquals(HttpStatus.FORBIDDEN, e.getStatus());
        assertEquals("dek_name 'customers.random' is not registered for app 'app-a' in kek_registry", e.getMessage());
        verify(audit).log("dek_name_registration_check", "app_id", "app-a", "dek_name", "customers.random",
                "held_by", "", "status", "denied");
    }

    @Test
    void enforceAllowsARegisteredName() {
        registered("app-a", "customers.email");

        assertDoesNotThrow(() -> service(Mode.ENFORCE).checkRegistered("app-a", "customers.email"));
        verifyNoInteractions(audit);
    }

    @Test
    void aNameRegisteredForAnotherAppDoesNotCountAndTheAuditNamesTheHolder() {
        registered("app-b", "customers.email");
        heldBy("app-b", "customers.email", "app-a");

        ApiException e = assertThrows(ApiException.class,
                () -> service(Mode.ENFORCE).checkRegistered("app-a", "customers.email"));

        assertEquals("dek_name 'customers.email' is not registered for app 'app-a' in kek_registry", e.getMessage());
        verify(audit).log("dek_name_registration_check", "app_id", "app-a", "dek_name", "customers.email",
                "held_by", "app-b", "status", "denied");
    }

    @Test
    void shadowNamesTheAppThatHoldsTheName() {
        heldBy("app-b", "customers.email", "app-a");

        assertDoesNotThrow(() -> service(Mode.SHADOW).checkRegistered("app-a", "customers.email"));

        verify(audit).log("dek_name_registration_check", "app_id", "app-a", "dek_name", "customers.email",
                "held_by", "app-b", "status", "not_registered_shadow_mode");
    }

    @Test
    void shadowAllowsAnUnregisteredNameAndAuditsIt() {
        assertDoesNotThrow(() -> service(Mode.SHADOW).checkRegistered("app-a", "customers.random"));

        verify(audit).log("dek_name_registration_check", "app_id", "app-a", "dek_name", "customers.random",
                "held_by", "", "status", "not_registered_shadow_mode");
    }

    @Test
    void offChecksNothing() {
        assertDoesNotThrow(() -> service(Mode.OFF).checkRegistered("app-a", "customers.random"));

        verifyNoInteractions(repository, audit);
    }

    @Test
    void noNameIsNeverChecked() {
        DekNameRegistrationService enforce = service(Mode.ENFORCE);

        assertDoesNotThrow(() -> enforce.checkRegistered("app-a", null));
        assertDoesNotThrow(() -> enforce.checkRegistered("app-a", "  "));
        verify(repository, never()).findByAppIdAndDekNameAndDataClassification(any(), any(), eq(KekRegistryEntry.UNSET));
    }

    @Test
    void shadowIsTheDefault() {
        assertEquals(Mode.SHADOW, new DekNameRegistration(null).mode());
    }
}
