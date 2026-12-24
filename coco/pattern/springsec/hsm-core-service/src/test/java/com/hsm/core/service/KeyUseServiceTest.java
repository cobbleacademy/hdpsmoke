package com.hsm.core.service;

import com.hsm.core.audit.AuditLogger;
import com.hsm.core.config.HsmProperties;
import com.hsm.core.config.HsmProperties.KeyUseCheck;
import com.hsm.core.config.HsmProperties.KeyUseCheck.Mode;
import com.hsm.core.model.KeyUse;
import com.hsm.core.repository.KekRegistryEntryRepository;
import com.hsm.core.web.ApiException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** The three modes of hsm.key-use.mode, without a Spring context. */
class KeyUseServiceTest {

    private final AuditLogger audit = mock(AuditLogger.class);

    private KeyUseService service(Mode mode) {
        HsmProperties properties = mock(HsmProperties.class);
        when(properties.keyUse()).thenReturn(new KeyUseCheck(mode));
        return new KeyUseService(mock(KekRegistryEntryRepository.class), audit, properties);
    }

    @Test
    void offChecksNothing() {
        service(Mode.OFF).check(KeyUse.TOKEN, KeyUse.DATA, "app", "k", "encrypt");
        verifyNoInteractions(audit);
    }

    @Test
    void warnAuditsAndAllows() {
        service(Mode.WARN).check(KeyUse.TOKEN, KeyUse.DATA, "app", "k", "encrypt");
        verify(audit).log(any(), any(Object[].class));
    }

    @Test
    void enforceIsTheDefaultAndRefuses() {
        ApiException e = assertThrows(ApiException.class,
                () -> service(null).check(KeyUse.TOKEN, KeyUse.DATA, "app", "dek_name 'x'", "encrypt"));
        assertEquals("key_use_mismatch", e.getCode());
        verify(audit).log(any(), any(Object[].class));
    }

    @Test
    void aMatchIsNeverReported() {
        service(Mode.ENFORCE).check(KeyUse.TOKEN, KeyUse.TOKEN, "app", "k", "dek_issue");
        verifyNoInteractions(audit);
    }
}
