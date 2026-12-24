package com.hsm.client.deidjob;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.hsm.client.HsmCryptoClient;
import com.hsm.client.deid.DeidProfile;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** token-key-dek-name: resolved to hsm-core's current DEK, and only for a none or calendar name. */
class DeidTokenKeyNameTest {

    private static final UUID EDEK = UUID.fromString("6f1c0000-0000-4000-8000-0000000000aa");

    private static DeidProfile profile() {
        Map<String, Object> doc = new Yaml().load("""
                id: cal
                version: 1
                hipaa-basis: expert-determination
                expert-report: ER-1
                token-key-dek-name: deid-giftcard-zen-tok
                token-domain: member
                fields: [{name: member_id, method: siv}]
                output: {file: out.csv}
                """);
        return DeidProfile.fromMap(doc);
    }

    private static DeidJob.Hsm hsm(String policy) {
        return new DeidJob.Hsm() {
            @Override
            public byte[] unwrapDek(UUID edekId) {
                throw new UnsupportedOperationException();
            }

            @Override
            public String decryptToString(String token) {
                throw new UnsupportedOperationException();
            }

            @Override
            public byte[] decryptFile(InputStream in) {
                throw new UnsupportedOperationException();
            }

            @Override
            public HsmCryptoClient.NamedDek currentNamedDek(String dekName) {
                return new HsmCryptoClient.NamedDek(dekName, EDEK, "giftcard-svc", policy,
                        "calendar".equals(policy) ? "2027-01-01T00:00:00Z" : null);
            }

            @Override
            public void close() {
            }
        };
    }

    @Test
    void calendarAndNoneNamesResolveToTheCurrentDek() {
        assertEquals(EDEK, DeidJob.resolveTokenKey(profile(), hsm("calendar"), "run-1").tokenKeyEdekId());
        assertEquals(EDEK, DeidJob.resolveTokenKey(profile(), hsm("none"), "run-1").tokenKeyEdekId());
    }

    @Test
    void anAgeRotatedNameOrAnOldHsmCoreIsRefused() {
        IllegalStateException age = assertThrows(IllegalStateException.class,
                () -> DeidJob.resolveTokenKey(profile(), hsm("age"), "run-1"));
        assertTrue(age.getMessage().contains("rotates by age"), age.getMessage());
        IllegalStateException old = assertThrows(IllegalStateException.class,
                () -> DeidJob.resolveTokenKey(profile(), hsm(null), "run-1"));
        assertTrue(old.getMessage().contains("pin token-key-edek-id instead"), old.getMessage());
    }

    /** What checkPinnedKey logs for a key with these details. */
    private static List<ILoggingEvent> pinnedKeyLog(HsmCryptoClient.KeyInfo info) {
        Logger logger = (Logger) LoggerFactory.getLogger(DeidJob.class);
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try {
            DeidJob.checkPinnedKey(new DeidJobTestSupport.FakeHsm() {
                @Override
                public HsmCryptoClient.KeyInfo keyInfo(UUID edekId, String keyUse) {
                    assertEquals("token", keyUse);
                    return info;
                }
            }, EDEK, "token", "run-1");
        } finally {
            logger.detachAppender(logs);
        }
        return logs.list;
    }

    @Test
    void aPinnedKeyThatWillBeRetiredIsAWarningAndOneThatOnlyRotatesIsNot() {
        assertEquals(List.of(), pinnedKeyLog(new HsmCryptoClient.KeyInfo(EDEK, "token", "deid-x-tok", "age", null, null, null)));
        List<ILoggingEvent> logs = pinnedKeyLog(new HsmCryptoClient.KeyInfo(EDEK, "token", "deid-x-tok", "age", null, "shred", 14));
        assertEquals(1, logs.size());
        assertEquals(Level.WARN, logs.get(0).getLevel());
        assertTrue(logs.get(0).getFormattedMessage().startsWith("deid_pinned_key_expires"), logs.get(0).getFormattedMessage());
    }

    @Test
    void initKeyExpectsTheUseItsNameSays() {
        assertEquals("token", DeidInitKeyCommand.keyUse("deid-giftcard-zen-tok"));
        assertEquals("surrogate", DeidInitKeyCommand.keyUse("deid-giftcard-surrogate"));
    }
}
