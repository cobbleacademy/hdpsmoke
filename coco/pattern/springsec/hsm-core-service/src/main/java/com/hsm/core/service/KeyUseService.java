package com.hsm.core.service;

import com.hsm.core.audit.AuditLogger;
import com.hsm.core.config.HsmProperties;
import com.hsm.core.config.HsmProperties.KeyUseCheck.Mode;
import com.hsm.core.model.KekRegistryEntry;
import com.hsm.core.model.KeyUse;
import com.hsm.core.repository.KekRegistryEntryRepository;
import com.hsm.core.web.ApiException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

/**
 * Keeps each DEK to one use (V17). A name's use comes from its kek_registry row (data
 * when it has none) and is copied to every DEK minted for it.
 *
 * <ul>
 *   <li>/encrypt and /encrypt/batch use a DEK as data.</li>
 *   <li>/dek/issue uses it as the item's key_use, data when the item leaves it out. So a
 *   client that encrypts locally never gets a token key by mistake, and a
 *   de-identification job never gets a data key.</li>
 *   <li>/dek/unwrap checks only an item that states a key_use: an older client, and one
 *   reading back data, needs no change.</li>
 *   <li>/decrypt never checks: stored data stays readable whatever the label says.</li>
 * </ul>
 *
 * <p>{@code hsm.key-use.mode}: off, warn (log and audit, allow) or enforce (default:
 * refuse with 422). This catches mistakes; an app that holds a raw DEK can still misuse it.
 */
@Service
public class KeyUseService {

    public static final String MISMATCH = "key_use_mismatch";

    private static final Logger log = LoggerFactory.getLogger(KeyUseService.class);

    private final KekRegistryEntryRepository registry;
    private final AuditLogger auditLogger;
    private final Mode mode;

    public KeyUseService(KekRegistryEntryRepository registry, AuditLogger auditLogger, HsmProperties properties) {
        this.registry = registry;
        this.auditLogger = auditLogger;
        this.mode = properties.keyUse() == null ? Mode.ENFORCE : properties.keyUse().mode();
    }

    /** The use {@code dekName} is registered with by {@code appId}; DATA when unnamed or unregistered. */
    public KeyUse registered(String appId, String dekName) {
        if (dekName == null || dekName.isBlank()) {
            return KeyUse.DATA;
        }
        return registry.findByAppIdAndDekNameAndDataClassification(appId, dekName, KekRegistryEntry.UNSET)
                .map(e -> KeyUse.parse(e.getKeyUse()))
                .orElse(KeyUse.DATA);
    }

    /** A key_use from a request; blank is DATA, an unknown value is a 422. */
    public static KeyUse parseRequested(String value) {
        try {
            return KeyUse.parse(value);
        } catch (IllegalArgumentException e) {
            throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, "key_use_invalid", e.getMessage());
        }
    }

    /**
     * Refuses (enforce) or reports (warn) a DEK about to be used for something else.
     * Call after the ownership and grant checks, so a caller without access learns nothing.
     *
     * @param key how the message names the DEK, e.g. {@code dek_name 'customers.ssn'}
     */
    public void check(KeyUse actual, KeyUse wanted, String appId, String key, String operation) {
        if (mode == Mode.OFF || actual == wanted) {
            return;
        }
        boolean enforce = mode == Mode.ENFORCE;
        auditLogger.log("key_use_check", "app_id", appId, "key", key, "operation", operation,
                "key_use", actual.wire(), "wanted_key_use", wanted.wire(),
                "status", enforce ? "denied" : "mismatch_warn_mode");
        if (!enforce) {
            log.warn("key_use_mismatch app_id={} key={} operation={} key_use={} wanted={} (allowed in warn mode)",
                    appId, key, operation, actual.wire(), wanted.wire());
            return;
        }
        throw new ApiException(HttpStatus.UNPROCESSABLE_CONTENT, MISMATCH, key + " has key_use '" + actual.wire()
                + "', so it can't be used as a '" + wanted.wire() + "' key"
                + (actual == KeyUse.DATA ? "; register a new dek_name with key_use '" + wanted.wire() + "' first" : ""));
    }
}
