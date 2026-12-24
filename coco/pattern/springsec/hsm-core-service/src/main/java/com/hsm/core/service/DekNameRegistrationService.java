package com.hsm.core.service;

import com.hsm.core.audit.AuditLogger;
import com.hsm.core.config.HsmProperties;
import com.hsm.core.config.HsmProperties.DekNameRegistration.Mode;
import com.hsm.core.model.KekRegistryEntry;
import com.hsm.core.repository.KekRegistryEntryRepository;
import com.hsm.core.web.ApiException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

/**
 * Only registered dek_names: before an app uses a dek_name for the first time, there
 * must be an exact (app_id, dek_name) kek_registry row for it (tier 1 in
 * KekRegistryService; POST /admin/kek-registry). The same row picks the name's KEK, so
 * registering a name and choosing its KEK is one step. Without the check, any name an
 * app sends gets a new DEK under the app's classification, per-app or legacy default KEK.
 *
 * <p>A dek_name can be registered to one app only: KekRegistryService.addOrUpdateEntry
 * refuses a second app's row (409). So the row also makes the name that app's, and
 * another app's attempt to mint it is refused here because that app has no row of its
 * own. This replaced DekNameReservationService (hsm.dek-name-reservation.enforce).
 *
 * <p>Checked only where a DEK is minted (EncryptionService.resolveDek, DekIssueService).
 * Not checked: a dek_name that already has a DEK (its owner, and apps it granted, keep
 * using it), calls without a dek_name, decrypt, /dek/unwrap and rotation.
 *
 * <p>{@code hsm.dek-name-registration.mode}: off, shadow (default: log and audit,
 * allow) or enforce (403). Read once at start-up.
 */
@Service
public class DekNameRegistrationService {

    private static final Logger log = LoggerFactory.getLogger(DekNameRegistrationService.class);

    private final KekRegistryEntryRepository repository;
    private final AuditLogger auditLogger;
    private final Mode mode;

    public DekNameRegistrationService(KekRegistryEntryRepository repository, AuditLogger auditLogger,
                                      HsmProperties properties) {
        this.repository = repository;
        this.auditLogger = auditLogger;
        this.mode = properties.dekNameRegistration() == null ? Mode.SHADOW : properties.dekNameRegistration().mode();
    }

    /** Call before minting a DEK for a dek_name that has none yet. A blank dekName is always a no-op. */
    public void checkRegistered(String appId, String dekName) {
        if (mode == Mode.OFF || dekName == null || dekName.isBlank()) {
            return;
        }
        if (repository.findByAppIdAndDekNameAndDataClassification(appId, dekName, KekRegistryEntry.UNSET).isPresent()) {
            return;
        }
        // Which app holds the name, if another one does: for the operator, never in the 403 body.
        String heldBy = repository.findFirstByDekNameAndDataClassificationAndAppIdNot(dekName, KekRegistryEntry.UNSET, appId)
                .map(KekRegistryEntry::getAppId).orElse("");
        if (mode == Mode.ENFORCE) {
            auditLogger.log("dek_name_registration_check", "app_id", appId, "dek_name", dekName, "held_by", heldBy,
                    "status", "denied");
            throw new ApiException(HttpStatus.FORBIDDEN, "dek_name_not_registered",
                    "dek_name '" + dekName + "' is not registered for app '" + appId + "' in kek_registry");
        }
        log.warn("dek_name_registration_shadow_mode app_id={} dek_name={} held_by={} (not registered; allowed in shadow mode)",
                appId, dekName, heldBy.isEmpty() ? "-" : heldBy);
        auditLogger.log("dek_name_registration_check", "app_id", appId, "dek_name", dekName, "held_by", heldBy,
                "status", "not_registered_shadow_mode");
    }

    Mode mode() {
        return mode;
    }
}
