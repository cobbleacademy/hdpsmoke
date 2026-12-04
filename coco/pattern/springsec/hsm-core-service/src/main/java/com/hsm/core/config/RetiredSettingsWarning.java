package com.hsm.core.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/**
 * Logs a warning at start-up for a setting that is no longer read, so a deployment
 * that still sets it learns it has no effect instead of assuming it does.
 *
 * <ul>
 *   <li>{@code hsm.dek-name-reservation.enforce} ({@code DEK_NAME_RESERVATION_ENFORCE}):
 *       replaced by {@code hsm.dek-name-registration.mode} plus one app per registered
 *       dek_name. See DekNameRegistrationService.</li>
 * </ul>
 */
@Component
public class RetiredSettingsWarning {

    private static final Logger log = LoggerFactory.getLogger(RetiredSettingsWarning.class);

    public RetiredSettingsWarning(Environment env) {
        if (env.containsProperty("hsm.dek-name-reservation.enforce")
                || env.containsProperty("DEK_NAME_RESERVATION_ENFORCE")) {
            log.warn("retired_setting DEK_NAME_RESERVATION_ENFORCE (hsm.dek-name-reservation.enforce) is set but no "
                    + "longer read; use DEK_NAME_REGISTRATION_MODE (off|shadow|enforce). See ADMIN_OPERATIONS.md");
        }
    }
}
