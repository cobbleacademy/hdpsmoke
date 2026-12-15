package com.hsm.core.config;

import org.flywaydb.core.Flyway;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.flyway.autoconfigure.FlywayMigrationStrategy;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Locale;

/**
 * What Flyway does at startup, from {@code hsm.flyway.mode} ({@code FLYWAY_MODE}):
 *
 * <ul>
 *   <li>{@code migrate} (code default): apply pending migrations. Demo mode always uses
 *       this (application-demo.yml), so the H2 store and the tests get their schema.</li>
 *   <li>{@code validate}: apply nothing; check that the database's Flyway history matches
 *       the migrations in the jar, and fail startup if not. Only for databases whose SQL
 *       is applied with Flyway (CLI or a job), since it reads the history table.</li>
 *   <li>{@code off}: apply and check nothing. For Postgres whose schema the DBAs apply
 *       themselves. The Helm charts default to this.</li>
 * </ul>
 *
 * <p>The migration files stay in the jar in every mode, so one build serves every
 * environment and the tests always have their schema. This replaces emptying
 * {@code db/migration} for Postgres builds.
 */
@Configuration
public class FlywayModeConfig {

    private static final Logger log = LoggerFactory.getLogger(FlywayModeConfig.class);

    public enum Mode { MIGRATE, VALIDATE, OFF }

    @Bean
    public FlywayMigrationStrategy flywayMigrationStrategy(@Value("${hsm.flyway.mode:migrate}") String mode) {
        return strategy(parse(mode));
    }

    static Mode parse(String raw) {
        String value = raw == null ? "" : raw.strip().toUpperCase(Locale.ROOT);
        try {
            return Mode.valueOf(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("hsm.flyway.mode (FLYWAY_MODE) must be migrate, validate or off, not '" + raw + "'");
        }
    }

    static FlywayMigrationStrategy strategy(Mode mode) {
        return flyway -> run(mode, flyway);
    }

    private static void run(Mode mode, Flyway flyway) {
        log.info("flyway_mode mode={}", mode.name().toLowerCase(Locale.ROOT));
        switch (mode) {
            case MIGRATE -> flyway.migrate();
            case VALIDATE -> flyway.validate();
            case OFF -> { }
        }
    }
}
