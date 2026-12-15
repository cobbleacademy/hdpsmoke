package com.hsm.core;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Demo mode always migrates its H2 store, even when FLYWAY_MODE=off is set (as a
 * Helm deployment with demoMode=true would inherit from the chart's default).
 */
@SpringBootTest(properties = "FLYWAY_MODE=off")
@ActiveProfiles("demo")
class DemoProfileFlywayModeTest {

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:h2:mem:flywaymode-" + System.nanoTime() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
    }

    @Autowired
    JdbcTemplate jdbc;

    @Test
    void demoModeIgnoresFlywayModeOffAndAppliesEveryMigration() {
        Integer applied = jdbc.queryForObject(
                "SELECT COUNT(*) FROM flyway_schema_history WHERE success = TRUE AND version IS NOT NULL", Integer.class);
        // V1..V15: db/migration plus db/migration-demo
        assertTrue(applied != null && applied >= 15, "expected every migration applied, got " + applied);
    }
}
