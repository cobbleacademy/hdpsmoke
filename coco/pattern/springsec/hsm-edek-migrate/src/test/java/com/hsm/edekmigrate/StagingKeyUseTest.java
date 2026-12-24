package com.hsm.edekmigrate;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Staging carries key_use (V17), also into a staging table made before V17. On H2, so it
 * runs without Docker; promote needs Postgres (EdekMigrateContainerTest).
 */
class StagingKeyUseTest {

    private static EdekRow row(UUID id, String keyUse) {
        OffsetDateTime t = OffsetDateTime.of(2026, 1, 2, 3, 4, 5, 0, ZoneOffset.UTC);
        return new EdekRow(id, "app", "blob", "v1", "kek-a", null, null, null, "HKDF-SHA256", "utf8", null, "current",
                t, null, null, "n-" + id, "n-" + id, t, t.plusMonths(3), null, keyUse);
    }

    private static String keyUse(Connection db, UUID id) throws SQLException {
        try (Statement st = db.createStatement();
             ResultSet rs = st.executeQuery("SELECT key_use FROM stg.edek_records WHERE edek_id = '" + id + "'")) {
            rs.next();
            return rs.getString(1);
        }
    }

    @Test
    void stageStoresKeyUseAndSeesItChange() throws SQLException {
        try (Connection db = DriverManager.getConnection("jdbc:h2:mem:stage-" + UUID.randomUUID() + ";MODE=PostgreSQL")) {
            StagingStore store = new StagingStore(db, "stg", "crypto", "access");
            store.init();
            try (Statement st = db.createStatement()) {
                st.execute("ALTER TABLE stg.edek_records DROP COLUMN key_use");   // as made before V17
            }
            store.init();
            UUID token = UUID.randomUUID();
            UUID data = UUID.randomUUID();

            assertEquals(new StagingStore.StageCounts(2, 0, 0),
                    store.stage(List.of(row(token, "token"), row(data, "data")), "b1", "legacy", k -> "kek-b"));
            assertEquals("token", keyUse(db, token));
            assertEquals("data", keyUse(db, data));

            assertEquals(new StagingStore.StageCounts(0, 1, 1),
                    store.stage(List.of(row(token, "surrogate"), row(data, "data")), "b2", "legacy", k -> "kek-b"));
            assertEquals("surrogate", keyUse(db, token));
        }
    }
}
