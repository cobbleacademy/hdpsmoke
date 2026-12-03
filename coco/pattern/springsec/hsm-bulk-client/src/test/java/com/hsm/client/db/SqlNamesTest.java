package com.hsm.client.db;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Names from the settings that go into SQL as text: only plain or quoted identifiers pass. */
class SqlNamesTest {

    @ParameterizedTest
    @ValueSource(strings = {"orders", "_tmp", "ORDER_LINES2", "col$1", "#temp", "\"Order Lines\"", "[Order Lines]"})
    void plainAndQuotedIdentifiersPass(String name) {
        assertThat(SqlNames.identifier(name, "db.key-column")).isEqualTo(name);
    }

    @ParameterizedTest
    @ValueSource(strings = {"orders; DROP TABLE x", "a b", "id--", "id/*x*/", "1abc", "", "\"a\"\"b\"", "[a]]b]",
            "x' OR '1'='1", "a.b"})
    void anythingElseFailsWithTheSettingName(String name) {
        assertThatThrownBy(() -> SqlNames.identifier(name, "db.key-column"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("db.key-column");
    }

    @Test
    void aTableMayBeQualifiedUpToThreeParts() {
        assertThat(SqlNames.qualified("sales.orders", "t")).isEqualTo("sales.orders");
        assertThat(SqlNames.qualified("db.\"Sales\".[Orders]", "t")).isEqualTo("db.\"Sales\".[Orders]");
        assertThatThrownBy(() -> SqlNames.qualified("a.b.c.d", "t")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqlNames.qualified("sales.orders;DELETE FROM x", "t"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqlNames.qualified(null, "t")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aSourceQueryIsOneSelectStatement() {
        assertThat(SqlNames.query("  SELECT id, name FROM t WHERE x > 1 ;", "q")).isEqualTo("SELECT id, name FROM t WHERE x > 1");
        assertThat(SqlNames.query("with c as (select 1 as id) select * from c", "q")).startsWith("with");
        assertThatThrownBy(() -> SqlNames.query("SELECT 1; DROP TABLE t", "db.source.query"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("db.source.query");
        assertThatThrownBy(() -> SqlNames.query("DELETE FROM t", "q")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SqlNames.query(null, "q")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void theCheckpointStoreRefusesABadTableName() {
        assertThatThrownBy(() -> new CheckpointStore("ckpt; DROP TABLE x", DbDialect.POSTGRESQL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("db.checkpoint.table-name");
    }
}
