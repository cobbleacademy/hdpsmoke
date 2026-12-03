package com.hsm.client.db;

import com.hsm.client.config.ClientProperties;

import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Checks the table, schema and column names from the job's settings before they are
 * put into SQL. Values always go in as bound parameters; names can't, so each one must
 * be a plain identifier, or a quoted one that can't close its own quotes:
 *
 * <ul>
 *   <li>plain: a letter, underscore or {@code #} (a SQL Server temp table), then letters,
 *       digits, {@code _ $ #};</li>
 *   <li>quoted: {@code "name"} or {@code [name]} with no {@code "} or {@code ]} inside;</li>
 *   <li>qualified: up to three of those joined by dots ({@code db.schema.table}).</li>
 * </ul>
 *
 * A name with a space, quote, semicolon or comment marker fails here, at start-up, with
 * the setting's name, instead of being run as SQL.
 */
public final class SqlNames {

    private static final String PART = "(?:[A-Za-z_#][A-Za-z0-9_$#]*|\"[^\"]+\"|\\[[^\\]]+\\])";
    private static final Pattern IDENTIFIER = Pattern.compile(PART);
    private static final Pattern QUALIFIED = Pattern.compile(PART + "(?:\\." + PART + "){0,2}");

    private SqlNames() {
    }

    /** A single name (a column, a schema, an unqualified table). */
    public static String identifier(String value, String setting) {
        if (value == null || !IDENTIFIER.matcher(value).matches()) {
            throw new IllegalArgumentException(setting + " must be a plain or quoted SQL identifier, got '" + value + "'");
        }
        return value;
    }

    /** A table name, optionally qualified with a schema (and database). */
    public static String qualified(String value, String setting) {
        if (value == null || !QUALIFIED.matcher(value).matches()) {
            throw new IllegalArgumentException(setting + " must be a table name, optionally schema-qualified, got '"
                    + value + "'");
        }
        return value;
    }

    /**
     * A source query (db.source.query): one SELECT (or WITH ... SELECT) statement. It is
     * the operator's own SQL by design, so it can't be reduced to names, but a second
     * statement after a semicolon is refused.
     */
    public static String query(String value, String setting) {
        String q = value == null ? "" : value.strip();
        if (q.endsWith(";")) {
            q = q.substring(0, q.length() - 1).strip();
        }
        String head = q.toUpperCase(Locale.ROOT);
        if (!(head.startsWith("SELECT") || head.startsWith("WITH")) || q.contains(";")) {
            throw new IllegalArgumentException(setting + " must be a single SELECT (or WITH ... SELECT) statement");
        }
        return q;
    }

    /** Every name in a db job's settings; throws on the first bad one. */
    public static void check(ClientProperties.Db db) {
        if (db.keyColumn() != null) {
            identifier(db.keyColumn(), "db.key-column");
        }
        tableRef(db.source(), "db.source");
        tableRef(db.target(), "db.target");
        if (db.columns() != null) {
            for (ClientProperties.Db.ColumnMapping m : db.columns()) {
                if (m.source() != null) {
                    identifier(m.source(), "db.columns[].source");
                }
                if (m.target() != null) {
                    identifier(m.target(), "db.columns[].target");
                }
            }
        }
        if (db.passthroughColumns() != null) {
            for (String c : db.passthroughColumns()) {
                identifier(c, "db.passthrough-columns[]");
            }
        }
        if (db.checkpoint() != null) {
            if (db.checkpoint().schema() != null && !db.checkpoint().schema().isBlank()) {
                identifier(db.checkpoint().schema(), "db.checkpoint.schema");
            }
            if (db.checkpoint().tableName() != null) {
                identifier(db.checkpoint().tableName(), "db.checkpoint.table-name");
            }
        }
    }

    private static void tableRef(ClientProperties.Db.TableRef ref, String setting) {
        if (ref == null) {
            return;
        }
        if (ref.schema() != null && !ref.schema().isBlank()) {
            identifier(ref.schema(), setting + ".schema");
        }
        if (ref.table() != null && !ref.table().isBlank()) {
            identifier(ref.table(), setting + ".table");
        }
        if (ref.query() != null && !ref.query().isBlank()) {
            query(ref.query(), setting + ".query");
        }
    }
}
