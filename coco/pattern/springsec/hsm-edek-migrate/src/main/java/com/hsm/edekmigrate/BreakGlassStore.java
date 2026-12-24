package com.hsm.edekmigrate;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * hsm-core's tables as break-glass needs them: {@code edek_records_history} (read, with
 * a row lock), {@code edek_records} (one reactivated row in, or its time cut short) and
 * {@code break_glass_events}. The caller owns the transaction (auto-commit off).
 */
public final class BreakGlassStore {

    private final Connection db;
    private final String history;
    private final String hot;
    private final String events;

    public BreakGlassStore(Connection db, String cryptoSchema) {
        this.db = db;
        this.history = cryptoSchema + ".edek_records_history";
        this.hot = cryptoSchema + ".edek_records";
        this.events = cryptoSchema + ".break_glass_events";
    }

    /** A retired DEK, as {@code edek_records_history} keeps it. */
    public record HistoryRow(UUID edekId, String appId, String dekName, String kekName, String kekVersion,
                             String algorithm, String encoding, String dataClassification, OffsetDateTime createdAt,
                             OffsetDateTime rotatedAt, OffsetDateTime validFrom, OffsetDateTime validUntil,
                             OffsetDateTime retiredAt, String expiryMode, String status, String escrowKekName,
                             String escrowKekVersion, String escrowBlob, OffsetDateTime escrowUntil,
                             OffsetDateTime destroyedAt, String keyUse) {
    }

    public record Event(UUID eventId, String operator, String reason, String ticket, OffsetDateTime reactivatedAt,
                        OffsetDateTime reactivatedUntil) {
    }

    /** The history row, locked against a concurrent sweep or second operator. */
    public Optional<HistoryRow> historyForUpdate(UUID edekId) throws SQLException {
        return history(edekId, " FOR UPDATE");
    }

    public Optional<HistoryRow> history(UUID edekId) throws SQLException {
        return history(edekId, "");
    }

    private Optional<HistoryRow> history(UUID edekId, String lock) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("SELECT edek_id, app_id, dek_name, kek_name, kek_version, "
                + "algorithm, encoding, data_classification, created_at, rotated_at, valid_from, valid_until, "
                + "retired_at, expiry_mode, status, escrow_kek_name, escrow_kek_version, escrow_blob, escrow_until, "
                + "destroyed_at, key_use FROM " + history + " WHERE edek_id = ?" + lock)) {
            ps.setObject(1, edekId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(new HistoryRow(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3),
                        rs.getString(4), rs.getString(5), rs.getString(6), rs.getString(7), rs.getString(8),
                        ts(rs, 9), ts(rs, 10), ts(rs, 11), ts(rs, 12), ts(rs, 13), rs.getString(14), rs.getString(15),
                        rs.getString(16), rs.getString(17), rs.getString(18), ts(rs, 19), ts(rs, 20), rs.getString(21)));
            }
        }
    }

    /** reactivated_until of the hot row, if edek_records has this edek_id; empty Optional inside when it isn't reactivated. */
    public Optional<Optional<OffsetDateTime>> hotRow(UUID edekId) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("SELECT reactivated_until FROM " + hot + " WHERE edek_id = ?")) {
            ps.setObject(1, edekId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(Optional.ofNullable(ts(rs, 1))) : Optional.empty();
            }
        }
    }

    /** The hot copy: a rotated row (never current, so no current_dek_name) that the service deletes at {@code until}. */
    public void insertReactivated(HistoryRow h, String edekBlob, String kekName, String kekVersion,
                                  OffsetDateTime until) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("INSERT INTO " + hot + " (edek_id, app_id, edek_blob, "
                + "kek_version, kek_name, algorithm, encoding, data_classification, rotation_status, created_at, "
                + "rotated_at, fingerprint, dek_name, current_dek_name, valid_from, valid_until, reactivated_until, key_use) "
                + "VALUES (?,?,?,?,?,?,?,?,'rotated',?,?,NULL,?,NULL,?,?,?,?)")) {
            int i = 1;
            ps.setObject(i++, h.edekId());
            ps.setString(i++, h.appId());
            ps.setString(i++, edekBlob);
            ps.setString(i++, kekVersion);
            ps.setString(i++, kekName);
            ps.setString(i++, h.algorithm());
            ps.setString(i++, h.encoding());
            ps.setString(i++, h.dataClassification());
            ps.setObject(i++, h.createdAt());
            ps.setObject(i++, h.rotatedAt());
            ps.setString(i++, h.dekName());
            ps.setObject(i++, h.validFrom());
            ps.setObject(i++, h.validUntil());
            ps.setObject(i++, until);
            ps.setString(i, h.keyUse());
            ps.executeUpdate();
        }
    }

    public void insertEvent(UUID eventId, UUID edekId, String operator, String reason, String ticket,
                            OffsetDateTime at, OffsetDateTime until) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("INSERT INTO " + events + " (event_id, edek_id, operator, "
                + "reason, ticket, reactivated_at, reactivated_until) VALUES (?,?,?,?,?,?,?)")) {
            ps.setObject(1, eventId);
            ps.setObject(2, edekId);
            ps.setString(3, operator);
            ps.setString(4, reason);
            ps.setString(5, ticket);
            ps.setObject(6, at);
            ps.setObject(7, until);
            ps.executeUpdate();
        }
    }

    /**
     * Ends a reactivation now: the service refuses the DEK from this moment and its next
     * retirement sweep deletes the hot copy. Open events get the same end time. Returns
     * whether a reactivated row was found.
     */
    public boolean endNow(UUID edekId, OffsetDateTime now) throws SQLException {
        int n;
        try (PreparedStatement ps = db.prepareStatement("UPDATE " + hot + " SET reactivated_until = ? "
                + "WHERE edek_id = ? AND reactivated_until IS NOT NULL AND reactivated_until > ?")) {
            ps.setObject(1, now);
            ps.setObject(2, edekId);
            ps.setObject(3, now);
            n = ps.executeUpdate();
        }
        try (PreparedStatement ps = db.prepareStatement("UPDATE " + events + " SET reactivated_until = ? "
                + "WHERE edek_id = ? AND reactivated_until > ?")) {
            ps.setObject(1, now);
            ps.setObject(2, edekId);
            ps.setObject(3, now);
            ps.executeUpdate();
        }
        return n > 0;
    }

    public List<Event> events(UUID edekId) throws SQLException {
        try (PreparedStatement ps = db.prepareStatement("SELECT event_id, operator, reason, ticket, reactivated_at, "
                + "reactivated_until FROM " + events + " WHERE edek_id = ? ORDER BY reactivated_at")) {
            ps.setObject(1, edekId);
            try (ResultSet rs = ps.executeQuery()) {
                List<Event> out = new ArrayList<>();
                while (rs.next()) {
                    out.add(new Event(rs.getObject(1, UUID.class), rs.getString(2), rs.getString(3), rs.getString(4),
                            ts(rs, 5), ts(rs, 6)));
                }
                return out;
            }
        }
    }

    private static OffsetDateTime ts(ResultSet rs, int col) throws SQLException {
        return rs.getObject(col, OffsetDateTime.class);
    }
}
