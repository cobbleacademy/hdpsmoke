package com.hsm.core.service;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Locale;

/**
 * The lifecycle policy of one registered dek_name, read from its tier-1 kek_registry
 * row (V16). A name with no such row, or a row that never set a policy, gets
 * {@link #DEFAULT}: age-based rotation and no retirement, the behaviour before V16.
 *
 * @param rotation            how the current DEK is replaced
 * @param period              calendar only: P1M, P3M, P6M or P1Y
 * @param strict              calendar only: enforce the window on every request
 * @param graceDays           days a rotated DEK still decrypts before retirement
 * @param expiry              null (never retire), SHRED or ESCROW
 * @param escrowRetentionDays escrow only: days the break-glass copy is kept
 * @param legalHold           blocks retirement and destruction
 * @param expiryEffectiveAt   retirement applies only to DEKs created at or after this
 */
public record DekPolicy(
        Rotation rotation,
        String period,
        boolean strict,
        int graceDays,
        Expiry expiry,
        int escrowRetentionDays,
        boolean legalHold,
        OffsetDateTime expiryEffectiveAt
) {

    public static final DekPolicy DEFAULT = new DekPolicy(Rotation.AGE, null, false, 0, null, 0, false, null);

    public enum Rotation {
        AGE, NONE, CALENDAR;

        public static Rotation parse(String value) {
            if (value == null || value.isBlank()) {
                return AGE;
            }
            try {
                return valueOf(value.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("rotation_policy must be age, none or calendar, got '" + value + "'");
            }
        }

        public String wire() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    public enum Expiry {
        SHRED, ESCROW;

        /** null, blank or "none" mean no retirement. */
        public static Expiry parse(String value) {
            if (value == null || value.isBlank() || value.trim().equalsIgnoreCase("none")) {
                return null;
            }
            try {
                return valueOf(value.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("expiry_mode must be none, shred or escrow, got '" + value + "'");
            }
        }

        public String wire() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /** A calendar window: [from, until). */
    public record Window(OffsetDateTime from, OffsetDateTime until) {
    }

    /** Months in a calendar period, or an exception naming the allowed values. */
    public static int months(String period) {
        if (period == null) {
            throw new IllegalArgumentException("rotation_period is required for calendar rotation (P1M, P3M, P6M or P1Y)");
        }
        return switch (period.trim().toUpperCase(Locale.ROOT)) {
            case "P1M" -> 1;
            case "P3M" -> 3;
            case "P6M" -> 6;
            case "P1Y", "P12M" -> 12;
            default -> throw new IllegalArgumentException(
                    "rotation_period must be P1M, P3M, P6M or P1Y, got '" + period + "'");
        };
    }

    /**
     * The UTC calendar window containing {@code at}, aligned to the start of the
     * year: P3M gives 1 Jan, 1 Apr, 1 Jul and 1 Oct.
     */
    public static Window windowAt(String period, OffsetDateTime at) {
        int months = months(period);
        OffsetDateTime utc = at.withOffsetSameInstant(ZoneOffset.UTC);
        int startMonth = ((utc.getMonthValue() - 1) / months) * months + 1;
        OffsetDateTime from = OffsetDateTime.of(utc.getYear(), startMonth, 1, 0, 0, 0, 0, ZoneOffset.UTC);
        return new Window(from, from.plusMonths(months));
    }

    /** The window containing {@code at} under this policy, or null when it isn't calendar-based. */
    public Window windowFor(OffsetDateTime at) {
        return rotation == Rotation.CALENDAR ? windowAt(period, at) : null;
    }
}
