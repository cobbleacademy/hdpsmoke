package com.hsm.core.dto;

/**
 * GET /admin/health/details (needs the rotate or manage_kek_registry scope).
 * kekOk / kekExpiresAt / kekDaysLeft cover the latest version of every KEK in use
 * (see KekExpiryMonitor). kekOk is false when any of them is expired, disabled, not
 * yet valid or unreadable -- new encrypts under that KEK fail -- and status is then
 * "degraded". kekExpiresAt / kekDaysLeft describe the one that expires first (null
 * when none has an expiry). The public GET /admin/health returns only status
 * ({@link HealthStatus}).
 */
public record HealthResponse(String status, boolean vaultReachable, boolean dbReachable,
                             boolean kekOk, String kekExpiresAt, Long kekDaysLeft) {
}
