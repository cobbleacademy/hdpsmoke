package com.hsm.core.dto;

/**
 * The public health check (GET /admin/health): "ok" or "degraded", nothing else, so an
 * unauthenticated caller learns no more than the Kubernetes probes need. Which part is
 * degraded (vault, database, a KEK's expiry) is in {@link HealthResponse}, from the
 * signed-in GET /admin/health/details.
 */
public record HealthStatus(String status) {
}
