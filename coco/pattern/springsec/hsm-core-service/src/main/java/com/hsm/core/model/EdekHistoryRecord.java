package com.hsm.core.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * A retired DEK, moved out of edek_records by DekRetirementService once its grace
 * period ended (V16). Holds no key material the service can use: a shred row has
 * none at all, an escrow row has the DEK wrapped only under the break-glass KEK's
 * public key. Decrypt and /dek/unwrap answer 410 for an edek_id found here.
 */
@Entity
@Table(name = "edek_records_history")
public class EdekHistoryRecord {

    public static final String STATUS_RETIRED = "retired";
    public static final String STATUS_DESTROYED = "destroyed";

    @Id
    @Column(name = "edek_id")
    private UUID edekId;

    @Column(name = "app_id", nullable = false, length = 128)
    private String appId;

    @Column(name = "dek_name", length = 256)
    private String dekName;

    @Column(name = "kek_name", length = 127)
    private String kekName;

    @Column(name = "kek_version", length = 64)
    private String kekVersion;

    @Column(name = "algorithm", nullable = false, length = 32)
    private String algorithm;

    @Column(name = "encoding", nullable = false, length = 16)
    private String encoding;

    @Column(name = "data_classification", length = 32)
    private String dataClassification;

    @Column(name = "created_at")
    private OffsetDateTime createdAt;

    @Column(name = "rotated_at")
    private OffsetDateTime rotatedAt;

    @Column(name = "valid_from")
    private OffsetDateTime validFrom;

    @Column(name = "valid_until")
    private OffsetDateTime validUntil;

    @Column(name = "retired_at", nullable = false)
    private OffsetDateTime retiredAt;

    @Column(name = "expiry_mode", nullable = false, length = 8)
    private String expiryMode;

    @Column(name = "status", nullable = false, length = 16)
    private String status;

    @Column(name = "escrow_kek_name", length = 127)
    private String escrowKekName;

    @Column(name = "escrow_kek_version", length = 64)
    private String escrowKekVersion;

    @Column(name = "escrow_blob", columnDefinition = "TEXT")
    private String escrowBlob;

    @Column(name = "escrow_until")
    private OffsetDateTime escrowUntil;

    @Column(name = "destroyed_at")
    private OffsetDateTime destroyedAt;

    // V17: data, token or surrogate. See KeyUse.
    @Column(name = "key_use", nullable = false, length = 16)
    private String keyUse = "data";

    protected EdekHistoryRecord() {
        // JPA
    }

    /** History row for a hot row being retired; the caller then sets shred or escrow. */
    public static EdekHistoryRecord retiring(EdekRecord hot, String expiryMode, OffsetDateTime now) {
        EdekHistoryRecord h = new EdekHistoryRecord();
        h.edekId = hot.getEdekId();
        h.appId = hot.getAppId();
        h.dekName = hot.getDekName();
        h.kekName = hot.getKekName();
        h.kekVersion = hot.getKekVersion();
        h.algorithm = hot.getAlgorithm();
        h.encoding = hot.getEncoding();
        h.dataClassification = hot.getDataClassification();
        h.createdAt = hot.getCreatedAt();
        h.rotatedAt = hot.getRotatedAt();
        h.validFrom = hot.getValidFrom();
        h.validUntil = hot.getValidUntil();
        h.keyUse = hot.getKeyUse().wire();
        h.retiredAt = now;
        h.expiryMode = expiryMode;
        return h;
    }

    public void shred(OffsetDateTime now) {
        this.status = STATUS_DESTROYED;
        this.destroyedAt = now;
        this.escrowBlob = null;
    }

    public void escrow(String escrowKekName, String escrowKekVersion, String escrowBlob, OffsetDateTime escrowUntil) {
        this.status = STATUS_RETIRED;
        this.escrowKekName = escrowKekName;
        this.escrowKekVersion = escrowKekVersion;
        this.escrowBlob = escrowBlob;
        this.escrowUntil = escrowUntil;
    }

    /** Wipes the escrow copy: after this the DEK exists nowhere. */
    public void destroyEscrow(OffsetDateTime now) {
        shred(now);
    }

    public boolean isDestroyed() {
        return STATUS_DESTROYED.equals(status);
    }

    public String getKeyUse() {
        return keyUse;
    }

    public UUID getEdekId() {
        return edekId;
    }

    public String getAppId() {
        return appId;
    }

    public String getDekName() {
        return dekName;
    }

    public String getKekName() {
        return kekName;
    }

    public String getDataClassification() {
        return dataClassification;
    }

    public OffsetDateTime getCreatedAt() {
        return createdAt;
    }

    public OffsetDateTime getRotatedAt() {
        return rotatedAt;
    }

    public OffsetDateTime getValidFrom() {
        return validFrom;
    }

    public OffsetDateTime getValidUntil() {
        return validUntil;
    }

    public OffsetDateTime getRetiredAt() {
        return retiredAt;
    }

    public String getExpiryMode() {
        return expiryMode;
    }

    public String getStatus() {
        return status;
    }

    public String getEscrowKekName() {
        return escrowKekName;
    }

    public String getEscrowBlob() {
        return escrowBlob;
    }

    public OffsetDateTime getEscrowUntil() {
        return escrowUntil;
    }

    public OffsetDateTime getDestroyedAt() {
        return destroyedAt;
    }
}
