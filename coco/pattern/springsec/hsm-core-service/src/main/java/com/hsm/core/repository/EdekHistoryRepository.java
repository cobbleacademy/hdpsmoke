package com.hsm.core.repository;

import com.hsm.core.model.EdekHistoryRecord;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

public interface EdekHistoryRepository extends JpaRepository<EdekHistoryRecord, UUID> {

    /** DekRetirementService: escrow copies whose retention has ended. */
    List<EdekHistoryRecord> findByStatusAndEscrowUntilBefore(String status, OffsetDateTime now);
}
