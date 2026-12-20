package com.hsm.core.repository;

import com.hsm.core.model.KekRegistryEntry;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface KekRegistryEntryRepository extends JpaRepository<KekRegistryEntry, KekRegistryEntry.Key> {

    /** One exact lookup per resolution tier -- see KekRegistryService. */
    Optional<KekRegistryEntry> findByAppIdAndDekNameAndDataClassification(
            String appId, String dekName, String dataClassification);

    /**
     * Another app's exact-dek_name (tier 1) row for this dek_name, if any:
     * dataClassification is always KekRegistryEntry.UNSET here. A dek_name can be
     * registered to one app only -- KekRegistryService.addOrUpdateEntry refuses a
     * second (409), and DekNameRegistrationService names the holder in its log.
     */
    Optional<KekRegistryEntry> findFirstByDekNameAndDataClassificationAndAppIdNot(
            String dekName, String dataClassification, String appId);

    /** DekRetirementService: every registered name that retires its rotated DEKs (V16). */
    List<KekRegistryEntry> findByExpiryModeIsNotNull();
}
