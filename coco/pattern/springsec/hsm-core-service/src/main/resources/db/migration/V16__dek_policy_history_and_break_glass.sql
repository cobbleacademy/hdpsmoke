-- DEK lifecycle policy per registered dek_name, the retired-DEK history table,
-- and the break-glass reactivation log. See java/docs/KEK_LIFECYCLE.md
-- ("DEK rotation policy and retirement").
--
-- Everything here is additive: every new kek_registry column has a default
-- that reproduces the behaviour before this migration (rotation_policy 'age',
-- no expiry), so existing named DEKs and AES-GCM data are untouched until an
-- operator opts a dek_name in. Portable to both Postgres and H2 (demo mode):
-- one ADD COLUMN per statement, no partial indexes, and the edek_records
-- rotation_status CHECK is left alone (retired rows move to the history table
-- instead of getting a new status value).

-- Policy (tier-1 rows, i.e. a non-empty dek_name, only; enforced by KekRegistryService).
--   rotation_policy:       age (global max-age, as before) | none | calendar
--   rotation_period:       calendar only: P1M | P3M | P6M | P1Y, UTC-aligned windows
--   strict_window:         calendar only: enforce the window on every request,
--                          not only when the scheduler runs
--   grace_days:            days a rotated DEK still decrypts before it is retired
--   expiry_mode:           NULL (never retire) | shred | escrow
--   escrow_retention_days: escrow only: days the break-glass copy is kept
--   legal_hold:            blocks retirement and destruction while true
--   expiry_effective_at:   retirement applies only to DEKs created at or after
--                          this instant, so adding or tightening expiry never
--                          shortens the life of a DEK minted under the old terms
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN rotation_policy VARCHAR(16) DEFAULT 'age' NOT NULL;
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN rotation_period VARCHAR(8);
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN strict_window BOOLEAN DEFAULT FALSE NOT NULL;
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN grace_days INTEGER;
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN expiry_mode VARCHAR(8);
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN escrow_retention_days INTEGER;
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN legal_hold BOOLEAN DEFAULT FALSE NOT NULL;
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN expiry_effective_at TIMESTAMP WITH TIME ZONE;

-- Window of a calendar-policy DEK (NULL for every other row), and the end of a
-- break-glass reactivation (NULL unless the row was copied back from history).
ALTER TABLE ${crypto_schema}.edek_records ADD COLUMN valid_from TIMESTAMP WITH TIME ZONE;
ALTER TABLE ${crypto_schema}.edek_records ADD COLUMN valid_until TIMESTAMP WITH TIME ZONE;
ALTER TABLE ${crypto_schema}.edek_records ADD COLUMN reactivated_until TIMESTAMP WITH TIME ZONE;

CREATE INDEX idx_edek_valid_until ON ${crypto_schema}.edek_records (valid_until);
CREATE INDEX idx_edek_reactivated_until ON ${crypto_schema}.edek_records (reactivated_until);
CREATE INDEX idx_edek_dek_name ON ${crypto_schema}.edek_records (dek_name);

-- Retired DEKs, moved out of edek_records once their grace period ends. No
-- usable key material for the service: shred rows keep none at all; escrow
-- rows keep the DEK wrapped only under the break-glass KEK's public key, which
-- this service cannot unwrap (see the break-glass CLI in hsm-edek-migrate).
--   status: retired (escrow copy held) | destroyed (no copy anywhere)
CREATE TABLE ${crypto_schema}.edek_records_history (
    edek_id             UUID PRIMARY KEY,
    app_id              VARCHAR(128) NOT NULL,
    dek_name            VARCHAR(256),
    kek_name            VARCHAR(127),
    kek_version         VARCHAR(64),
    algorithm           VARCHAR(32) NOT NULL,
    encoding            VARCHAR(16) NOT NULL,
    data_classification VARCHAR(32),
    created_at          TIMESTAMP WITH TIME ZONE,
    rotated_at          TIMESTAMP WITH TIME ZONE,
    valid_from          TIMESTAMP WITH TIME ZONE,
    valid_until         TIMESTAMP WITH TIME ZONE,
    retired_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    expiry_mode         VARCHAR(8) NOT NULL,
    status              VARCHAR(16) NOT NULL,
    escrow_kek_name     VARCHAR(127),
    escrow_kek_version  VARCHAR(64),
    escrow_blob         TEXT,
    escrow_until        TIMESTAMP WITH TIME ZONE,
    destroyed_at        TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_edek_history_status ON ${crypto_schema}.edek_records_history (status, escrow_until);
CREATE INDEX idx_edek_history_dek_name ON ${crypto_schema}.edek_records_history (app_id, dek_name);

-- One row per break-glass reactivation, written by the out-of-band CLI. The
-- approval itself happens in Azure PIM; this is the service-side record of
-- what was reactivated, by whom, why and until when.
CREATE TABLE ${crypto_schema}.break_glass_events (
    event_id          UUID PRIMARY KEY,
    edek_id           UUID NOT NULL,
    operator          VARCHAR(256) NOT NULL,
    reason            VARCHAR(512) NOT NULL,
    ticket            VARCHAR(64) NOT NULL,
    reactivated_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    reactivated_until TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX idx_break_glass_edek ON ${crypto_schema}.break_glass_events (edek_id);
