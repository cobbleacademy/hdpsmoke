-- What a DEK may be used for. See java/docs/KEK_LIFECYCLE.md ("Key use").
--   data:      encrypts values and files directly, with AES-256-GCM
--   token:     de-identification token key; HKDF derives the tokenize, fpe and siv keys
--   surrogate: surrogate-table key; HKDF derives the lookup and encryption keys
--
-- Set on a dek_name's kek_registry row, copied to each DEK minted for the name, and
-- kept by rotation, retirement and break-glass. Additive: every existing row is a data
-- key, which is what the default says, and a service version from before this migration
-- keeps writing data rows. Portable to Postgres and H2, like V16.
ALTER TABLE ${crypto_schema}.kek_registry ADD COLUMN key_use VARCHAR(16) DEFAULT 'data' NOT NULL;
ALTER TABLE ${crypto_schema}.edek_records ADD COLUMN key_use VARCHAR(16) DEFAULT 'data' NOT NULL;
ALTER TABLE ${crypto_schema}.edek_records_history ADD COLUMN key_use VARCHAR(16) DEFAULT 'data' NOT NULL;
