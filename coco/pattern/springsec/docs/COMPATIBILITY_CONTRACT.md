# Compatibility Contract

What must stay byte-for-byte or field-for-field stable while the chassis work
(`java/chassis/`) is adopted service by service, and while old and new builds run
side by side (`<service>-v2` releases behind Istio weights). Every item here is
read or written by more than one implementation, often in more than one language,
against shared data (the `edek_records` table, Redis, Key Vault secrets, files at
rest). A change that only one side picks up breaks decryption, authorization or
auditing for the other — usually silently, in production, on data that already
exists.

**Rule:** anything in this document changes only through the process in
[Changing a contract](#changing-a-contract). Refactors (including every chassis
phase) must leave all of it unchanged.

## Who depends on what

| Contract | hsm-core-service (+ bulk release) | hsm-crypto-client (file-service, bulk-client, Spark adapter) | hsm-databricks-udf (Python) | hsm-cache-key-rotator |
|---|---|---|---|---|
| [C1 Ciphertext token](#c1-ciphertext-token-v1) | writes, reads | writes, reads | writes, reads | — |
| [C2 AAD](#c2-aad-app-binding) | ✓ | ✓ | ✓ | — |
| [C3 Fingerprint](#c3-fingerprint) | writes, checks | — | — | — |
| [C4 DEK transport wrap](#c4-dek-transport-wrap-rsa-oaep) | wraps | unwraps | unwraps | — |
| [C5 EDEK record](#c5-edek-record-edek_records) | owns (Flyway) | — | — | — |
| [C6 KEK wrapping](#c6-kek-wrapping-managed-hsm) | ✓ | — | — | — |
| [C7 Redis DEK cache](#c7-redis-dek-cache) | reads, writes | — | — | rekeys/flushes |
| [C8 Cache CEK secrets](#c8-cache-encryption-key-secrets) | reads | — | — | writes |
| [C9 Encrypted file format](#c9-encrypted-file-format) | rescue decrypt of a chunk | writes, reads | — | — |
| [C10 HTTP API](#c10-http-api) | serves | calls | calls | — |
| [C11 Caller identity](#c11-caller-identity) | enforces | presents | presents | — |
| [C12 Audit events](#c12-audit-events) | emits | file-service emits `file_access` | — | — |
| [C13 Job lock keys](#c13-job-lock-keys) | ✓ | — | — | — |

Out of scope: the legacy Python service (`app/`, `scheduler/`, `migrations/`, `tests/`)
is not active and is not covered by this contract.

---

## C1 Ciphertext token (`v1.`)

The opaque string `/encrypt` returns and `/decrypt` accepts; also produced and
consumed locally by the crypto client and the UDF.

```
on-wire:  "v1." + base64url(binary)
binary:   version(1) = 0x01
          | edek_id(16)      UUID, big-endian (RFC 4122 byte order)
          | iv(12)           AES-GCM nonce
          | tag(16)          AES-GCM authentication tag
          | ciphertext(N≥1)
```

- Cipher: AES-256-GCM, 96-bit IV, 128-bit tag, AAD per [C2](#c2-aad-app-binding).
- **Encoders emit padded base64url** (Java `Base64.getUrlEncoder()`, Python
  `urlsafe_b64encode`). **Decoders must accept padded and unpadded** input (Java
  re-pads; Python appends `==`).
- Fixed overhead 45 bytes; a token with an empty ciphertext is rejected.
- Implementations: `hsm-crypto-core` `DekManager` -- the one Java implementation,
  used by hsm-core-service (and its bulk release) and, via `hsm-crypto-client`, by
  hsm-file-service, hsm-bulk-client and the Spark adapter -- and `hsm-databricks-udf`
  `dek_manager.py`.

## C2 AAD (app binding)

`AAD = UTF-8("hsm-svc:app_id=" + owner_app_id)` — the app that **owns** the EDEK,
not the caller. Applies to C1 tokens and to every chunk of [C9](#c9-encrypted-file-format).
Changing this string makes every existing ciphertext undecryptable.

## C3 Fingerprint

`hex(SHA-256(iv || tag)[0:8])` — 16 lowercase hex chars, stored in
`edek_records.fingerprint` (nullable for pre-V2 rows) and checked before
decryption to catch mixed-up `iv`/`tag`/`edek_id` inputs early. A consistency
check, not a MAC.

## C4 DEK transport wrap (RSA-OAEP)

How `/dek/issue` and `/dek/unwrap` hand a raw DEK to the calling app.

- `RSA/ECB/OAEPWithSHA-256AndMGF1Padding`: OAEP, SHA-256 for both the hash and
  MGF1, **no label**. BC-FIPS requires `Cipher.WRAP_MODE`/`UNWRAP_MODE` for this.
- Public key: the app's `app_registrations.public_key_pem`, PEM `PUBLIC KEY`
  (X.509 SubjectPublicKeyInfo). Private key (client side only): PEM `PRIVATE KEY` (PKCS#8).
- Response field `wrapped_dek_b64`: **standard** base64 (not url-safe).
- Implementations: `hsm-crypto-core` `TransportWrapper` (wrap in hsm-core-service;
  unwrap via `hsm-crypto-client`) and `hsm-databricks-udf` `transport.py` (unwrap).

## C5 EDEK record (`edek_records`)

Schema owner: **`hsm-core-service` Flyway** (`db/migration/V1…V17`), schema
`${CRYPTO_SCHEMA}`. Access tables (`app_registrations`, `app_grants`,
`app_dek_grants`, `app_classification_grants`) live in `${ACCESS_SCHEMA}`.

| Column | Contract |
|---|---|
| `edek_id` | UUID primary key; the same id is embedded in every C1 token and C9 header |
| `app_id` | owning app; source of the C2 AAD |
| `edek_blob` | standard base64 of the Managed-HSM-wrapped DEK |
| `kek_name`, `kek_version` | which KEK/version wrapped `edek_blob`. `kek_name` NULL = legacy row, meaning `AZURE_KEK_NAME` (backfilled on the next rotation) |
| `algorithm` | what the raw DEK is used with: `AES-256-GCM`, or `HKDF-SHA256` for a `token` or `surrogate` key (V17) |
| `encoding` | `utf8` \| `base64` — how `/decrypt` returns plaintext |
| `rotation_status` | `current` \| `pending` \| `rotated`. Rotated rows stay decryptable |
| `fingerprint` | C3; nullable |
| `dek_name`, `current_dek_name` | named-DEK reuse; `idx_edek_current_name` is unique on `current_dek_name` (globally, since V14) |
| `previous_kek_name`, `previous_kek_version`, `previous_edek_blob` | single-level undo buffer for rekey |
| `valid_from`, `valid_until` (V16) | a calendar-policy DEK's window; NULL for every other row |
| `reactivated_until` (V16) | set only on a break-glass reactivated row; the retirement sweep deletes the row after it |
| `key_use` (V17) | `data` (default, and every older row) \| `token` \| `surrogate`; also on `kek_registry` and `edek_records_history` |

**V16 companions:** `edek_records_history` (retired DEKs: same `edek_id`, owner,
`kek_name`, no live `edek_blob`; `escrow_blob` wrapped under the break-glass RSA
key for `escrow`) and `break_glass_events`. A token whose `edek_id` is only in history
answers `410` (C10), never `404`. A pre-V16 build ignores all of this: it reads none
of the new columns, and with retirement off (Helm default) no row ever moves.

Rules: **additive columns only, nullable or with a default** (V17's `key_use`), while two builds share the database;
**only one release runs Flyway** during an overlap (the other runs with
`spring.flyway.enabled=false`); never drop or rename a column that a running build
reads.

## C6 KEK wrapping (Managed HSM)

DEKs are wrapped by Azure Key Vault Managed HSM, `RSA-OAEP-256` `wrapKey`/`unwrapKey`,
key addressed by `kek_name` + `kek_version`. Old KEK versions must stay enabled
for unwrap until no `current` row references them (see RUNBOOK "KEK rotation").

## C7 Redis DEK cache

- Key: `dek:{slot}:{kv_version}:{edek_id}` (UTF-8), e.g.
  `dek:alpha:0f4a…:7000…-0007`. `slot` is the active CEK slot (`alpha`/`beta`) and
  `kv_version` that slot's Key Vault secret version.
- Value: ASCII `base64(iv) + ":" + base64(ciphertext_with_tag)`, standard base64,
  AES-256-GCM under the CEK, 12-byte IV, **no AAD**.
- TTL: `DEK_CACHE_TTL_SECONDS`. Lookup tries the current CEK version, then the
  previous one, so a CEK rotation causes no miss storm.
- Implementations: `hsm-crypto-core` `DekCacheCodec`, used by both hsm-core-service
  `crypto/RedisDekCache` (read/write) and hsm-cache-key-rotator `RedisOps`
  (rekey/flush).

## C8 Cache encryption key secrets

Key Vault secrets (names configurable, defaults shown):

| Secret | Content |
|---|---|
| `cek-current-key` | the literal slot name `alpha` or `beta` |
| `cek-alpha`, `cek-beta` | standard base64 of a 32-byte AES key |

The rotator writes a new key into the **inactive** slot, then flips
`cek-current-key`. Services poll (`CekHotReloadScheduler`) and switch on a slot or
version change. Exactly one rotator may run (chart: `replicaCount: 1`,
`strategy: Recreate`).

## C9 Encrypted file format

Normative spec: [`FILE_FORMAT.md`](FILE_FORMAT.md) (v1 and v2 `HSMF` headers,
length-prefixed frames, chunk payload markers). Pinned by golden files in
`hsm-crypto-client/src/test/resources/golden/`. Each chunk uses the C2 AAD so
`hsm-core-service` `/decrypt` can rescue any single chunk.

## C10 HTTP API

- **Two versions, same endpoints and data** ([`API_VERSIONS.md`](API_VERSIONS.md)):
  - v1: prefix `API_V1_PREFIX` (default `/api/sensec/hsm/v1`), JSON in **snake_case**,
    unknown fields ignored (logged as `v1_unknown_field`).
  - v2: prefix `API_V2_PREFIX` (default `/api/sensec/hsm/v2`), JSON in **camelCase**,
    unknown fields rejected with 400.

  Header names, status codes, authorization rules and the error body are the same in
  both. hsm-file-service has the same split (`/api/sensec/file/v1|v2`), where only its
  error body's field names differ. Clients default to v1; see API_VERSIONS.md for
  switching them and for retiring v1.
- Client-facing endpoints: `POST /encrypt`, `/decrypt`, `/encrypt/batch`,
  `/decrypt/batch`, `/dek/issue`, `/dek/unwrap`. Admin endpoints are listed in
  [`ADMIN_OPERATIONS.md`](ADMIN_OPERATIONS.md).
- Status codes: `201` encrypt, `200` others; `401` missing/invalid credentials,
  `403` scope/grant/app-id mismatch, `404` unknown path or record, `409` rotation
  already running (admin), `410` the DEK was retired by its name's expiry policy
  (V16: body `{"detail", "error": "key_retired"|"key_destroyed", "recoverable"}`; on
  `/decrypt` for the request, on `/decrypt/batch` and `/dek/unwrap` per item),
  `422` validation and undecryptable input.
- **New response fields are opt-in.** `/dek/issue` items gained `rotation_policy` and
  `valid_until` (V16), returned only with `X-Response-Detail: full`, because
  hsm-crypto-client builds before V16 rejected unknown response fields. From V16 the
  Java client's mappers ignore unknown fields (`SvcClient`), and the Python client
  always did, so later additions only need a client release first ("ship readers
  first"). V17's fields and `error_code`, on `/dek/issue` and `/dek/unwrap`, are opt-in
  the same way (API_VERSIONS.md). Item `detail` texts are unchanged: the Java client
  reads the `key_retired:` / `key_destroyed:` prefix.
- **hsm-core-service error body: `{"detail": "<message>"}`.** hsm-file-service
  uses its own `{"error_code", "message", "request_id"}` (see `FILE_SERVICE.md`). The
  chassis error format must keep both available until every client has migrated.
- **Pinned by `ApiContractBaselineTest`** (hsm-core-service): status, contract
  headers and JSON shape of 15 representative calls, baselines in
  `src/test/resources/contract-baseline/`. v2 is pinned by `ApiV2IntegrationTest` and
  `ApiV2SpecTest`, which compares against the committed `docs/oas/hsm-core-service-v2.yaml`.
  hsm-file-service is pinned by `OpenApiContractTest` (`helm/hsm-file-service/openapi.yaml`
  and `openapi-v2.yaml`).
- **Line endings.** The repo's `.gitattributes` checks every text file out with LF on
  every OS, so these comparisons give the same result on Windows. The tests also
  ignore `\r` in the committed file and write their own output with `\n`, never the
  OS line separator. The deid cross-check CSVs
  (`hsm-crypto-client/src/test/resources/deid-crosscheck/expected/*.csv`) are marked
  `-text`: they are compared byte for byte, line endings included.

## C11 Caller identity

| Mechanism | Presented as | Rule |
|---|---|---|
| JWT | `Authorization: Bearer <jwt>` + `X-App-ID` | `app_id` claim (Azure AD `appid` accepted as equivalent) must equal `X-App-ID`, else 403 |
| Self-signed app JWT | same headers | signed with the app's `signing_public_key_pem` |
| mTLS (optional) | Istio `x-forwarded-client-cert` + `X-App-ID` | SHA-256 cert fingerprint must equal the app's `mtls_cert_fingerprint` |

Scopes come from `app_registrations.allowed_scopes` (comma-separated):
`encrypt`, `decrypt`, `dek_issue`, `dek_unwrap`, `rotate`, `grant`, `manage_apps`,
`provision_app_keys`, `manage_classifications`, `manage_kek_registry`.

Request/trace headers: `X-Correlation-Id` (hsm-core-service: accepted, generated
if absent, echoed; MDC `correlationId`), `X-Request-Id` (hsm-file-service, via
`hsm-chassis-web`'s `RequestIdFilter`: accepted if it matches
`[A-Za-z0-9._:-]{1,128}`, else generated; echoed; MDC `requestId`), `X-End-User`,
`X-Response-Detail`, `X-Forwarded-For`. hsm-core-service is on the same chassis filter
configured for its own contract (`X-Correlation-Id` in/out, MDC `correlationId`, response
`correlation_id`), with `X-Request-Id` accepted as a fallback. Since Phase 7 it validates
the incoming id like file-service does: before, any non-blank value was echoed and
logged verbatim (log injection); now an id outside `[A-Za-z0-9._:-]{1,128}` is replaced
with a UUID. hsm-file-service forwards its request id on every call to hsm-core-service
as `X-Correlation-Id` (hsm-crypto-client `SvcClient`, via `HsmCryptoClient.Builder
.correlationId(...)`), so one user request carries one id in both services' log lines
(core's audit events do not carry a correlation id). Only calls file-service actually
makes reach core: DEKs served from its cache (`dekCache.ttl`) make none. Clients that don't set it (hsm-bulk-client, the Spark adapter) send no
correlation header, as before.

## C12 Audit events

Every hsm-core-service audit record carries `event_type`; its stdout lines add `event`, `level`,
`logger=audit`, `host`, `timestamp` (`yyyy-MM-ddTHH:mm:ssZ`); Splunk records add
`_epoch`. `splunkSource` distinguishes releases (`hsm-core-service`,
`hsm-bulk-service`; give a v2 release its own).

Producers: hsm-core-service (`AuditLogger`, the events below; optionally also sent
directly to Splunk HEC) and hsm-file-service (`AccessAuditLogger`, one event
`file_access` with `request_id`, `outcome`, `error_code`, `mode`, `path`, `end_user`,
`caller`, `file_id`, `format_version`, `bytes`, `duration_ms`). No other component emits
audit events. The two envelopes differ; see [`OBS-2_AUDIT_EVALUATION.md`](OBS-2_AUDIT_EVALUATION.md).

Common context (OBS-2 step 1, additive): every hsm-core-service event has `service`
(the release: `hsm-core-service`, `hsm-bulk-service`, …, from `config.splunkSource`)
and, when emitted inside a request, `request_id` (the request's correlation id — the
id hsm-file-service forwards). hsm-file-service's `file_access` adds `service` and
`host`. So `request_id` joins a file-service request to core's audit records.
Since OBS-2 step 2 both services emit through hsm-chassis-audit (`AuditLog`), so every
event shares the envelope `event`, `event_type`, `level`, `logger`, `host`, `timestamp`,
`request_id` (inside a request), `service`; `file_access` gained `event_type`, `level`
and `logger` (additive). core's line is unchanged byte for byte (`AuditLineFormatTest`);
each service keeps its timestamp format.

Event names in use (Java): `access_denied`, `app_keys_updated`,
`app_mtls_cert_updated`, `app_status_changed`, `auth_failure`, `batch_decrypt`,
`batch_encrypt`, `classification_check`, `classification_grant_added`,
`classification_grant_removed`, `decrypt`, `dek_grant_added`, `dek_grant_removed`,
`dek_issued`, `dek_name_registration_check`, `dek_unwrapped`, `edek_metadata_viewed`,
`encrypt`, `grant_added`, `grant_removed`, `kek_registry_entry_added`,
`kek_registry_entry_removed`, `kek_rekey_completed`, `kek_rekey_reverted`,
`kek_rotation_completed`, `named_dek_rotation_completed`,
`named_dek_rotation_row_failed`, and `<operation>_skipped` for lock contention.

Removed: `dek_name_reservation_check` (with `DEK_NAME_RESERVATION_ENFORCE`). Searches
on it should move to `dek_name_registration_check`, whose `held_by` field takes the
place of `reserved_for`; its statuses are `denied` and `not_registered_shadow_mode`.

Rules: adding events or fields is fine; renaming or removing an event or field, or
changing a field's type, breaks Splunk searches and dashboards. Never log
plaintext, DEKs or exception messages that may carry secrets.

## C13 Job lock keys

Postgres advisory locks, `hashtextextended(key, 0)`: `hsm:kek-wrap`
(rotate/rekey/revert) and `hsm:named-dek-rotation`. Every build that can run these
jobs against the same database **must use the same keys**, or v1 and v2 will
rotate concurrently. See RUNBOOK "Rotation jobs: one runner across all pods".
The lock itself is `hsm-chassis-core` `com.hsm.chassis.lock.PostgresAdvisoryJobLock`;
the key strings live in hsm-core-service `RotationService` and must never change
(a pre-chassis v1 and a chassis v2 running side by side exclude each other only
because they use the same strings).

---

## Enforcement status

| Contract | Pinned by | Status |
|---|---|---|
| C1, C2, C3 | `java/chassis/test-vectors/crypto-v1.json`, run by `hsm-crypto-core` (`CryptoVectorsTest`; every Java service uses it) and `hsm-databricks-udf` (`test_crypto_vectors.py`) | ✓ |
| C4 | transport vectors in the same file, same four suites | ✓ (Phase 1) |
| C5 | Flyway migrations + `ApiContractBaselineTest` indirectly | partial |
| C7 | cache vectors in the same file, run by `hsm-crypto-core` (the codec both RedisDekCache and RedisOps use); `RedisOpsContainerTest` (rotator, real Redis) | ✓ |
| C8 | — | manual review |
| C9 | `hsm-crypto-client` golden files | ✓ |
| C10 | `ApiContractBaselineTest` (v1); `ApiV2IntegrationTest`, `ApiV2SpecTest` (v2); file-service `OpenApiContractTest` (both) | ✓ |
| C11 | auth tests (`RsaJwtValidatorTest`, `SelfSignedJwtMultiAudienceTest`, `AdminMtlsCertTest`); request-id: `ChassisAdoptionTest` (core), `RequestIdFilterTest` (chassis), `FileServiceIntegrationTest` | partial |
| C12 | — | manual review |
| C13 | `RotationServiceLockTest`, `PostgresAdvisoryJobLockContainerTest` | ✓ |

The vectors are generated from the written spec by
`java/chassis/test-vectors/generate_crypto_v1.py` (Python `cryptography`, independent
of every implementation under test). If an implementation stops matching them, fix
the implementation; regenerate only for a deliberate, versioned contract change.

## Changing a contract

1. Write down the change and every consumer in the table above that it touches,
   including the Python implementations.
2. Make it **additive or versioned**: a new optional field, a new event, a new
   token prefix (`v2.`) — never a reinterpretation of existing bytes or fields.
3. Ship readers first: every consumer must accept the new form before any
   producer emits it, and keep reading the old form for as long as old data or
   old builds exist (ciphertexts and EDEKs effectively live forever).
4. Update this document, the vectors/baselines, and `FILE_FORMAT.md` where relevant,
   in the same change.

## Open items

- **Error body divergence** (C10): `{"detail"}` vs `{"error_code","message","request_id"}`
  — the target format for the chassis is still to be decided.
