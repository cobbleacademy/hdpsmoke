# De-identification: CSV Export

**Status: phases 1–6 built.** Phase 1: the library (`hsm-crypto-client`, package `com.hsm.client.deid`). Phase 2: the `DEID` job (`hsm-bulk-client`, package `com.hsm.client.deidjob`) with JDBC and CSV sources. Phase 3: the JSON source. Phase 4: the Python library for Databricks (`hsm-databricks-udf`, package `hsm_databricks_udf.deid`). Phase 5: the Databricks Spark job (`hsm-deid`). Phase 6: its Databricks deployment (job definitions, guide). Not yet run on a Databricks workspace: section 17.

Read a database table, CSV file or JSON file holding gift-card reward data.
De-identify it according to a **profile**, and write **one CSV file** plus a
small manifest. The file is then sent to the vendor by the existing transfer
process (MFT/SFTP). This job doesn't deliver files.

> **New to this?** Start with the short guide, [`DEID_GUIDE.md`](DEID_GUIDE.md), and the
> [20-row demo](../../hsm-databricks-udf/jobs/demo/README.md).

> **Not legal advice.** The privacy officer decides, for each vendor, whether
> the file is a *minimum-necessary* disclosure under a BAA or *Safe Harbor*
> de-identified data, and signs off every profile before it runs on
> production data.

## 1. Summary

| | |
|---|---|
| **One run** | One profile → one CSV file + `<file>.manifest.json` |
| **Sources** | Database table or query (JDBC), CSV file, JSON file (JSON Lines or a JSON array) |
| **Output** | CSV (UTF-8, RFC 4180), written to local disk, ADLS or Blob through the existing `hsm-file-store` adapters |
| **Methods** | `drop` (default for anything unlisted), `mask`, `generalize`, `tokenize`, `surrogate`, `fpe`, `siv`, plus `passthrough` |
| **Vendors** | One profile per vendor. A vendor-specific token key goes in the profile, so tokens differ between vendors. |
| **Where it runs** | `hsm-bulk-client`, new job type `DEID` (`JOB_TYPE=DEID`), as a Kubernetes Job (`helm/hsm-bulk-client-job`). On Databricks: a Python job reading Delta tables and writing to a volume (section 17) |
| **Where the logic lives** | `hsm-crypto-client`, package `com.hsm.client.deid`. On Databricks: `hsm-databricks-udf`, package `hsm_databricks_udf.deid`, matching it exactly (section 17.2) |
| **hsm-core changes** | **None.** Keys are ordinary named DEKs, pinned by `edek_id` (section 7). |
| **Encrypted columns** | A column holding HSM ciphertext is marked `decrypt: true`: decrypted in memory, then the method applies (section 6.3) |
| **Surrogate table** | Needed **only when a profile uses `surrogate`.** It lives in the data owner's database (section 8). |
| **Not in scope** | Delivering files to vendors; PGP; a vendor registry; files coming back from vendors; Parquet; unstructured files (section 15) |

## 2. Principles

1. **hsm-core never sees the data.** The job runs in the data owner's
   namespace and calls hsm-core only for keys (`BULK_OPERATIONS.md`).
2. **Deny by default.** A field the profile doesn't list is dropped. A column
   added to the source later can't leak.
3. **Fail before writing.** The profile, keys, source columns and (when
   needed) the surrogate table are checked before the first row is read.
   Nothing is written if any check fails.
4. **Never send why a card was earned.** The program, activity or reason
   behind a reward is health information. Leave it out, or map it to a
   neutral code in the source query.
5. **No values in logs.** Logs, errors and the manifest carry field names,
   counts and row numbers, never values, tokens or surrogates.

## 3. HIPAA basis

Each profile declares one basis. The validator enforces the rules for it
(section 6.2).

| `hipaa-basis` | Typical vendor | Identifiers in the file |
|---|---|---|
| `minimum-necessary` | Fulfillment: sends the cards | Only what delivery needs: name, address or email. Member ID usually as a **token**. A BAA is required. |
| `safe-harbor` | Reporting, reconciliation | The 18 Safe Harbor identifier types removed or reduced. A member ID join key must be a **surrogate**. |
| `expert-determination` | Reporting under an expert's approval | As the expert's report allows; the report reference goes in the profile |

**Why Safe Harbor needs `surrogate` rather than `tokenize`:**

- HIPAA §164.514(c) allows a re-identification code only if it is **not
  derived from information about the individual**.
- An HMAC token is computed from the member ID.
- A surrogate is random.

## 4. Methods

Null in gives null out (except `drop`). The examples all start from this
record:

```
member_id=M1234567  name=Jane Doe  email=jane.doe@mail.com  zip=60614
dob=1958-03-12  card_number=6035712345678901  card_pin=4821  amount=50.00
issued=2026-10-14  program=Diabetes Screening
```

### 4.1 `drop`: remove the field

```
name=Jane Doe   →   (no name column in the output)
```

The default for every field the profile doesn't list.

### 4.2 `mask`: hide part of the value

```
card_number=6035712345678901   →   ************8901
email=jane.doe@mail.com        →   j*******@mail.com
```

| Option | Default | Meaning |
|---|---|---|
| `keep-last` | 0 | Keep the last N characters |
| `keep-first` | 0 | Keep the first N characters |
| `keep` | — | `domain`: email keeps `@domain`. The local part is masked apart from the first `keep-first` characters. |
| `char` | `*` | Mask character |
| `preserve` | `[]` | Characters left as they are, e.g. `["-"]` → `****-****-****-8901` |
| `fixed-length` | — | Output exactly this many mask characters, hiding the real length |

- With no options, the whole value is masked, which also covers "redact".
- A value shorter than `keep-first + keep-last` is masked in full.
- **mask is not de-identification.** The visible part can still identify
  someone, so `safe-harbor` profiles may use it only on fields that aren't
  identifiers.

### 4.3 `generalize`: make the value less precise

```
dob=1958-03-12      →   1958          (to: birth-year)
dob=1933-07-30      →   <=1936        (to: birth-year, run in 2026: the member is 90 or over)
issued=2026-10-14   →   2026          (to: year)
zip=60614           →   606
age=92              →   90+
```

| `to` | Output | Notes |
|---|---|---|
| `year` | `yyyy` | Input: ISO date or date-time, or a configured `input-format`. For dates that aren't birth dates (issue, redemption, service). |
| `birth-year` | `yyyy`, or **`<=yyyy`** when the year shows an age of 90 or over | For birth dates. See "Ages over 89" below. |
| `zip3` | First 3 digits; **`000`** for restricted ZIP3s | The restricted list ships as a reviewed resource. It is the HHS-published list of ZIP3s with ≤ 20,000 people: `036 059 063 102 203 556 692 790 821 823 830 831 878 879 884 890 893`. It can be overridden by config when HHS updates it. |
| `age-90` | The age itself, or **`90+`** | Safe Harbor rule for ages over 89 |
| `age-band` | e.g. `40-49` with `width: 10`, capped at `90+` | |

A value that can't be parsed fails the run. The error gives the field and row
number, never the value.

**Ages over 89 (`birth-year`).** Safe Harbor removes ages over 89 *and every
date element that shows such an age, the year included*
(§164.514(b)(2)(i)(C)). A birth year of 1933 in a 2026 file tells the vendor
the member is 93, so `year` is not enough for a birth date. `birth-year`
works like this:

- **Cut-off year** = the run's year (UTC) − 90. In 2026 that is **1936**.
- A birth year **after** the cut-off is written as is: `1958`.
- A birth year **at or before** the cut-off is written as `<=1936`. Everyone
  aged 90 or over falls in one bucket, so the file shows only "90 or older".
- **It compares years only,** without month and day. Someone born in late
  1936 who is still 89 is also written as `<=1936`. That errs on the side of
  hiding.
- **Other options:**
  - `over-89-as: "90+"` writes `90+` instead of `<=1936`;
  - `over-89-as: ""` writes an empty value.
- **`as-of: <field>`** measures age at another date in the same record (say
  `issued`) instead of the run date. The run date is the default because it
  hides the most: ages only go up. **`safe-harbor` profiles reject `as-of`**,
  because someone 85 at issue in 2020 is 91 today.
- **Pair with `age`.** If the profile also exports an `age` field, it must
  use `age-90` or `age-band`, which cap at `90+` the same way.

### 4.4 `tokenize`: a consistent code *computed* from the value

```
member_id=M1234567   →   tk_Q2x9fP0aLmV3kR7tYw1bZg
```

```
token = "tk_" + base64url_nopad( HMAC-SHA256( K_tok, domain ‖ 0x00 ‖ normalize(value) )[0..16) )
```

- **Consistency:** the same value, key and domain always give the same
  token, across runs.
- **Not reversible.** The key comes from the profile's `token-key-edek-id`
  (section 7). Give each vendor its own key so tokens differ between vendors.
- **`domain`:** set per field, or the profile's `token-domain`. Fields share
  tokens only within one domain.
- **`normalize`:** `none`, `trim` (default), `lower`, or `digits` (keep only
  the digits).
- **Format:** `tk_` + 22 characters. The `prefix` can be changed.
- **Rejected on identifier fields in `safe-harbor` profiles** (section 3).

### 4.5 `surrogate`: a *random* ID, kept in a table

```
member_id=M1234567   →   S-8F2KQ-91QDM
deid_surrogate (stays with us): (scope=zen-reporting, domain=member, M1234567) ↔ S-8F2KQ-91QDM
```

- The first time a value is seen in a **scope**, a random surrogate is
  created and stored. Later runs reuse it.
- The scope is the profile's `surrogate-scope`, normally one per vendor.
- **The vendor can't reverse it.** We can map it back through the table
  (section 8).
- **Format:** `S-` + 10 Crockford base32 characters from `SecureRandom`
  (50 bits), grouped 5-5. The prefix and length can be configured.
- **Allowed for every basis.** It is the method to use for identifier fields
  in `safe-harbor` profiles that need a join key.

### 4.6 `passthrough`: copy unchanged

How a field is explicitly allowed through.

### 4.7 Never-export fields

Card PINs, CVVs and activation or security codes are **never** exported:

- A source column or JSON path matching `forbidden-fields` must be `drop`,
  or not listed at all. Any other method fails validation.
- The default pattern is
  `(?i)(^|[_.\-\]])(pin|pin_?code|cvv2?|cvc2?|activation(_?code)?|security_?code|passcode)($|[_.\-\[])`.
  It matches a whole part of the name, so `card_pin` and `pin` match but
  `shipping_zip` doesn't.
- The output header is checked again before writing.

### 4.8 `fpe`: format-preserving encryption (FF1)

```
ssn=123-45-6789   →   477-30-3654        card=5555 4444 3333 1111   →   9597 2720 1303 1131
```

```
key   = HKDF-SHA256(token DEK, info = "hsm-deid-fpe-ff1-v1", L = 32)     -- AES-256
out   = FF1(key, tweak = UTF-8(domain), the value's alphabet characters), others kept in place
```

- **Same shape:** same length; alphabet characters stay in the alphabet, others
  (dashes, spaces) stay where they were. The output passes the same format checks,
  so a vendor's system takes it unchanged.
- **Consistent and reversible:** the same value, key and domain give the same output;
  the key holder can reverse it (`FpeTransform.reverse`). The vendor can't.
- **`alphabet`:** `digits` (default), `upper`, `lower`, `alnum-upper`, `alnum-lower`,
  `alnum` (mixed case).
- **Minimum:** FF1 (NIST SP 800-38G Rev. 1) needs at least 1,000,000 possible values:
  6 digits, or 4 characters of `alnum-upper`. A shorter value fails the run.
- Runs in BC-FIPS (approved FF1). Rejected on identifier fields in `safe-harbor`
  profiles, as `tokenize`.

### 4.9 `siv`: deterministic encryption (AES-SIV)

```
member_id=M1234567   →   sv_Z4hG5BKUeW80nQHZ499HF6Q609fcJaKL
```

```
key   = HKDF-SHA256(token DEK, info = "hsm-deid-siv-v1", L = 64)         -- AES-256-SIV
token = "sv_" + base64url_nopad( AES-SIV(key, AD = UTF-8(domain), normalize(value)) )
```

- Like `tokenize`, the same value, key and domain give the same token, so vendors can
  join on it. Unlike `tokenize`, the key holder can turn it back into the value and
  any changed token is detected.
- The token is 16 bytes longer than the value (before base64), so it shows the
  value's length.
- `normalize` and `prefix` as `tokenize`. Rejected on identifier fields in
  `safe-harbor` profiles.
- RFC 5297, built from AES-CMAC and AES-CTR in BC-FIPS.

**`tokenize`, `fpe` or `siv`?** `tokenize` when nobody should ever get the value back.
`fpe` when the output must look like the input. `siv` when we need to map vendor
results back to our records without keeping a table (otherwise `surrogate`).

## 5. How it runs

```
 data owner's namespace — hsm-bulk-client (K8s Job, JOB_TYPE=DEID)

 source ──► DeidPipeline (profile: field → method) ──► CSV file + manifest ──► hand-off to MFT/SFTP
 · JDBC              │
 · CSV file          ├── TokenKeyProvider ── /dek/unwrap ──► hsm-core-service   (if tokenize / surrogate)
 · JSON file         ├── FieldDecryptor ──── /dek/unwrap ──► hsm-core-service   (only if decrypt: true)
                     └── SurrogateStore ──── deid_surrogate (owner's DB)          (only if surrogate)
```

Steps:

1. **Validate:** the profile, method options, never-export fields, the
   basis rules, and the source columns or JSON paths (from the header,
   table metadata or a first-record sample).
2. **Load keys** for the profile's methods:
   - `tokenize` → the token key;
   - `surrogate` → the surrogate-table key, and a check that the table
     exists;
   - `decrypt: true` → decrypt the first non-null value of each such field
     from a sample, so a missing grant fails here, before anything is
     written.
3. **Stream records** in pages: decrypt the `decrypt: true` fields, transform
   them, resolve surrogates for the whole page at once, and write CSV rows.
4. **Write `<file>.manifest.json`** and the audit event.

The CSV and manifest are written as `<name>.part` and renamed when complete,
so a transfer process watching the folder never picks up a half-written file.

## 6. Profile

### 6.1 Format

```yaml
# deid-profiles/acme-fulfillment.yml
id: acme-fulfillment
version: 1
vendor: acme-rewards                   # label for the manifest and audit only
hipaa-basis: minimum-necessary
token-key-edek-id: 6f1c…               # Acme's token key (section 7); needed only if tokenize is used
token-domain: member
fields:                                 # anything not listed is dropped; output columns follow this order
  - { name: member_id, phi: member-id, method: tokenize }
  - { name: name,      phi: name,      method: passthrough }
  - { name: address,   phi: address,   method: passthrough }
  - { name: zip,       phi: zip,       method: passthrough }
  - { name: email,     phi: email,     method: passthrough }
  - { name: amount,                    method: passthrough }
  - { name: card_type,                 method: passthrough }
output:
  file: "giftcards_acme_{yyyyMMdd}.csv"
```

```yaml
# deid-profiles/zen-reporting.yml
id: zen-reporting
version: 1
vendor: zen-analytics
hipaa-basis: safe-harbor
surrogate-scope: zen-analytics          # needed only if surrogate is used
fields:
  - { name: member_id,   phi: member-id,   method: surrogate, domain: member }
  - { name: card_number, phi: card-number, method: surrogate, domain: card }
  - { name: dob,         phi: birth-date,  method: generalize, to: birth-year }
  - { name: issued,      phi: date,        method: generalize, to: year }
  - { name: zip,         phi: zip,         method: generalize, to: zip3 }
  - { name: amount,                        method: passthrough }
  - { name: status,                        method: passthrough }
output:
  file: "giftcards_zen_{yyyyMMdd}.csv"
  rename: { member_id: member_ref }     # optional output column names
```

- A JSON source uses paths in `name`: `customer.ssn`, `orders[].card_number`
  (section 9.1). Output columns drop the `[]`: `orders.card_number`, unless
  renamed. A path that leads to an object or array, rather than a single
  value, is a bad record. In YAML, quote a path with `[]`
  (`name: "orders[].card_number"`): unquoted, `[` starts a list.
- Profiles live in version control. Changes go through pull requests
  reviewed by the data owner and the privacy officer.
- The manifest records each profile's SHA-256.

### 6.2 Validator rules

Fields holding Safe Harbor identifiers carry a `phi:` category. Under
`safe-harbor`:

| `phi` category | Allowed methods |
|---|---|
| `name`, `address`, `email`, `phone`, `fax`, `ssn`, `url`, `ip`, `device-id`, `license`, `vehicle-id`, `biometric`, `photo`, `free-text` | `drop` only |
| `member-id`, `mrn`, `account`, `card-number`, `plan-id`, other unique IDs | `drop`, `surrogate` |
| `birth-date` | `drop`, `generalize: birth-year` (`year` is **rejected**: it would show ages over 89) |
| `date` (service, issue, redemption) | `drop`, `generalize: year` |
| `zip` | `drop`, `generalize: zip3` |
| `age` | `drop`, `generalize: age-90` / `age-band` |
| *(none)* | any |

Further rules:

- **`minimum-necessary`** allows any method on any field. Its review happens
  at profile approval, not in code.
- **`expert-determination`** must carry `expert-report: <ref>`.
- **Never-export fields** (section 4.7) apply to every basis.
- **A `tokenize`, `fpe` or `siv` field** requires `token-key-edek-id` or `token-key-dek-name` (not both). **A `surrogate`
  field** requires `surrogate-scope` and the surrogate table.
- **`decrypt: true`** is rejected with `drop` (there's nothing to decrypt
  for) and on never-export fields. With `passthrough` it sends the
  plaintext, so it's allowed only where `passthrough` itself is allowed.
- **A column that looks encrypted** (its sampled values are `v1.` tokens)
  but isn't marked `decrypt: true` is flagged by the dry run. Sending
  ciphertext is useless to the vendor and reveals our `edek_id`s.
- **The validator can't detect an identifier that isn't tagged with `phi`.**
  To help the reviewer:
  - the dry run lists every passthrough field;
  - the manifest lists every source column dropped by default.

### 6.3 Encrypted columns: `decrypt: true`

Some source columns hold **HSM ciphertext**, not the value itself: the
packed `v1.…` token returned by hsm-core's `/encrypt` or by
`HsmCryptoClient.encrypt`. Masking or tokenizing that token would only
transform the ciphertext. Mark such a field `decrypt: true`:

```yaml
# a minimum-necessary profile: mask on email isn't allowed under safe-harbor
fields:
  - { name: card_number, phi: card-number, decrypt: true, method: mask, keep-last: 4 }
  - { name: email,       phi: email,       decrypt: true, method: mask, keep: domain, keep-first: 1 }
  - { name: member_id,   phi: member-id,   decrypt: true, method: surrogate, domain: member }
  - { name: amount,                                        method: passthrough }
```

```
card_number = v1.Zm9v…(ciphertext)   →  decrypt → 6035712345678901  →  mask → ************8901
```

How it works:

- **Decrypt, then transform.** The job calls `HsmCryptoClient.decryptToString`
  on the value, then applies the field's method to the plaintext. The
  method sees exactly what it would see for an unencrypted column.
- **Keys come from the value.** Each token carries its own `edek_id`. The
  client's decrypt cache makes one `/dek/unwrap` per `edek_id` per TTL,
  not one per row. No key setting goes in the profile.
- **hsm-core still never sees the data.** Decryption runs in the job, in
  the data owner's namespace. Only the wrapped DEK crosses to hsm-core
  (principle 1).
- **Plaintext stays in memory,** one page at a time. It is never written
  to disk, the manifest or logs. Byte arrays are zeroed after use. Java
  `String`s can't be zeroed, so plaintext strings live until garbage
  collection, as in the existing DB bulk job (`DbBulkJob`).
- **Null or empty** stays null or empty and is not decrypted.
- **A value that isn't a token, or fails authentication** (tampered,
  wrong key, KEK version disabled), fails the run. The error names the
  field and row number, never the value. Nothing is left behind (no
  `.csv`).
- **Rotated rows still decrypt.** `/dek/unwrap` resolves by `edek_id`
  whatever the rotation status. Only a disabled or deleted KEK version
  breaks it (`KEK_LIFECYCLE.md`).

**Access:** the job's `app_id` needs the `dek_unwrap` scope, and must own the
DEKs that encrypted the column or hold a **decrypt grant** on them
(section 11.1). The data is usually encrypted by the owning application,
so the owner grants decrypt, one `app_dek_grants` row per column, to the
export's own `app_id`.

## 7. Keys

Keys are **named DEKs issued by hsm-core**, pinned by `edek_id`. At startup
the job:

1. unwraps each needed key once with `/dek/unwrap`;
2. derives a purpose key with `HKDF-SHA256(DEK, salt = none, info = <label>, L = 32)`
   (RFC 5869; no salt means 32 zero bytes);
3. zeroes the DEK.

HMAC, HKDF and AES-GCM all run in BC-FIPS.

| Key | Named DEK | Where it's set | HKDF label | Needed when |
|---|---|---|---|---|
| Token key | `deid-<app>-<vendor>-tok` (one per vendor) | Profile: `token-key-edek-id` or `token-key-dek-name` | `hsm-deid-tokenize-v1`, `hsm-deid-fpe-ff1-v1`, `hsm-deid-siv-v1` (L = 64) | The profile uses `tokenize`, `fpe` or `siv` |
| Surrogate-table key | `deid-<app>-surrogate` (one per data owner) | Job config: `client.deid.surrogate.key-edek-id` | `hsm-deid-surrogate-lookup-v1`, `hsm-deid-surrogate-enc-v1` | The profile uses `surrogate` |

**Creating a key.** First register its name with `key_use` `token` (token key) or
`surrogate` (surrogate-table key), with `POST /admin/kek-registry` (ADMIN_OPERATIONS.md
"Key use per `dek_name`"). Then `hsm-bulk-client --deid.init-key --name <dek-name>` calls
`/dek/issue` and prints the `edek_id`. It asks for a `surrogate` key when the name ends
in `-surrogate`, otherwise for a `token` key; hsm-core refuses a name registered with
another use, or not registered (that's a `data` name).

The methods `drop`, `mask`, `generalize` and `passthrough` need no key.

**Checked at the start of each run (V17).** Before reading any record, the job asks
hsm-core about each pinned key. A key of the wrong use, a retired one or a missing grant
fails the run. A key whose name has an `expiry_mode` logs the warning
`deid_pinned_key_expires`: it works now, but once it's rotated and its grace period ends,
runs fail and `fpe`/`siv` output can't be reversed. Rotation by age alone is no reason
for a warning, as the next paragraph explains. An hsm-core older than V17 can't answer;
the job logs `deid_pinned_key_not_checked` and goes on.

**Why pin by `edek_id`:**

- Named-DEK rotation (720 hours by default) eventually marks the pinned row
  `ROTATED` and creates a new DEK under the same name.
- `/dek/unwrap` resolves by `edek_id` whatever the rotation status
  (`DekUnwrapService`). The pinned key keeps working and tokens never change
  by accident.

**Changing a vendor's token key** is a deliberate step: create a new key,
update the profile, raise `token-epoch`, tell the vendor.

**Or name it: `token-key-dek-name` (V16).** Instead of pinning, a profile can name the
key. Each run asks hsm-core for the name's current DEK (`/dek/issue` with
`X-Response-Detail: full`) and uses it; the manifest records the `edek_id` used and
the `dek_name`. The name must be registered with `rotation_policy` `none` (never
changes, like a pinned key) or `calendar` (each window, e.g. each quarter with
`P3M`, gets its own DEK, so tokens change on the window boundary and are valid for
that window only). A name that rotates by `age`, or an hsm-core too old to report
the policy, fails the run before any record is read. Set one of
`token-key-edek-id` or `token-key-dek-name`, not both. Reversing `fpe`/`siv` output
needs the manifest's `edek_id` for that run. If the name has an `expiry_mode`, a
retired window's key answers 410 (`HsmCryptoClient.KeyGoneException`); escrowed keys
come back only through break-glass (KEK_LIFECYCLE.md section 8).

**Access:** the job's `app_id` must own the DEK or hold a decrypt grant on it,
with the `dek_unwrap` scope (and `dek_issue` to create keys); see
section 11.1.

**Not in this table:** the DEKs behind `decrypt: true` fields. Those are the
source data's own DEKs, found from each value's `edek_id` (section 6.3).

**KEK lifecycle:** a pinned row that becomes `ROTATED` stays on its original
KEK version. **Never disable that version** (`KEK_LIFECYCLE.md` §4.3 counts
`ROTATED` rows).

## 8. Surrogate table (only when `surrogate` is used)

A profile without `surrogate` never touches this table. The job checks that
the table exists only when a profile needs it.

### 8.1 Where it lives

In the **data owner's database**, reached through the job's JDBC connection.
Not in hsm-core. Back it up with the owner's other Tier 0 data: losing it
means surrogates can no longer be mapped back.

### 8.2 Table

```sql
CREATE TABLE deid_surrogate (
    scope          varchar(64)  NOT NULL,   -- profile's surrogate-scope, normally the vendor
    domain         varchar(64)  NOT NULL,   -- e.g. member, card
    lookup_hash    bytea        NOT NULL,   -- HMAC(K_lookup, domain ‖ 0x00 ‖ normalize(value)), 32 bytes
    value_enc      bytea        NOT NULL,   -- IV ‖ AES-GCM(K_enc, normalize(value)) ‖ tag, AAD binds scope and domain
    key_edek_id    uuid         NOT NULL,   -- which surrogate-table key encrypted value_enc
    surrogate      varchar(64)  NOT NULL,
    created_at     timestamptz  NOT NULL DEFAULT now(),
    created_run_id varchar(64)  NOT NULL,
    PRIMARY KEY (scope, domain, lookup_hash),
    UNIQUE (scope, domain, surrogate)
);
```

- **Lookups without storing values in clear:** `lookup_hash` lets rows be
  found by equality, and the value itself is never stored unencrypted.
- **Mapping back:** `value_enc` holds the original value, encrypted, so a
  surrogate can be mapped back on request.
- **Provisioning:** the DDL ships in the jar as `deid/deid-surrogate-postgres.sql`,
  `deid-surrogate-sqlserver.sql` and `deid-surrogate-oracle.sql`. The owner's DBA or
  Flyway applies it; the job never creates tables. Postgres, SQL Server and
  Oracle variants are provided, matching the bulk-client's existing database
  dialects.

### 8.3 Behaviour

For each page of records, the job:

1. computes the lookup hashes;
2. fetches the existing rows for those hashes;
3. inserts the missing ones with new random surrogates. The insert is a plain
   `INSERT`: when it breaks the primary key (another run inserted the row) or
   the unique surrogate constraint (a collision), the database refuses it and
   a read says which. This works the same on all three databases;
4. re-reads the rows whose insert lost a race.

Two runs for the same scope therefore always agree on one surrogate.

- **Collisions:** a random value that collides with an existing surrogate
  (unique constraint) is retried with a new value, up to 5 times. After that
  the run fails.
- **Retention:** keep a member's rows for as long as the member is needed
  (section 16). Deleting rows means the files already sent can never be
  mapped back for those members.

## 9. Sources

| Source | Settings | Notes |
|---|---|---|
| **JDBC** | The existing `client.db.source` (`table` or `query`, `key-column`, `row-batch-size`) | Pages by key. A `query` can also map the program or reason to a neutral code. |
| **CSV** | `header: true` (required), `delimiter`, `quote`, `encoding: UTF-8` (BOM accepted) | Values are read as strings. A wrong column count fails by default; `on-bad-row: skip` counts it instead. |
| **JSON** | `layout: lines \| array`, streamed | Field paths as in section 6.1 |

- **Files:** read from local disk, ADLS or Blob through `hsm-file-store`, as
  the existing FILE job does.
- **HSM-encrypted input files** (encrypted file format v1 or v2) are
  decrypted in memory first. That needs a decrypt grant.
- **HSM-encrypted columns or fields** inside any source (a table column, a
  CSV column, a JSON field) are marked `decrypt: true` in the profile
  (section 6.3). A whole encrypted file and encrypted fields inside it can
  be combined.
- **Page size:** `client.db.row-batch-size`, for both sources.
- **Errors** name the row or record number. A `key-field` may replace it,
  but only a non-sensitive column, because it is printed in logs.

### 9.1 JSON source

```yaml
client.deid.source:
  type: JSON
  json:
    store: { type: LOCAL, root: /data/in }   # or ADLS / AZURE_BLOB
    path: members.jsonl
    layout: LINES        # LINES: one object per line (JSON Lines) | ARRAY: one top-level [ ... ]
    encoding: UTF-8      # a BOM is accepted
    on-bad-row: FAIL     # or SKIP: counted in the manifest
    encrypted: false     # true: the whole file is HSM-encrypted (v1/v2)
```

- **Paths.** `a.b` reads a nested key. A missing key or a JSON `null` is
  null. Strings are read as they are, numbers keep their source text
  (`25.00` stays `25.00`), booleans become `true` / `false`.
- **One array can be expanded.** `cards[].card_number` reads every element
  of `cards`; each element becomes one CSV row that repeats the record's
  other fields. Every `[]` in a profile must be the same array, once per
  path (`a[].b[].c` and two different arrays are rejected: they would
  multiply rows). `tags[]` reads an array of plain values. A missing, null
  or empty array gives **one** row with the array fields empty, so no
  member drops out of the file.
- **Row numbers** in a transform error count CSV rows (after expanding), not
  JSON records.
- **Bad records** (not an object, invalid JSON, a repeated key, a path that
  reaches an object or array or passes through a non-object) fail the run,
  naming the record number and, for `LINES`, the line; or are counted and
  skipped with `on-bad-row: SKIP`. Invalid JSON in an `ARRAY` file always
  fails, because the parser can't find the next record. Messages never quote
  the source text.
- **Columns.** There's no header, so the validator checks the profile's paths
  against themselves (a typo can't be caught up front). Instead, a path no
  record has is listed as `paths_not_seen` in the dry-run review and logged
  as `deid_json_paths_not_seen` after a real run. The manifest's
  `dropped_by_default` lists every value path seen in the file
  (`name.last`, `cards[].pin`), up to 2,000 paths.

## 10. Output

### 10.1 CSV file

- UTF-8 with no BOM, RFC 4180 quoting, a header row, `\n` line endings.
  Override per profile with `output.delimiter` / `output.line-ending: crlf`.
- Columns follow the profile's field order, with optional `rename`.
- Every value is written as a string. Numbers and dates appear exactly as
  produced by the source, or by the method.
- The file name comes from `output.file`; the placeholders are `{yyyyMMdd}`,
  `{run}` and `{profile}`. The location is `client.deid.output.root`, a
  local folder: in Kubernetes, a mounted volume the client's MFT picks up
  from. Writing straight to ADLS or Blob isn't built: the `.part` rename
  needs a local file system (a CSI-mounted container works).
- An existing file of the same name is never overwritten; the run fails.
  Use `{run}` in the name for more than one run a day.
- **Excel-safe text:** a value beginning with `=`, `+`, `-`, `@`, tab or
  carriage return gets a leading `'`, so spreadsheets don't run it as a
  formula. The setting is `output.formula-guard: true`, on by default.

### 10.2 Manifest

`<file>.manifest.json` (e.g. `giftcards_zen_20261120.manifest.json`), written
beside the CSV after the CSV is complete. It contains no values, tokens or
surrogates.

```json
{
  "run_id": "deid-20261120-1530-7f3a",
  "profile": { "id": "zen-reporting", "version": 1, "sha256": "…", "vendor": "zen-analytics",
               "hipaa_basis": "safe-harbor" },
  "triggered_by": "<sub / pipeline id>",
  "started_at": "…", "completed_at": "…",
  "keys": { "token": null, "surrogate": { "edek_id": "…" } },
  "fields": [
    { "source": "member_id", "output": "member_ref", "phi": "member-id", "method": "surrogate@v1", "domain": "member",
      "decrypted": true },
    { "source": "dob",       "output": "dob",        "phi": "birth-date", "method": "generalize@v1", "to": "birth-year",
      "cutoff_year": 1936, "capped": 412 },
    { "source": "amount",    "output": "amount",     "method": "passthrough" }
  ],
  "dropped_by_default": ["name", "email", "phone", "program", "card_pin"],
  "surrogates": { "new": 1840, "existing": 118591 },
  "decrypt": { "fields": ["member_id"], "distinct_edek_ids": 3 },
  "output": { "file": "giftcards_zen_20261120.csv", "rows_in": 120431, "rows_out": 120431,
              "rows_skipped": 0, "sha256": "…" }
}
```

The transfer process sends only the CSV. The manifest stays with us unless a
vendor asks for it.

- Each field also carries `values` (records read) and `empty` (null or
  empty), and the method's counters.
- `surrogates.new` / `.existing` count distinct values per page, so a value
  that appears on two pages counts twice. They show the scale of new
  members, not an exact count.

### 10.3 Dry run

`--dry-run --sample 100` (or `DEID_DRY_RUN=true`, `DEID_SAMPLE`) validates,
reads a sample and transforms it, but writes nothing: no CSV, no manifest,
and no surrogate rows (new surrogates stay in memory for the sample). It
prints one JSON document to standard output:

- the manifest;
- per field: method, `phi` category, null rate, and the distinct count in
  the sample;
- the passthrough fields and the columns dropped by default;
- `ciphertext_not_marked_decrypt`: listed fields whose sample values are
  HSM ciphertext but that aren't `decrypt: true`. A real run fails on these.

It never prints values. Use it when reviewing a new or changed profile.

### 10.4 Audit

One log event per run on logger `com.hsm.client.deidjob.audit`:
`deid_export_completed` (or `deid_export_failed`, with the reason), with:

- the profile id, version and hash;
- the vendor label and basis;
- the row count, the file name and its SHA-256.

This is the record of what was produced for whom. The transfer system
records the delivery itself.

## 11. Running it

Each profile is a Kubernetes Job (or CronJob) from the existing
`helm/hsm-bulk-client-job` chart. The values set:

- `JOB_TYPE=DEID`;
- `DEID_PROFILE=/deid-profiles/<profile>.yml`, mounted from a ConfigMap;
- `DEID_OUTPUT_ROOT`, the mounted MFT pick-up volume.

The chart sets these from `deid.enabled`, `deid.profilesConfigMap`,
`deid.profile` and `deid.output.*`. The rest (svc, `client.db.source`,
`client.deid.source`, `client.deid.surrogate.key-edek-id`) goes in the job's
`job.yml` Secret, as for the other jobs; start from
`config-examples/deid-csv-export-example.yml`.

Two vendors means two Jobs with different `DEID_PROFILE` values. Exit code:

- `0` on success;
- non-zero on any validation or processing failure, and no `.csv` is left
  behind.

### 11.1 Registration in hsm-core

The job calls hsm-core as an `app_id`, like any other app, so that
`app_id` must be onboarded first (`APP_ONBOARDING.md`). **Exception:** a
profile that uses only `drop`, `mask`, `generalize` and `passthrough` on
plain (not encrypted) columns never calls hsm-core and needs no
registration.

**Recommended: a separate `app_id` for the export** (e.g.
`giftcard-deid-export`), not the owning application's own `app_id`:

- the audit trail shows exports apart from the application's normal
  traffic;
- the onboarding team can revoke or deactivate the export
  (`/admin/apps/status`) without touching the application.

**What to register:**

| What | Where | How | Needed when |
|---|---|---|---|
| The `app_id` row, `active = TRUE` | `app_registrations` | A Flyway migration (`APP_ONBOARDING.md` Step 1); never a hand-run `INSERT` | Always (if hsm-core is called) |
| `allowed_scopes` | `app_registrations` | Same migration; see the table below | Always |
| Encryption public key (`public_key_pem`) | `app_registrations` | `POST /admin/apps/keys` by an operator holding `provision_app_keys`. The job keeps the private half (`svc.private-key-pem`). | Always: `/dek/issue` and `/dek/unwrap` return the DEK wrapped under this key, and refuse an app without one |
| Authentication | Entra ID, or `app_registrations` | `AZURE_AD`: an Entra app registration whose token carries the `app_id`. `SELF_SIGNED_JWT`: signing public key via `POST /admin/apps/keys`. `MTLS`: certificate fingerprint via `POST /admin/apps/mtls-cert`. | Always |
| Decrypt grant on the owner's DEKs | `app_dek_grants` | Same or a later migration | `decrypt: true` on data another app encrypted |

**Endpoint scopes (`allowed_scopes`).** Each endpoint requires one scope
(`hsm.security.access-rules`); a missing scope gets 403.

| Profile uses | Calls | `allowed_scopes` |
|---|---|---|
| `tokenize`, `fpe`, `siv`, `surrogate`, and/or `decrypt: true` | `/dek/unwrap` | `dek_unwrap` |
| `token-key-dek-name` | `/dek/issue` (resolves the name's current DEK) | `dek_issue` |
| Creating its own keys (`--deid.init-key`) | `/dek/issue` | add `dek_issue`; it can be removed once the keys exist |
| Only `drop` / `mask` / `generalize` / `passthrough` on plain columns | none | no registration |

The job never needs `encrypt` or `decrypt` (those are the per-value
`/encrypt` and `/decrypt` endpoints) or any admin scope.

**Endpoint scope is not grant scope:**

- `allowed_scopes` decides **which endpoints** the app may call.
- The `scope` column of `app_grants` / `app_dek_grants` (`'encrypt'` or
  `'decrypt'`) decides **whose DEKs** it may use. `/dek/unwrap` checks a
  `'decrypt'` grant for every DEK the app doesn't own.
- The job's own keys (token key, surrogate-table key) are owned by the
  job's `app_id`, so they need no grant. Only `decrypt: true` on another
  app's data does.
- Use **one fine-grained `app_dek_grants` row per encrypted column**. A
  coarse `app_grants` row would let the export decrypt every DEK the owner
  has.

**Example migration:**

```sql
-- V{n}__add_app_giftcard_deid_export.sql
INSERT INTO ${access_schema}.app_registrations (app_id, allowed_scopes, description, active, created_at, updated_at)
VALUES ('giftcard-deid-export', 'dek_issue,dek_unwrap',
        'DEID CSV export to vendors - owner: <team / contact>', TRUE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);

-- Only for decrypt: true columns encrypted by another app: one row per column (dek_name).
INSERT INTO ${access_schema}.app_dek_grants (grantee_app_id, owner_app_id, dek_name, scope, created_at)
VALUES ('giftcard-deid-export', 'giftcard-svc', 'giftcards.card_number', 'decrypt', CURRENT_TIMESTAMP);
INSERT INTO ${access_schema}.app_dek_grants (grantee_app_id, owner_app_id, dek_name, scope, created_at)
VALUES ('giftcard-deid-export', 'giftcard-svc', 'giftcards.email', 'decrypt', CURRENT_TIMESTAMP);
```

**When creating keys with `--deid.init-key`:**

- **DEK names are global.** `deid-<app>-<vendor>-tok` must not already
  belong to another app.
- **Name registration:** the new name must first be registered for this app
  (`POST /admin/kek-registry` with `dek_name` and `key_use`), or the key isn't
  created: 403 where `DEK_NAME_REGISTRATION_MODE` is `enforce` (the Helm charts),
  else a `key_use` refusal (422). A name can be registered to one app only (409).
  See ADMIN_OPERATIONS.md "Only registered `dek_name`s".
- **Classification governance** (`CLASSIFICATION_GOVERNANCE_ENFORCE`, off
  by default): if the key is issued with a `data_classification` and
  enforcement is on, the `(app_id, classification)` pair must first be
  approved (`/admin/apps/classifications`, scope
  `manage_classifications`).

**Checklist** for the onboarding team, before the first run:

1. Migration merged and deployed: `app_id`, scopes, grants.
2. Public key provisioned (`POST /admin/apps/keys`); authentication set up.
3. Key names registered with their `key_use`, then keys created with
   `--deid.init-key`, if the profile uses `tokenize`, `fpe`, `siv` or `surrogate`; their `edek_id`s go into the profile or job config.
4. A dry run (`--dry-run --sample 100`) passes: it decrypts a sample of each
   `decrypt: true` field, so a missing grant or key fails here.

## 12. Testing

| Test | Covers |
|---|---|
| Test vectors (`deid-test-vectors.json`) | Tokenize, the HKDF labels and lookup hashes for a fixed key and inputs, so the algorithms can't drift |
| `mask` / `generalize` tables | Every option; short values; ZIP+4; restricted ZIP3 → `000`; `90+`; an unparseable date fails |
| Ages over 89 | `birth-year` run in 2026: 1937 → `1937`, 1936 → `<=1936`, 1933 → `<=1936`; `over-89-as`; `as-of` another field (rejected under `safe-harbor`); a fixed clock so the cut-off is tested at a year boundary; `safe-harbor` rejects `phi: birth-date` with `to: year` |
| Deny by default | An unlisted column or JSON path never appears in the CSV |
| Never-export | `card_pin` with any method other than `drop` → validation fails |
| Safe Harbor validator | Each row of section 6.2, e.g. `tokenize` on `member-id` and `mask` on `email` are rejected |
| Per-vendor keys | Same member, two profiles with different token keys → different tokens |
| Surrogate table | Reuse across runs; two concurrent runs agree; a collision is retried; mapping back decrypts the original; a profile without `surrogate` never touches the table (works with no table present) |
| Pinned key after rotation | Mark the token DEK `ROTATED`; tokens don't change |
| `decrypt: true` | Encrypted column → mask/tokenize/surrogate give the same output as the plaintext column; null stays null; a non-token or tampered value fails naming field and row only; no decrypt grant fails at validation, before writing; a `ROTATED` DEK still decrypts; an unmarked `v1.` column is flagged by the dry run |
| CSV output | Quoting, formula guard, `.part` then rename, column order and `rename` |
| No values in logs | Logs captured during a run with known sensitive inputs contain none of them |
| End to end | H2 and Postgres (Testcontainers): table → fulfillment CSV and reporting CSV → manifests |

## 13. Phases

| Phase | Deliverable |
|---|---|
| **1. `hsm-crypto-client`** | The `deid` package: the six methods, `FieldDecryptor` (`decrypt: true`), the `SurrogateStore` interface, `TokenKeyProvider` (HKDF), profile parsing and validation, test vectors |
| **2. `hsm-bulk-client`** | The `DEID` job with JDBC and CSV sources; CSV output; manifest; audit; dry run; `--deid.init-key`; JDBC surrogate store with its DDL; example profiles; Helm values example |
| **3. JSON** | The JSON source (`lines` / `array`, field paths) |
| **4. Python library** | `hsm_databricks_udf.deid`: profile parsing and validator, the six methods, HKDF keys, lookup hash and `value_enc`; passes `deid-test-vectors.json` (section 17.2) |
| **5. Spark job** | Delta source, decrypt, transforms, surrogate resolution against Postgres or Lakebase, staged CSV and manifest to a volume, dry run, audit; local tests with PySpark and Postgres; the Java/Python cross-check (sections 17.3, 17.4) |
| **6. Databricks deployment** | Wheel, job definitions for serverless and dedicated compute, secret scope, egress allowlist, Lakebase setup, RUNBOOK section (sections 17.5, 17.6) |

## 14. Files

Planned new (**A**) and changed (**M**) files, with paths relative to the
repository root.

### Phase 1: `java/hsm-crypto-client`

| | Path |
|---|---|
| M | `java/hsm-crypto-client/pom.xml` (`snakeyaml`, test scope only) |
| M | `java/hsm-crypto-client/src/main/java/com/hsm/client/HsmCryptoClient.java` (`unwrapDek`, the source of the tokenize and surrogate keys) |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/ColumnTransform.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/FieldOptions.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/FieldStats.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/DeidException.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/DeidValidationException.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/TransformContext.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/TransformRegistry.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/DeidProfile.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/HipaaBasis.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/PhiCategory.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/ProfileValidator.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/DeidPipeline.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/TokenKeyProvider.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/SurrogateStore.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/FieldDecryptor.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/transform/DropTransform.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/transform/MaskTransform.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/transform/GeneralizeTransform.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/transform/TokenizeTransform.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/transform/SurrogateTransform.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/transform/PassthroughTransform.java` |
| A | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/transform/Normalize.java` |
| A | `java/hsm-crypto-client/src/main/resources/com/hsm/client/deid/restricted-zip3.txt` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/MaskTransformTest.java` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/GeneralizeTransformTest.java` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/TokenizeTransformTest.java` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/SurrogateTransformTest.java` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/ProfileValidatorTest.java` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/DeidPipelineTest.java` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/FieldDecryptorTest.java` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/TokenKeyProviderTest.java` |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/DeidTestSupport.java` |
| A | `java/hsm-crypto-client/src/test/resources/deid-test-vectors.json` |

Notes on what phase 1 built:

- **Profiles are read from maps** (`DeidProfile.fromMap`), so the library has
  no YAML dependency. The bulk client reads the YAML file and hashes its
  bytes for the manifest.
- **Test vectors are computed independently** (Python `hmac`/`hashlib`), not
  by the Java code, and the HKDF test also checks the published RFC 5869 A.3
  output.
- **The surrogate algorithm lives in `SurrogateTransform`**: fetch, insert
  the missing rows, re-read lost races, retry collisions. A `SurrogateStore`
  only does plain reads and inserts, so every database behaves the same.

### Phase 2: `java/hsm-bulk-client`

| | Path |
|---|---|
| M | `java/hsm-bulk-client/src/main/java/com/hsm/client/ClientApplication.java` (dispatches `DEID`, `--deid.init-key`, `--dry-run`, `--sample`) |
| M | `java/hsm-bulk-client/src/main/java/com/hsm/client/config/ClientProperties.java` (the `client.deid.*` block) |
| M | `java/hsm-bulk-client/src/main/java/com/hsm/client/db/DbDialect.java` (`resolve` made public) |
| M | `java/hsm-bulk-client/src/main/resources/application.yml` (the `DEID_*` settings) |
| M | `java/hsm-crypto-client/src/main/java/com/hsm/client/HsmCryptoClient.java` (`fromConfig(SvcConfig)`) |
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/DeidJob.java` |
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/DeidInitKeyCommand.java` |
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/DeidManifest.java` |
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/source/RecordSource.java` |
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/source/JdbcRecordSource.java` |
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/source/CsvRecordSource.java` |
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/sink/CsvRecordSink.java` |
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/store/JdbcSurrogateStore.java` |
| A | `java/hsm-bulk-client/src/main/resources/deid/deid-surrogate-postgres.sql` |
| A | `java/hsm-bulk-client/src/main/resources/deid/deid-surrogate-sqlserver.sql` |
| A | `java/hsm-bulk-client/src/main/resources/deid/deid-surrogate-oracle.sql` |
| A | `java/hsm-bulk-client/config-examples/deid-profiles/acme-fulfillment.yml` |
| A | `java/hsm-bulk-client/config-examples/deid-profiles/zen-reporting.yml` |
| A | `java/hsm-bulk-client/config-examples/deid-csv-export-example.yml` |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/DeidJobTest.java` |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/DeidJobTestSupport.java` |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/CsvRecordSourceTest.java` |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/CsvRecordSinkTest.java` |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/JdbcSurrogateStoreTest.java` |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/DeidContainerTest.java` |
| M | `helm/hsm-bulk-client-job/values.yaml` (the `deid` block) |
| M | `helm/hsm-bulk-client-job/templates/job.yaml` (DEID env, profile ConfigMap and output volume) |
| M | `helm/hsm-bulk-client-job/templates/NOTES.txt` |
| M | `java/docs/RUNBOOK.md` (a "De-identification export (DEID job)" section) |

Notes on phase 2 as built:

- **No new dependency.** The CSV reader and writer are small RFC 4180
  classes in the module, not `jackson-dataformat-csv`. The profile YAML is
  read with SnakeYAML, which Spring Boot already brings.
- **`DeidContainerTest`** covers the shipped DDL and `JdbcSurrogateStore` on
  Postgres, SQL Server and Oracle, and the whole job on Postgres. Like
  `CheckpointStoreTest` it's skipped without Docker. The other tests run on
  H2 with the Postgres DDL. **Run on all three databases** (Docker, during
  phase 5): all pass.
- **Unmarked ciphertext fails a real run** (not only flagged by the dry
  run): exporting ciphertext is useless to the vendor and shows our
  `edek_id`s.
- **`--deid.init-key`** only accepts names of the form `deid-<…>` (lower
  case, digits, hyphens), so a key can't take an application DEK's name.

### Phase 3: JSON

| | Path |
|---|---|
| A | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/source/JsonRecordSource.java` |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/JsonRecordSourceTest.java` |
| A | `java/hsm-bulk-client/config-examples/deid-profiles/json-source-example.yml` |
| M | `java/hsm-bulk-client/src/main/java/com/hsm/client/deidjob/DeidJob.java` (open a JSON source; manifest and review use the columns seen) |
| M | `java/hsm-bulk-client/src/main/java/com/hsm/client/config/ClientProperties.java` (`source.type: JSON`, `source.json`) |
| M | `java/hsm-bulk-client/src/main/resources/application.yml` |
| M | `java/hsm-bulk-client/config-examples/deid-csv-export-example.yml` |
| M | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/DeidJobTest.java` |
| M | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/DeidProfile.java` (`outputName` leaves out `[]`) |
| M | `java/docs/RUNBOOK.md` |

Notes on phase 3 as built:

- **No new dependency.** Jackson (already used by `hsm-crypto-client`) reads
  the file as a stream: line by line for `LINES`, element by element for
  `ARRAY`. Duplicate keys are rejected; decimals keep their scale.
- **Paths not seen don't fail validation** (section 9.1): a field that's
  absent from the first records may still be present later, so failing on it
  would make runs depend on the data's order.

### Phase 4: `hsm-databricks-udf`, Python library

| | Path |
|---|---|
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/__init__.py` |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/errors.py` (`DeidError`, `DeidValidationError`) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/_java.py` (the Java string and number rules the methods rely on) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/profile.py` (profile, `phi` categories, bases, methods, `parse_yaml`) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/validator.py` |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/keys.py` (HKDF labels, `KeyProvider`) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/methods.py` (options, normalize, drop, passthrough, mask, generalize, tokenize; `create`, `check_options`) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/surrogate.py` (lookup hash, `value_enc`, surrogate format) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/restricted-zip3.txt` (a copy of the Java resource) |
| A | `hsm-databricks-udf/tests/deid/test_vectors.py` (reads `deid-test-vectors.json`) |
| A | `hsm-databricks-udf/tests/deid/test_methods.py` |
| A | `hsm-databricks-udf/tests/deid/test_validator.py` |
| A | `hsm-databricks-udf/tests/deid/test_method_cases.py` (reads `deid-method-cases.json`) |
| A | `hsm-databricks-udf/tests/deid/test_profile_cases.py` (reads `deid-profile-cases.json`; covers the example profiles) |
| M | `hsm-databricks-udf/pyproject.toml` (PyYAML; package data) |
| A | `java/hsm-crypto-client/src/test/resources/deid-method-cases.json` (172 edge cases with the Java outputs) |
| A | `java/hsm-crypto-client/src/test/resources/deid-profile-cases.json` (120 profiles with the Java problems) |
| A | `java/hsm-crypto-client/src/test/java/com/hsm/client/deid/DeidMethodCasesTest.java` |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/DeidProfileCasesTest.java` |
| M | `java/hsm-crypto-client/src/main/java/com/hsm/client/deid/ProfileValidator.java` (fixed method order in one message) |

Notes on phase 4 as built:

- **Two shared case files** pin behaviour from the Java side, and both test
  suites check them: `deid-method-cases.json` (mask, generalize and normalize
  on edge inputs, error messages included) and `deid-profile-cases.json`
  (YAML read, structure and validator problems in order, output names). They
  were produced by running the Java classes; neither side may change an
  expected value to pass. The planned `deid-crosscheck/` folder (phase 5)
  adds whole files on top.
- **Java rules reproduced exactly** (`_java.py`): `String.strip` and `trim`
  (Python's `strip` also removes the no-break space), `Integer.parseInt`
  (no `_`, no surrounding spaces), `String.valueOf` (`true`, `4.0`, `1.0E7`),
  Java's ASCII-only `[0-9]` and regex classes, and how `java.time` reads ISO
  dates (offsets with or without colons, an empty fraction, leap seconds
  only as an instant).
- **`input-format`:** the Python job reads the pattern letters date columns
  use (`y u M d D H k K h m s S a`, `MMM`, literals), with Java's `SMART`
  rules (for example `24:00` on 31 December is the next year). A profile
  using any other letter, or `MMMM`, is refused when checked, rather than
  read differently. This is the one difference from the Java validator.
- **`value_enc` interoperates:** a value encrypted by the Java
  `SurrogateTransform` decrypts here and the other way round (a Java-made
  value is pinned in `test_methods.py`), so both jobs can share one
  surrogate table.
- **Randomness:** new surrogates and IVs come from the OS CSPRNG (`secrets`),
  not BC-FIPS's DRBG (section 16, question 6).
- **Fixed in Java:** `ProfileValidator` named the allowed `age` methods from a
  `Set`, so "age-90 / age-band" could come out in either order between JVM
  runs. It now uses a list.

### Phase 5: `hsm-databricks-udf`, Spark job

| | Path |
|---|---|
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/pipeline.py` (decrypt, transforms and counts per batch of rows) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/source.py` (Delta table or query, values as Java strings) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/spark_methods.py` (stage 1, surrogate resolution, join, CSV lines) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/surrogate_store.py` (Postgres / Lakebase, `ON CONFLICT DO NOTHING`) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/csv_output.py` (RFC 4180 lines, formula guard, `.part`, SHA-256, no overwrite) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/manifest.py` (Jackson's layout) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/job.py` (the run: checks, stages, write, manifest, audit, dry run) |
| A | `hsm-databricks-udf/src/hsm_databricks_udf/deid/cli.py` (`hsm-deid` entry point, `--dry-run`, `--init-key`) |
| A | `hsm-databricks-udf/tests/deid/conftest.py` (fake hsm-core, local Spark, a fresh Postgres table) |
| A | `hsm-databricks-udf/tests/deid/test_pipeline.py` |
| A | `hsm-databricks-udf/tests/deid/test_output.py` (CSV, manifest, source values, file names) |
| A | `hsm-databricks-udf/tests/deid/test_surrogate_store.py` (Postgres) |
| A | `hsm-databricks-udf/tests/deid/test_job.py` (local Spark and Postgres, end to end) |
| A | `hsm-databricks-udf/tests/deid/test_crosscheck.py` |
| A | `hsm-databricks-udf/tests/deid/spark/Dockerfile` (Spark 4.0 with Python, for the tests) |
| A | `hsm-databricks-udf/tests/deid/spark/run-tests.sh` (every test, with Spark and Postgres, in Docker) |
| A | `java/hsm-crypto-client/src/test/resources/deid-crosscheck/input.json` (7 rows, 16 typed columns, two encrypted) |
| A | `java/hsm-crypto-client/src/test/resources/deid-crosscheck/profiles/` (`zen.yml`, `acme.yml`, `types.yml`) |
| A | `java/hsm-crypto-client/src/test/resources/deid-crosscheck/surrogates.json` (the surrogate rows both sides load first) |
| A | `java/hsm-crypto-client/src/test/resources/deid-crosscheck/expected/` (the Java job's CSVs and manifests) |
| A | `java/hsm-bulk-client/src/test/java/com/hsm/client/deidjob/DeidCrossCheckTest.java` |
| M | `hsm-databricks-udf/pyproject.toml` (`[deid]` extra: `pyspark`, `pandas`, `pyarrow`, `psycopg`; the `hsm-deid` entry point) |

Notes on phase 5 as built:

- **The cross-check passes:** on the same 7 rows (decimals, doubles, floats,
  big integers, booleans, dates, timestamps with and without fractions,
  quotes, commas, a line break, formula characters, `Zoë`) the Python job
  writes the same rows, byte for byte, as the Java job for all three
  profiles: surrogates with decrypt and Safe Harbor generalizing; tokens
  and masks with `;` and CRLF; every type passed through. The manifests
  match too (counts, settings, dropped columns). `DeidCrossCheckTest`
  checks the Java side against the same files; it regenerates them with
  `-Ddeid.crosscheck.write=true`.
- **Values as strings:** Spark's own casts already give Java's text for
  integers, doubles (`1.0E7`), floats (`1.6777216E7`), booleans and dates;
  decimals and timestamps get a small fix-up (`source.py`). Timestamps are
  read in UTC (the job sets the session time zone).
- **Errors** name the field and the row's `--key-column` value, never a
  value. A worker's error reaches the driver inside Spark's exception text;
  the audit reason takes just the job's own message from it.
- **Surrogate counts are exact** distinct values per field (`new`,
  `existing`), unlike the Java job's per-page counts. In the cross-check
  every value is in one page, so both agree.
- **Tested locally in Docker** (`tests/deid/spark/run-tests.sh`): the
  official Spark 4.0.1 Python image plus pandas, pyarrow and psycopg, with
  Postgres 16 beside it. Not yet run on Databricks itself (phase 6): Spark
  Connect on serverless, volumes, Lakebase and the secret scope are
  untested.

### Phase 6: Databricks deployment

| | Path |
|---|---|
| A | `hsm-databricks-udf/jobs/deid-serverless.json` (export job, serverless; API v2, CA bundle, Lakebase) |
| A | `hsm-databricks-udf/jobs/deid-dedicated.json` (export job, dedicated job cluster; API v2, CA bundle, Postgres) |
| A | `hsm-databricks-udf/jobs/deid-init-key.json` (one-off: create a key and print its edek_id; STATIC auth) |
| A | `hsm-databricks-udf/jobs/deid-init-key-jwt.json` (the same with SELF_SIGNED_JWT auth) |
| A | `hsm-databricks-udf/jobs/test/giftcards.sql` (test schema, volumes, four-row source table) |
| A | `hsm-databricks-udf/jobs/test/plain.yml`, `jobs/test/surrogate.yml` (test profiles) |
| A | `hsm-databricks-udf/jobs/test/deid-plain-test.json`, `jobs/test/deid-plain-dedicated-test.json` (test jobs for `plain.yml`, serverless and dedicated; no secrets) |
| A | `hsm-databricks-udf/jobs/test/deid-surrogate-test.json`, `jobs/test/deid-surrogate-dedicated-test.json` (test jobs for `surrogate.yml`, serverless and dedicated; API v2, CA bundle, Lakebase) |
| A | `hsm-databricks-udf/DEID_DEPLOYMENT.md` (registration and both auth modes, secrets, API version and TLS, volumes, wheel build and check, surrogate table, network, keys, first run, troubleshooting, a step-by-step first test on a workspace) |
| A | `hsm-databricks-udf/tests/deid/test_cli.py` |
| M | `hsm-databricks-udf/src/hsm_databricks_udf/deid/cli.py` (credentials from separate secrets, including `--hsm-jwt-audience`; exits non-zero on failure) |
| M | `hsm-databricks-udf/README.md` |
| M | `java/docs/RUNBOOK.md` (Databricks DEID section) |

Notes on phase 6 as built:

- **Credentials as the functions store them:** `hsm-deid` builds hsm-core's
  credentials from separate secret-scope keys (`--hsm-private-key-key`,
  `--hsm-token-key` or `--hsm-signing-key-key`, `--hsm-ca-cert-key`), so one
  scope serves both; one JSON secret (`--hsm-credentials-key`) still works.
- **`main` exits non-zero** on any failure, so the wheel task fails even if
  Databricks ignores the entry point's return value.
- **The wheel is checked** (built with setuptools 75 in the test image):
  `hsm_databricks_udf-0.1.0-py3-none-any.whl` includes
  `restricted-zip3.txt` and registers the `hsm-deid` console script; both
  `hsm_databricks_udf` and `hsm-databricks-udf` resolve to it, and the
  installed command runs. Building needs setuptools 61 or later (the
  `pyproject.toml` `[project]` table); older ones produce `UNKNOWN-0.0.0`.
- **Retries off** (`max_retries: 0`) in the job definitions: a failure should
  be looked at; a re-run is safe.
- **Not yet run on Databricks.** `DEID_DEPLOYMENT.md` section 9 lists what the
  first deployment must check: the entry point lookup, serverless behaviour
  (`mapInPandas`, volume reads and writes, the session time zone), `dbutils`
  from a wheel task, egress, the rename on a volume, a Lakebase login.

### Design

| | Path |
|---|---|
| M | `java/docs/DEIDENTIFICATION.md` (this document) |

## 15. Possible later

None of these is planned. Each can be added without changing the methods or
the profile format.

| Item | Note |
|---|---|
| Delivery by the job itself (PGP encrypt + SFTP) | Only if the existing transfer process can't handle it |
| Vendor registry (BAA expiry checks, delivery details) | Useful once there are many vendors |
| Forget one member (`--deid.forget --scope <s> --domain member --value <id>`) | Computes the lookup hash and deletes that member's surrogate row (section 16) |
| Files coming back from vendors | Map surrogates or tokens back to member IDs |
| JSON Lines or Parquet output | Output is CSV only for now |
| Reversible pseudonymization, FF1 format-preserving | Only if a vendor needs it |
| JVM Spark adapter (`hsm-spark-adapter`) | Reuse `com.hsm.client.deid` on self-managed Spark. Databricks is covered by the Python job instead (section 17) |
| Unstructured files | A separate effort (PII detection, OCR, review) |

## 16. Decisions and open questions

| # | Question | Status |
|---|---|---|
| 1 | **Vendors:** one or many? | **Decided: any number.** One profile per vendor, one Job per profile (section 11). Each vendor's basis (`minimum-necessary` or `safe-harbor`) is chosen when that vendor is onboarded. |
| 2 | **Approval:** who approves profiles? | **Decided: the onboarding team.** The job runs on the client side, in the data owner's namespace, so the data owner's onboarding team owns each profile and its approval (with privacy sign-off as their process requires). **Still open:** should production refuse a profile whose SHA-256 isn't on an approved list? |
| 3 | **Retention:** how long are a vendor's surrogate rows kept? | **Decided: as long as the member is needed.** A member's surrogate row is kept while that member is still exported or may still be asked about. See "Surrogate retention" below. |
| 4 | **Hand-off:** who moves the file to the vendor, push or pull? | **Decided: push, set up by the client.** `hsm-bulk-client` runs in the client's scope, so the client sets up the MFT, its pick-up folder and the vendor target. See "Hand-off" below. |
| 5 | **Lakebase login:** a Postgres password role, or OAuth tokens from the Databricks SDK? | **Open.** Recommended: a password role in the secret scope. Tokens expire (about an hour) and the workers can't fetch new ones (section 17.5). |
| 6 | **FIPS on Databricks:** does the once-per-DEK RSA unwrap need a FIPS-validated module? | **Open**, shared with `DATABRICKS_UDF_DESIGN.md` §8. Per-row work is out of FIPS scope there. |
| 7 | **Databricks compute:** serverless, dedicated, or both? | **Decided: both**, from one wheel. JAR deployment isn't available, so the job is Python (section 17.1). |
| 8 | **Surrogate table on Databricks:** where? | **Decided: Postgres or Lakebase**, never Delta (section 17.1). The Java and Python jobs can share one table. |

### Surrogate retention

The `deid_surrogate` rows are the **only** link between a surrogate the
vendor holds (`S-8F2KQ-91QDM`) and our member (`M1234567`).

- **While rows are kept:** the same member gets the same surrogate every
  run, so the vendor can follow one member across monthly files. We can
  also map a vendor's question ("what about S-8F2KQ-91QDM?") back to the
  member.
- **Rows are never altered.** Changing a surrogate would make the vendor
  see the same member as two people. A surrogate changes only by deleting
  the scope's rows on purpose, which starts a new, unlinkable series.
- **When rows are deleted:** every file the vendor already holds becomes
  permanently anonymous to us, and the next run issues new surrogates.

**Decision: keep a member's surrogate for as long as the member is needed.**

- A row stays while the member is still in the vendor's files, or the
  vendor may still ask about them. The job never deletes or changes rows.
- **When a member is no longer needed** (and no open question from the
  vendor refers to them), the client may delete that member's rows. This is
  an operator step, recorded in the RUNBOOK:
  - one member: delete the rows whose `lookup_hash` matches the member.
    The table holds no plain member ID, so the hash must be computed with
    the surrogate-table key; a small command for this is listed in
    section 15 and isn't in the first phases;
  - a whole vendor, when its relationship ends:
    `DELETE FROM deid_surrogate WHERE scope = ?`.
- **A member who returns after deletion** gets a new surrogate, which the
  vendor can't link to the old one. That is the intended effect.
- Starting a vendor afresh without deleting: use a new scope name (e.g.
  `zen-analytics-2`).

The design adds no automatic expiry.

### Hand-off

**Decision: push, set up by the client.** `hsm-bulk-client` runs in the
client's own scope (namespace and storage), so the client owns delivery:

```
hsm-bulk-client (DEID Job)  ──►  outbound folder  ──►  client's MFT  ──►  vendor target
   writes .part, renames          (client's ADLS          (client sets          (SFTP etc.,
   to .csv when complete           or volume)              up schedule)          set by client)
```

| Who | Does |
|---|---|
| **The job** | Writes `<file>.csv` and `<file>.manifest.json` to `client.deid.output.root`, one folder per vendor profile. Never connects to a vendor. |
| **The client** | Sets up the MFT: the pick-up folder (the same as `output.root`), the vendor target, the schedule, and archiving or deleting files after sending. |
| **The vendor** | Receives the file. Gets no access to the client's storage. |

- The MFT must pick up only `*.csv`, never `*.part`, so it never sends a
  half-written file. The manifest stays behind (section 10.2).
- A separate "done" marker file isn't needed: the rename happens only
  when the file is complete. One can be added if a client's MFT requires
  it.

## 17. Databricks (Python)

**Status: phases 4 (the Python library), 5 (the Spark job) and 6 (the deployment: job definitions and `hsm-databricks-udf/DEID_DEPLOYMENT.md`) built. Tested on local Spark and Postgres, not yet on a Databricks workspace (`DEID_DEPLOYMENT.md` section 9).** The same export for data that
lives in Databricks: read a **Delta table**, de-identify it with the same
profile, and write **one CSV plus its manifest to a Unity Catalog volume**.

### 17.1 Constraints and the choice

| Constraint | Consequence |
|---|---|
| Must run on **serverless and dedicated** compute | JVM code is out: Java/Scala UDFs and Spark extensions don't run on serverless or shared compute (`DATABRICKS_UDF_DESIGN.md` §2) |
| **No JAR deployment**, Python only | The job is a **Python wheel task**; the `hsm-bulk-client` jar can't be reused there |
| **Millions of rows** per file | The work runs on the executors, not row by row on the driver |
| Surrogate table in **Postgres or Lakebase** | Delta can't hold it: it doesn't enforce the unique constraints that keep two runs from giving one member two surrogates (section 8.3). Lakebase is Postgres, so the existing Postgres DDL applies unchanged |

**Choice: a Python implementation of this spec**, in the existing
`hsm-databricks-udf` package (new subpackage `hsm_databricks_udf.deid`),
run as a Databricks job from one wheel on serverless or a dedicated cluster.
It is a **second implementation of the same design**, not a new design:
same profile format, same validator rules, same methods and the same
surrogate table. The Java Kubernetes job (sections 5–11) stays as it is for
the databases it reads.

### 17.2 Same spec, same results

A vendor must get the same surrogates and tokens whichever job produced the
file. The Python side therefore matches the Java side exactly on:

- **profiles:** the YAML format (section 6), the validator rules (section 6.2),
  never-export fields (section 4.7), and the profile SHA-256 in the manifest;
- **keys:** pinned `edek_id`s and HKDF-SHA256 with the same labels
  (section 7);
- **tokens:** `tk_` + base64url of the truncated HMAC (section 4.4);
- **surrogates:** `lookup_hash`, `value_enc` (AES-GCM, AAD binding scope and
  domain), the surrogate format (`S-` + Crockford base32) and the same
  `deid_surrogate` rows. The Java and Python jobs can share one table and
  one scope;
- **`mask` and `generalize`:** every option, the restricted ZIP3 list, the
  over-89 rule with the run's year;
- **values as strings:** as the Java JDBC source converts them (decimals as
  plain text with their scale, dates `yyyy-MM-dd`, date-times in Java's ISO
  form, which leaves out zero seconds; binary columns are rejected);
- **output:** RFC 4180 quoting, the formula guard, `rename`, column order;
  the manifest fields (section 10.2); the audit events
  `deid_export_completed` / `deid_export_failed` (section 10.4).

How this is proved:

1. **Test vectors.** The Python tests read the same
   `deid-test-vectors.json` as the Java tests (tokens, HKDF labels, lookup
   hashes).
2. **Shared case files** (built in phase 4): `deid-method-cases.json` and
   `deid-profile-cases.json`, produced by the Java classes and checked by
   both test suites: edge-case inputs to mask, generalize and normalize, and
   profiles with their validator problems.
3. **Cross-check** (phase 5). A fixed input table and profiles, with the CSVs the Java
   job produces for them checked in as expected output. The Python job must
   produce the same bytes (rows sorted, since Spark doesn't keep row order).

### 17.3 How a run works

```
Delta table (catalog.schema.table, or a SQL query)
   │  only the profile's columns are selected; anything unlisted is never read (deny by default)
   ▼
0. checks        profile parsed and validated against the table schema; keys unwrapped;
                 one sample value per decrypt: true field decrypted; unmarked ciphertext
                 in a sample fails the run (as section 6.3); output file must not exist
1-2. stage 1     per Arrow batch (mapInPandas), the library's own code (pipeline.py):
                 decrypt (DEK cached per worker), then each field's method; a surrogate
                 field carries its lookup hash and value_enc instead of the value; one
                 extra row per batch carries the batch's counts ─► written once to
                 _deid_tmp/<run>/stage1 (Parquet)
3. surrogates    distinct (domain, hash) ─► repartitioned so each is in one partition ─►
                 resolved against deid_surrogate ─► _deid_tmp/<run>/surrogates (Parquet)
4. join          stage 1 rows + surrogates, by hash
5. stats         row count, null counts and method counters added up from the count
                 rows; new / existing surrogates per field from the surrogate step
6. write         rows ─► CSV lines (RFC 4180, formula guard) ─► one text part
                 file ─► header + part streamed into <file>.csv.part with SHA-256 ─►
                 renamed to <file>.csv ─► <file>.manifest.json ─► audit event
7. clean up      the temporary folder is deleted, also on failure
```

- **Serverless uses Spark Connect,** which has no RDD API, accumulators,
  `SparkContext` or `cache()`. The job uses only the DataFrame API and
  `mapInPandas`, so the same code runs on both compute types. The two
  staging folders replace `cache()`: decrypting and inserting surrogates
  each run once, and the counts come from what was written, so a retried
  task isn't counted twice.
- **The methods run as the library's Python code,** not as Spark
  expressions: one implementation, already proved against the Java one
  (phase 4), rather than a second one to keep in step.
- **Nothing staged holds an identifier:** stage 1 holds output values,
  lookup hashes and `value_enc` (encrypted), never a source value.
- **One CSV file.** The lines are written by one task into a text file, so
  Spark's CSV writer (backslash escapes, quoting of empty strings) is never
  used: the quoting is the job's own and matches the Java output. The temp
  files are `.txt` in a hidden `_deid_tmp/` folder, so an MFT that picks up
  `*.csv` never sees them.
- **Row order** is not kept (the Java job writes in key order). The
  cross-check compares rows as a sorted list; a file's SHA-256 is in its
  manifest.
- **Errors** name the field and, when the source has a non-sensitive
  `key-column`, that row's key; otherwise only the field. Never a value.

### 17.4 Surrogates on Spark

1. Each row's `lookup_hash` is computed on the executors (HMAC with
   `K_lookup`, section 8.2).
2. Rows are **repartitioned by `(domain, lookup_hash)`**, so every distinct
   value is in exactly one partition: a run never competes with itself.
3. Each partition (`mapInPandas`) opens one connection and, for its distinct
   hashes, in chunks:
   - reads the existing rows;
   - inserts the missing ones with `INSERT … ON CONFLICT DO NOTHING`
     (Postgres and Lakebase only), then re-reads, so rows another run
     inserted first are picked up;
   - retries a surrogate that clashed with an existing one with a new
     random value, up to 5 times, then fails (as section 8.3).
4. The `hash → surrogate` pairs are joined back to the rows.

- **Two runs at once** still agree on one surrogate: the table's primary
  key and unique constraint decide, as for the Java job.
- **Connections:** one per partition of this step, so its partition count
  (`surrogate-partitions`, default 8) caps the database connections.
- **Counters** (`new`, `existing`) count distinct values exactly here,
  unlike the Java job's per-page counts (section 10.2).
- **Dry run:** nothing is inserted. New surrogates stay in memory for the
  sample; each value is in one partition, so they're consistent.

### 17.5 Keys, credentials and network

- **Keys are unwrapped on each worker** with `/dek/unwrap` and cached per
  worker process, as `hsm_encrypt` / `hsm_decrypt` do (`cache.py`). Derived
  keys are never broadcast and never put in the Spark plan.
- **hsm-core credentials** (app_id, token or signing key, transport private
  key) come from a **secret scope**, read on the driver with
  `dbutils.secrets.get`, either as separate secrets (as the encrypt/decrypt
  functions store them) or as one JSON secret, and are passed to the
  workers' functions as their configuration. Workers can't read secrets themselves
  (`hsm-databricks-udf/DEPLOYMENT.md`). The svc credentials therefore travel
  in the job's function definitions; the DEKs never do.
- **Registration:** the Databricks job has its **own `app_id`**
  (for example `giftcard-deid-databricks`) with `dek_unwrap` (and `dek_issue`
  for creating keys), and its own decrypt grants (section 11.1).
- **Surrogate database login:**
  - **Postgres:** a password from the secret scope.
  - **Lakebase:** a Postgres role with a password, or a short-lived OAuth
    token from the Databricks SDK. A token expires (about an hour), so with
    tokens the surrogate step must finish within that time or get a fresh
    token; a password role avoids the problem (section 16, question 5).
- **Network:** the workers reach hsm-core-service and the surrogate
  database. On a workspace with **restricted serverless egress**, both
  domains must be on the allowed list (`DATABRICKS_UDF_DESIGN.md` §10).
- **FIPS:** the same open question as `DATABRICKS_UDF_DESIGN.md` §8: whether
  the once-per-DEK RSA unwrap needs a FIPS-validated module. Per-row HMAC,
  HKDF and AES-GCM use `cryptography` (section 16, question 6).

### 17.6 Running it

A Databricks job with one **Python wheel task**, entry point `hsm-deid`,
defined once and run on serverless or a dedicated job cluster:

```
hsm-deid
  --profile               /Volumes/<catalog>/<schema>/deid/profiles/zen-reporting.yml
  --source-table          <catalog>.<schema>.giftcards      # or --source-query "SELECT …"
  --key-column            id                                # optional, non-sensitive; named in errors
  --output-root           /Volumes/<catalog>/<schema>/deid_out/zen
  --surrogate-key-edek-id <edek_id of deid-<app>-surrogate>
  --surrogate-db          postgres | lakebase               # + host, database, user, secret key names
  --secret-scope          hsm
  --triggered-by          <job or schedule name>
  [--dry-run --sample 100]
```

- **Profiles** sit in a volume, deployed from version control as for the
  Kubernetes job; the manifest records each profile's SHA-256.
- **Output** goes to a volume folder, one per vendor profile. The client's
  MFT picks up from the storage behind that volume, `*.csv` only (section
  16, "Hand-off"). An existing file is never overwritten.
- **Dry run** prints the same review document as section 10.3 to the job's
  output and writes nothing, no surrogate rows either.
- **Audit:** the events go to the driver log as JSON lines on logger
  `hsm_databricks_udf.deid.audit`; ship the job's logs to the SIEM.
- **Exit:** the task fails on any validation or processing error, and no
  `.csv` is left behind. Surrogate rows inserted before the failure stay
  and are reused by the next run (as section 8.3).
- **Keys** are created as for the Java job (`--deid.init-key`, section 7),
  or with `hsm-deid --init-key --name deid-…`.
