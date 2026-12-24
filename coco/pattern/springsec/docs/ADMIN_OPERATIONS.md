# Admin Operations Without a UI

There is no production admin UI — only demo mode's UI panels (grants, app
status via curl instructions in `DEMO.md`), which are gated off entirely by
`demo-mode=true` and don't exist in a real deployment. This documents what
exists today, the gap in it, and how to operate it safely in the meantime.

## API reference (OpenAPI / Swagger UI)

hsm-core-service generates an OpenAPI 3.1 spec of its whole API (encrypt,
decrypt, DEK and admin endpoints) with springdoc 3.1.x, the line built for
Spring Boot 4.1.0.

- **Off by default. Production never serves either the spec or the UI.**
- It is on automatically in demo mode, or with `SPRINGDOC_ENABLED=true` in a dev
  or test environment. Through the chart that's `config.openApiEnabled: "true"`,
  which the chart refuses when `config.serviceEnv` is `production`.
- **Open Swagger at `<prefix>/docs`**, for example `/api/dsec/core/v1/docs` for core
  or `/api/sensec/hsm/v1/docs` for demo. It redirects to the UI. The raw spec is at
  `<prefix>/openapi`. (springdoc's own `<prefix>/swagger-ui.html` also exists, but
  it redirects to an absolute internal path, so don't link to it behind a gateway.)
- The spec shows the real wire format: snake_case fields, bearer + `X-App-ID` on
  every call except `GET /admin/health`, and no demo-only endpoints.
  `OpenApiSpecTest` pins all three.
- **API v2** (camelCase, the same endpoints) has its own spec at `<v2 prefix>/openapi`,
  and its committed copy is `java/docs/oas/hsm-core-service-v2.yaml`. Swagger UI has a
  v1/v2 dropdown, and `<v2 prefix>/docs` opens it on v2. Every admin endpoint exists
  under both prefixes, with the same access rules. See [`API_VERSIONS.md`](API_VERSIONS.md).
- It is documentation only. Every call made from Swagger UI goes through the
  normal authentication and `access-rules`, like any other client. mTLS client
  certificates can be described but not exercised from the UI.

### Behind a path-rewriting gateway

One image serves demo, core and bulk. The Istio VirtualService maps each external
prefix onto the same internal one:

| External | Internal |
|---|---|
| `/api/dsec/core/v1/*` | `/api/sensec/hsm/v1/*` |
| `/api/dsec/bulk/v1/*` | `/api/sensec/hsm/v1/*` |
| `/api/sensec/hsm/v1/*` (demo) | unchanged |
| `/api/dsec/core/v2/*`, `/api/dsec/bulk/v2/*` (API v2, **to be added** by the platform) | `/api/sensec/hsm/v2/*` |
| `/api/sensec/hsm/v2/*` (demo, API v2) | unchanged |

Swagger works through all three with **no per-environment setting**, because
nothing the service sends the browser contains its own path:

| What | Value | Resolves to |
|---|---|---|
| `<prefix>/docs` redirect | `Location: swagger-ui/index.html` | `<external prefix>/swagger-ui/index.html` |
| Swagger UI config and spec URLs | `../openapi/swagger-config`, `../openapi` | relative to the UI page, under the external prefix |
| Spec `servers` | `.` | the prefix the spec was fetched from (OpenAPI 3 allows relative server URLs) |
| Spec paths | `/encrypt`, `/dek/unwrap`, … | relative to that server |

**How this was verified:** a real core image behind nginx, rewriting exactly as
above. Through each route, Swagger loaded and "Try it out" `POST /encrypt`
returned 201. The gateway logged no requests to the internal prefix.
`OpenApiSpecTest` pins every value in the table.

**If you add something to the spec**, keep it relative: no absolute paths or hosts.
Anything absolute would reintroduce the internal prefix.

## What exists

All under `${API_V1_PREFIX}/admin/...` (default `/api/sensec/hsm/v1/admin`),
requiring a bearer JWT + `X-App-ID` for an app holding the matching
authority (see `hsm.security.access-rules` in `application.yml`):

| Endpoint | Authority | What it does |
|---|---|---|
| `POST /admin/apps/status` | `manage_apps` | Activate/deactivate an **existing** app_id |
| `POST /admin/apps/keys` | `provision_app_keys` | Provision/rotate an app's encryption and/or signing public key (see below) |
| `POST /admin/apps/mtls-cert` | `provision_app_keys` | Provision/rotate an app's mTLS client certificate (see below) |
| `POST /admin/grants` | `grant` | Add a coarse cross-app grant (`grantee_app_id` may now `scope` — `encrypt` or `decrypt` — against *any* of `owner_app_id`'s DEKs; see `AUTHORIZATION.md` §1d) |
| `DELETE /admin/grants` | `grant` | Remove a coarse grant |
| `GET /admin/grants` | `grant` | List all coarse grants |
| `POST /admin/dek-grants` | `grant` | Add a fine-grained grant, scoped to one `dek_name` of `owner_app_id`'s |
| `DELETE /admin/dek-grants` | `grant` | Remove a fine-grained grant |
| `GET /admin/dek-grants` | `grant` | List all fine-grained grants |
| `GET /admin/edek/{edekId}` | `grant` | Read-only ownership/metadata lookup for one EDEK — `owner_app_id`, `dek_name`, `data_classification`, etc. No key material or fingerprint (see below) |
| `POST /admin/apps/classifications` | `manage_classifications` | Approve an app to use a given `data_classification` on a fresh DEK mint or a cross-app reuse (see below) |
| `DELETE /admin/apps/classifications` | `manage_classifications` | Revoke a classification approval |
| `GET /admin/apps/classifications` | `manage_classifications` | List all classification approvals |
| `POST /admin/kek-registry` | `manage_kek_registry` | Register a KEK-selection preference for an app (per-`dek_name`, per-classification, or per-app default) — an exact-`dek_name` entry also registers that `dek_name` to the app, one app per name (409 otherwise; see below) |
| `DELETE /admin/kek-registry` | `manage_kek_registry` | Remove a `kek_registry` entry |
| `GET /admin/kek-registry` | `manage_kek_registry` | List all `kek_registry` entries |
| `POST /admin/rotate-kek` | `rotate` | Trigger routine KEK rotation, grouped by every distinct KEK actually in use (see `CACHING_AND_ROTATION.md`). Optional `?kekName=<name>` sweeps only that KEK (404 if no current EDEK uses it) -- for validating one Key Vault key rotation in isolation |
| `POST /admin/rekey-kek` | `rotate` | Manually move every current EDEK from one KEK to another (compromise response, key decommissioning — not part of any schedule). Both KEKs must be in this instance's one vault; for another tenant see [`EDEK_TENANT_MIGRATION.md`](EDEK_TENANT_MIGRATION.md) |
| `POST /admin/rekey-kek/revert` | `rotate` | Undo the most recent rekey into a given KEK (single-level undo) |
| `GET /admin/health` | none (public) | `status` only: `ok` or `degraded` (Kubernetes probes) |
| `GET /admin/health/details` | `rotate` or `manage_kek_registry` | Vault + DB reachability, KEK expiry (`kek_ok`, `kek_expires_at`, `kek_days_left`; see `KEK_LIFECYCLE.md`) |

`rotate-kek`, `rekey-kek` and `rekey-kek/revert` share one cross-pod lock with
the scheduled KEK rotation. While any of them is running — on any pod of
`hsm-core-service` or `hsm-bulk-service` — the others answer **409 Conflict**
(`{"detail": "... already running; retry once it completes"}`) rather than
waiting. Retry after the running job's completion audit event. See
`RUNBOOK.md` → "Rotation jobs: one runner across all pods".

## Provisioning an app's public key(s) — `POST /admin/apps/keys`

In a new environment, set up the first admin before this call works: see
"A new environment: setting up the first admin" below.

Replaces the earlier no-admin-endpoint approach (a direct SQL `UPDATE` against
`app_registrations.public_key_pem`/`signing_public_key_pem`) with a real
endpoint — same "prefer the admin API over direct SQL" reasoning as the rest
of this doc, now closed for this specific gap too. `encryption_public_key_pem`
is the DEK-transport-wrap key (`TransportWrapper`, used by `/dek/issue` and
`/dek/unwrap`); `signing_public_key_pem` is optional and used only by
`SelfSignedAppKeyJwtValidator` to verify that app's self-issued bearer JWTs
(see `AUTHORIZATION.md`'s "Two authentication mechanisms" section) — an app
with only the encryption key registered runs on the legacy one-keypair
fallback (that same key verifies its signing too). Either field may be
omitted to leave that key unchanged; at least one is required. Both PEMs are
parsed and validated at write time (422 on a malformed key), not left to fail
later at first use, and the target `app_id` must already exist (404
otherwise — same "onboarding is a versioned migration, not a live API"
stance as everywhere else in this doc). A separate scope
(`provision_app_keys`, not `manage_apps`) gates this specifically because
this key becomes part of the authentication trust boundary once
`SelfSignedAppKeyJwtValidator` is in play, not just DEK confidentiality — a
bigger blast radius than the active/inactive toggle above.

```bash
# Provision both keys for a new self-signed-JWT-capable caller
curl -X POST "$BASE/admin/apps/keys" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{
    "app_id": "payments-svc",
    "encryption_public_key_pem": "-----BEGIN PUBLIC KEY-----\n...\n-----END PUBLIC KEY-----\n",
    "signing_public_key_pem": "-----BEGIN PUBLIC KEY-----\n...\n-----END PUBLIC KEY-----\n"
  }'

# Rotate just the signing key later, leaving the encryption key untouched
curl -X POST "$BASE/admin/apps/keys" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id": "payments-svc", "signing_public_key_pem": "-----BEGIN PUBLIC KEY-----\n...\n-----END PUBLIC KEY-----\n"}'
```

## Provisioning an app's mTLS client certificate — `POST /admin/apps/mtls-cert`

The fourth, optional authentication mechanism — see `AUTHORIZATION.md`'s
"mTLS as a fourth, optional authentication mechanism" for the full design.
`cert_pem` is the full PEM-encoded X.509 certificate, not just its public
key; only its SHA-256 fingerprint is stored (computed here, at write time)
— the certificate itself is never kept, since identity resolution only ever
needs to compare fingerprints against whatever certificate is presented at
the TLS handshake. Same scope as `POST /admin/apps/keys`
(`provision_app_keys`, not `manage_apps`): this is another
authentication-trust-boundary credential, not a new blast-radius category.
The target `app_id` must already exist (404 otherwise), same convention as
every other provisioning endpoint here. Requires
`hsm.security.mtls-enabled=true` on the server for the certificate to
actually be usable for authentication afterward — provisioning one while
mTLS is disabled succeeds but has no effect until it's turned on.

```bash
# Register a self-signed client certificate for an app
curl -X POST "$BASE/admin/apps/mtls-cert" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id": "payments-svc", "cert_pem": "-----BEGIN CERTIFICATE-----\n...\n-----END CERTIFICATE-----\n"}'
# -> {"app_id":"payments-svc","fingerprint":"4cc8c5b3...","updated_at":"..."}
```

## Resolving a cross-app decrypt denial — `GET /admin/edek/{edekId}`

The most common support ticket in this system's shape is exactly the one that
motivated this endpoint: an app calls `/decrypt`, gets `403 {"detail":"Access
denied"}`, and the only fact support actually needs to resolve it is *who
owns the data*. Before this endpoint, that meant either a direct DB query
against `edek_records` or digging through Splunk for the `no_grant_for_owner`
audit event's `owner_app_id` field — both work, but both require DB/Splunk
access support may not have, and both are slower than they need to be for
what is otherwise a one-line answer.

`GET /admin/edek/{edekId}` returns exactly that one-line answer and nothing
riskier:

```bash
curl "$BASE/admin/edek/32dacf35-6fe7-45cb-b120-8d24bbe821b7" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin"
# -> {"edek_id":"32dacf35-...","owner_app_id":"payments-svc","dek_name":"customers.support-lookup-test",
#     "data_classification":null,"algorithm":"AES-256-GCM","encoding":"utf8","kek_name":"hsm-master-kek",
#     "kek_version":"demo-v2","rotation_status":"CURRENT","current_dek_name":"customers.support-lookup-test",
#     "created_at":"...","rotated_at":null}
```

**Support workflow, end to end:**
1. The calling app's error (or its own logs) names the `edek_id` from the
   ciphertext token it tried to decrypt. If it doesn't have that handy, the
   `no_grant_for_owner` audit event carries the same `edek_id` and already
   includes `owner_app_id` directly — either path gets you here.
2. `GET /admin/edek/{edekId}` → read `owner_app_id` (who to grant *from*) and
   `dek_name` (if you want a fine-grained grant instead of coarse).
3. `POST /admin/grants` (coarse) or `POST /admin/dek-grants` (scoped to that
   one `dek_name`) with the requesting app as `grantee_app_id` and the
   looked-up app as `owner_app_id`.
4. Done — no restart needed, since `POST /admin/grants`/`/admin/dek-grants`
   update `AppRegistryService`'s cache in-process, unlike a direct SQL write.

**Same `grant` scope as the grants endpoints, deliberately.** Whoever can
already see and manage cross-app grants is exactly who needs this to decide
what to grant — a separate scope would just mean provisioning another
permission for the same people. **Deliberately excludes `edek_blob` (the
wrapped key material) and `fingerprint`** — this endpoint can only ever
answer "who owns it," never "what does it decrypt to," which is what makes
it safe to hand to support tooling that must never come near plaintext or
anything that could help forge a match against one.

## Approving data classifications — `POST/DELETE/GET /admin/apps/classifications`

**The gap this closes**: `data_classification` on `/encrypt`/`/dek/issue` is
free text (`EncryptRequest.dataClassification`'s own comment: "drives
audit/retention queries, never enforced here"), and the only other existing
check (`checkClassificationMatch`) only prevents *relabeling* an
already-minted `dek_name` — it never governed which classification an app
may declare in the first place. Any app could mint a brand-new `dek_name`
and stamp any classification on it — `"top_secret_pii"`, or anything else —
with zero admission control. `app_classification_grants` is a flat
`(app_id, data_classification)` allow-list closing that gap; see V15's
migration comment for the full rationale.

```bash
curl -X POST "$BASE/admin/apps/classifications" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id": "payments-svc", "data_classification": "pii"}'
# -> {"app_id":"payments-svc","data_classification":"pii","granted_by":"api:demo-user-3","created_at":"..."}
```

**Phased rollout — read this before flipping `hsm.classification-governance.enforce`**:
this table exists and is checked from day one, but is **not enforced by
default**. `hsm.classification-governance.enforce` (env var
`CLASSIFICATION_GOVERNANCE_ENFORCE`, default `false`) gates whether an
unapproved `(app_id, data_classification)` combination is only *logged*
(shadow mode — an audit event, `classification_check`/
`unapproved_shadow_mode`, plus a `WARN` log line) or actually *rejected*
(`403`, once `enforce=true`).

1. **Deploy with `enforce=false` (the default) first.** Every real app
   keeps working exactly as before; nothing is rejected. Watch for
   `classification_shadow_mode_unapproved` log lines / `classification_check`
   audit events over a real traffic window — each one names the `app_id` and
   `data_classification` combination actually in use.
2. **Backfill `app_classification_grants` from what you observed** — one
   `POST /admin/apps/classifications` call per legitimate `(app_id,
   data_classification)` pair seen in step 1.
3. **Flip `enforce=true`** only once you're confident the backfill is
   complete. Flipping it on a fresh table (nothing backfilled yet) rejects
   every app that sets any classification at all — the exact "would break
   every existing app the moment this table exists" concern `kek_registry`'s
   own migration comment already documents for an analogous rollout.

**Checked in two places, both gated by the same flag**: a fresh mint (no
existing `dek_name`) checks the *minting* app; a cross-app *reuse* of an
existing `dek_name` additionally checks the *grantee* — a `dek_name` grant
(`app_grants`/`app_dek_grants`) answers "may this app touch this key," which
is orthogonal to "may this app declare/touch this label of data." Same-app
reuse is never re-checked — an owner's classification approval is validated
once, at mint time, not on every subsequent call, consistent with how
`kek_registry` resolution itself is "resolved once, never re-consulted."

**Own scope (`manage_classifications`), not `grant`.** Approving which
classification an app may use is a different power from approving which
`dek_name` it may touch — the same reasoning `provision_app_keys` is kept
separate from `manage_apps` for (different blast radius, different people
should be able to grant one without the other).

## Registering a `dek_name` — `POST/DELETE/GET /admin/kek-registry`

**The gap this closes**: `kek_registry` (which KEK wraps a fresh DEK) and
*dek_name ownership* (which app may mint/touch a `dek_name`, governed by
first-encrypt-wins + `app_grants`/`app_dek_grants`) used to be unrelated.
Without a check, any `dek_name` an app sends gets a new DEK under its
classification, per-app or legacy default KEK, and a name meant for `app02`
can be minted first by `app01`. An exact-`dek_name` `kek_registry` row now
**registers** that name to one app, and one setting decides whether a name
must be registered before it is minted.

```bash
curl -X POST "$BASE/admin/kek-registry" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id": "payments-svc", "dek_name": "customers.email", "kek_name": "kek-payments"}'
# -> 201 {"app_id":"payments-svc","dek_name":"customers.email","data_classification":"","kek_name":"kek-payments","created_at":"...","updated_at":"..."}
```

- `app_id` and `kek_name` are required. The same row picks the name's KEK, so
  registering a name and choosing its KEK is one call. Posting the same
  `(app_id, dek_name)` again updates its KEK.
- **One app per `dek_name`.** A row for a name another app already holds is
  refused: `409 {"detail":"dek_name '<name>' is already registered to app '<holder>'"}`.
  To move a name, `DELETE` the holder's row first (only before the name has a
  DEK; after that, use grants).
- Omitting `dek_name` registers a classification-level or per-app-default row
  instead (see the 3-tier resolution in `KekRegistryService`). Those name no
  `dek_name`, so they register nothing and several apps may each have one.

### Key use per `dek_name` (V17)

`key_use` on the same call says what the name's DEK is for: `data` (default), `token`
(de-identification `tokenize`/`fpe`/`siv`) or `surrogate` (the surrogate table). Only on
a `dek_name` row; left out, it keeps its current value. Details: KEK_LIFECYCLE.md
section 8.0.

```bash
curl -X POST "$BASE/admin/kek-registry" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id":"giftcard-svc","dek_name":"deid-giftcard-zen-tok","kek_name":"kek-giftcard",
       "key_use":"token","rotation_policy":"none"}'
```

- **Register de-identification keys before their first use, in every registration
  mode.** An unregistered name is a `data` name, so the job is refused.
- 409 when the name already has a DEK of another use: register a new name. 422 for an
  unknown value or a row without a `dek_name`.
- `hsm.key-use.mode` (env `KEY_USE_MODE`, Helm `config.keyUseMode`): `off`, `warn` or
  `enforce` (default). A refusal is a 422 and audit `key_use_check status=denied`; on
  `/dek/issue`, `/dek/unwrap` and the batch endpoints only that item fails.
- **Upgrading:** apply V17 before the new hsm-core starts. Register `token` and
  `surrogate` names only once every hsm-core and hsm-bulk-service pod runs V17 code: an
  older pod doesn't check, and one that rotates such a name labels the new DEK `data`.

### Rotation and expiry policy per `dek_name` (V16)

The same call takes the name's DEK lifecycle policy (design: KEK_LIFECYCLE.md
section 8). All optional; a field left out keeps its current value; only on a
`dek_name` row:

| Field | Values | Default |
|---|---|---|
| `rotation_policy` | `age`, `none`, `calendar` | `age` |
| `rotation_period` | `P1M`, `P3M`, `P6M`, `P1Y` (calendar only) | |
| `strict` | rotate on the first request after the window ends (calendar only) | `false` |
| `expiry_mode` | `shred`, `escrow` (escrow needs break-glass enabled) | none |
| `grace_days` | days a rotated DEK still decrypts before it retires | `DEK_RETIREMENT_DEFAULT_GRACE_DAYS` (30) |
| `escrow_retention_days` | days an escrow copy is kept | `ESCROW_RETENTION_DAYS` (2555) |

```bash
curl -X POST "$BASE/admin/kek-registry" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id":"giftcard-svc","dek_name":"deid-giftcard-lumen-tok","kek_name":"kek-giftcard",
       "key_use":"token","rotation_policy":"calendar","rotation_period":"P3M","strict":true}'
```

422 for an invalid combination (period without calendar, expiry with `none`,
escrow while break-glass is off) or a change that would shorten something already
promised (smaller `grace_days` or `escrow_retention_days`, escrow to shred).

**Legal hold** — `POST /admin/kek-registry/legal-hold`, its own scope
`manage_legal_hold` (ops-admin in demo). While set, the name's DEKs don't retire,
decrypts keep working, and escrow copies aren't destroyed. Audit
`legal_hold_changed`.

```bash
curl -X POST "$BASE/admin/kek-registry/legal-hold" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" -d '{"app_id":"payments-svc","dek_name":"customers.email","legal_hold":true}'
# -> 200 {... "legal_hold": true ...}; 404 when the name isn't registered to that app
```

`GET /admin/edek/{edekId}` also answers for a retired DEK (from
`edek_records_history`), with `retirement_status` (`retired` or `destroyed`),
`retired_at` and `escrow_until`, and shows `valid_from`, `valid_until` and
`reactivated_until` for any DEK, and its `key_use`.

### Only registered `dek_name`s

`hsm.dek-name-registration.mode` (env `DEK_NAME_REGISTRATION_MODE`, Helm
`config.dekNameRegistrationMode`): before an app uses a `dek_name` for the
first time (`/encrypt`, `/encrypt/batch`, `/dek/issue`), there must be an exact
`(app_id, dek_name)` `kek_registry` row for **that app**.

| Mode | Unregistered first use (made-up name, or a name registered to another app) |
|---|---|
| `off` | allowed, not logged |
| `shadow` (code default) | allowed; `WARN dek_name_registration_shadow_mode app_id=… dek_name=… held_by=…` and audit `dek_name_registration_check status=not_registered_shadow_mode held_by=…` (`held_by` is the app holding the name, or empty) |
| `enforce` (Helm charts) | `403 {"detail":"dek_name '<name>' is not registered for app '<app>' in kek_registry"}`; audit `status=denied held_by=…`. On `/dek/issue` and the batch endpoints, that item fails and the others go on. The 403 body never names the holder |

Not checked in any mode: decrypt, `/dek/unwrap`, rotation and rekey, a
`dek_name` that already has a DEK (its owner and the apps it granted keep
using it, even if the row is later removed), and calls without a `dek_name`.

**Replaced setting.** `hsm.dek-name-reservation.enforce`
(`DEK_NAME_RESERVATION_ENFORCE`) is no longer read: registration in `enforce`
refuses everything it refused, and one app per name removes the case where it
blocked both apps. If it is still set, the service logs
`retired_setting DEK_NAME_RESERVATION_ENFORCE …` at start-up.

Rollout:

1. List names registered to more than one app (possible before the 409 check):
   ```sql
   SELECT dek_name, string_agg(app_id, ', ') AS apps
   FROM kek_registry   -- in the crypto schema (CRYPTO_SCHEMA)
   WHERE dek_name <> '' AND data_classification = ''
   GROUP BY dek_name HAVING count(*) > 1;
   ```
   For each, keep the app that should own it and `DELETE` the other rows.
2. Run `shadow`. Over a normal traffic window, collect the distinct
   `(app_id, dek_name)` pairs from the shadow log lines.
3. Register each legitimate pair (choose its KEK deliberately). A pair you
   don't recognise is the thing this setting exists to stop; ask the app's
   owner. A line with `held_by` set means two apps want one name: pick one.
4. Deploy `enforce` (the Helm charts' value).

Apps that build names at run time (one per table or column, the bulk client's
`--deid.init-key` names) need each name registered before that run.

**Own scope (`manage_kek_registry`), not `grant`.** Registering a `dek_name`
is a different power from authorizing cross-app access to a `dek_name` that
already exists.

## Timestamps on `app_registrations` and `app_decrypt_grants` — implemented

Added via `V5__add_timestamps_to_access_tables.sql`, closing the gap that
used to exist here (neither table had any timestamp column at all —
confirmed against `V1__initial_schema.sql` before this was added):

- **`app_registrations.created_at` / `updated_at`** — `AppRegistration`
  sets `createdAt` in its constructor and bumps `updatedAt` in both
  `setActive` and `setAllowedScopes`. Not yet exposed via an API response
  (no `GET /admin/apps` list endpoint exists — see the gap noted below),
  but queryable directly, which is what `RUNBOOK.md`'s break-glass
  diagnosis actually needs ("was this row recently changed?").
- **`app_grants.created_at` / `app_dek_grants.created_at`** — set in
  `AppGrant`'s / `AppDekGrant`'s constructor, and exposed via
  `GET /admin/grants` / `GET /admin/dek-grants` and the response to
  `POST /admin/grants` / `POST /admin/dek-grants` (`GrantResponse.createdAt`
  / `DekGrantResponse.createdAt`). This is the field a periodic access
  review ("show every grant older than 90 days") queries directly, instead
  of searching Splunk's `grant_added`/`dek_grant_added` events against their
  own retention window. No `updated_at` on either table — grants are
  add/remove only, never mutated in place. (These two tables replaced the
  earlier decrypt-only, coarse-only `app_decrypt_grants` — see
  `AUTHORIZATION.md` §1d.)

Both columns are nullable with no backfill (same pattern as
`V2__add_fingerprint_to_edek_records.sql`): rows from before this migration
simply have `NULL` timestamps going forward.

## The gap: no endpoint creates a new app_registration

Notice what's missing from the table above: there is no `POST /admin/apps`
to *create* a new app_id's row in the first place. `/admin/apps/status` only
toggles `active` on a row that already exists. Onboarding a brand-new
calling app has to happen out-of-band — see `APP_ONBOARDING.md` for the
concrete procedure (a versioned migration, not a live API call).

This is arguably correct on purpose — creating a new app_registration is a
trust decision (what scopes does this app get?) that deserves a
version-controlled, reviewed change, not a live mutable API call a
compromised ops-admin token could abuse to silently mint a new
fully-privileged app. Keep it this way rather than "fixing" it by adding a
create endpoint, unless there's a strong operational reason to automate
onboarding at higher volume than manual migrations can support.

## A new environment: setting up the first admin

Every admin endpoint needs a caller that hsm-core already knows: its scopes
come from its own `app_registrations` row (`allowed_scopes`, read by
`AppRegistryService.getScopes`), and no migration creates an admin app. So in a
new environment one database write comes before any admin call. After that,
keys and grants go through the API.

**1. Insert the admin's row**, once per environment. Whether it needs a key
depends on how the admin signs in:

| The admin signs in with | Its row needs | A key or fingerprint in the row? |
|---|---|---|
| **An Entra ID token** (recommended) | `app_id`, `allowed_scopes`, `active` | **None.** The signature is checked against Entra's keys (`JWT_JWKS_URL` or `JWT_PUBLIC_KEY_PEM`), the token's `aud` must be in `JWT_AUDIENCE` and its `iss` in `JWT_ISSUER` |
| A self-signed JWT | The same, plus its public key | **Yes:** `signing_public_key_pem`, or `public_key_pem` for one keypair |
| mTLS | The same, plus its certificate's fingerprint | **Yes:** `mtls_cert_fingerprint` (SHA-256, hex) |
| `DEMO_MODE=true` | Nothing (`demo-token-ops-admin`) | Demo only, never a real environment |

- The `app_id` must equal the token's `app_id` claim, or its `appid` (the
  Entra client ID) if it has none, and the `X-App-ID` header must equal it too;
  otherwise hsm-core answers 403 (`JwtAppIdAuthenticationFilter`).
- Give the admin only the admin scopes it needs. `provision_app_keys` is the one
  for keys; `manage_apps`, `grant`, `manage_classifications` and
  `manage_kek_registry` are separate.

With an Entra ID admin:

```sql
INSERT INTO ${access_schema}.app_registrations (app_id, allowed_scopes, description, active, created_at, updated_at)
VALUES ('<the admin token''s app_id or appid>', 'provision_app_keys,manage_apps,grant',
        'Bootstrap admin for <environment>; owner: <team, contact>', TRUE, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);
```

With a self-signed admin, add `signing_public_key_pem` (the public half of the
admin's signing key, `openssl pkey -in <key> -pubout`) to the same insert. With
mTLS, add `mtls_cert_fingerprint`.

As with any onboarding, make this a reviewed change (`APP_ONBOARDING.md`): a
Flyway migration if the admin's `app_id` is the same in every environment, or a
one-off script recorded in the environment's change ticket if it isn't (an Entra
client ID usually differs per environment).

**2. Insert each other app's row** (`APP_ONBOARDING.md` step 1), with no keys:
leave `public_key_pem`, `signing_public_key_pem` and `mtls_cert_fingerprint` out.
hsm-core treats an empty string in these columns the same as NULL.

**3. Set each app's keys through the API**, signed in as the admin:
`POST /admin/apps/keys` (below) and, for mTLS, `POST /admin/apps/mtls-cert`.
These check each key, write an audit event and clear the cached key, so no key
is ever inserted by hand after step 1.

- The cache is cleared only on the pod that handled the call. If the app had
  already called another pod with an older key, restart hsm-core's pods.
- A new row inserted in steps 1 and 2 is seen at once. But a change in SQL to a
  row a pod has already read (its scopes or a key) isn't seen by that pod until
  it restarts: these caches don't expire.

**Check:** a call to `POST /admin/apps/keys` as the admin should return 200, or
404 for an `app_id` with no row. A 401 means the admin's token was rejected:
for Entra ID, check `JWT_ISSUER`, `JWT_AUDIENCE` and `JWT_JWKS_URL`. A 403 means
the `app_id` and `X-App-ID` don't match, or the row lacks `provision_app_keys`.

## Prefer the admin API over direct SQL for security-relevant changes

Direct SQL against `app_registrations`/`app_grants`/`app_dek_grants` is sometimes
unavoidable — see `RUNBOOK.md`'s total-lockout section, the one case where
the API itself is what's broken, so the DB is the only path left. Outside
that case, don't reach for it as a shortcut for something an admin endpoint
can already do, even when it feels like "just a data change." Two real,
non-cosmetic reasons:

- **Cache staleness.** `AppRegistryService` caches scopes for performance;
  the existing admin endpoints (`/admin/apps/status`, `/admin/grants`)
  invalidate that cache on write, so a change takes effect immediately. A
  raw SQL `UPDATE` bypasses that invalidation entirely — the row is correct
  in the database, but each pod that already read it keeps honoring the old
  value until that pod restarts (these caches are plain maps with no expiry). That's the opposite of what you want for
  anything time-sensitive, like cutting off access right after an incident
  or the moment an onboarding/bulk window closes.
- **No audit trail.** Every admin endpoint fires an audit event
  (`app_status_changed`, `grant_added`, `grant_removed`, ...) recording who
  changed what and when. A raw SQL statement leaves no equivalent record
  inside this service — only whatever your DB's own query log happens to
  capture, if anything.

This is exactly why the still-missing scope-revocation capability discussed
in `BULK_OPERATIONS.md` (revoking `dek_issue`/`dek_unwrap` once a Tier-3
onboarding/de-boarding window closes) should be built as an admin endpoint
when Tier 3 is approved, not operated as an ad hoc SQL step — even though
it would be a trivially easy `UPDATE` to write by hand.

## Schema migrations — `FLYWAY_MODE`

The SQL in `hsm-core-service/src/main/resources/db/migration` always ships in the
jar. Whether hsm-core applies it at startup is a setting, not a build choice:

| `FLYWAY_MODE` | At startup | Use for |
|---|---|---|
| `migrate` (code default) | Applies pending migrations | Local runs; any database hsm-core may change itself |
| `validate` | Applies nothing; fails startup if the database's Flyway history doesn't match the jar | Postgres where the DBAs apply the SQL **with Flyway** (CLI or a job), so `flyway_schema_history` exists |
| `off` (Helm default) | Applies and checks nothing | Postgres where the DBAs apply the SQL themselves |

- Demo mode always migrates its H2 store (`application-demo.yml`), whatever
  `FLYWAY_MODE` says, and so do the tests.
- Don't empty `db/migration` for a Postgres build. That produced a different jar per
  environment and left the tests without a schema.
- `db/migration-demo` is demo-only and is never applied outside demo mode.
- Any other value fails startup.

For a release with a new `V*.sql`, the DBAs apply it before deploying. With the
Flyway CLI (same image tag as in `RUNBOOK.md`; `ACCESS_SCHEMA` holds the history):

```bash
cd java/hsm-core-service/src/main/resources/db/migration
docker run --rm -v "$PWD":/flyway/sql:ro flyway/flyway:12.4.0 \
  -url='jdbc:postgresql://<host>:5432/<database>?sslmode=require' \
  -user='<db user>' -password="$DATABASE_PASSWORD" \
  -schemas='<ACCESS_SCHEMA>' \
  -placeholders.crypto_schema='<CRYPTO_SCHEMA>' -placeholders.access_schema='<ACCESS_SCHEMA>' \
  -locations=filesystem:/flyway/sql \
  info migrate
```

Applying the files by hand instead works too, with `${crypto_schema}` and
`${access_schema}` replaced; then keep `FLYWAY_MODE=off`, since there is no history
for `validate` to read.

## How to actually run these day-to-day

Right now: hand-crafted HTTP calls (curl, Postman, an internal API client)
using an ops-admin-scoped token. Functional, but:

- No input validation beyond what the API itself does (e.g., nothing stops
  a typo'd `owner_app_id` from silently granting access to a nonexistent
  app — it'll just never match any real decrypt).
- No approval workflow — granting cross-app decrypt access is exactly the
  kind of change that should have a second set of eyes before it takes
  effect, and today nothing enforces that beyond human discipline.
- No visibility beyond tailing the audit log (`grant_added`,
  `grant_removed`, `app_status_changed` events) — there's no "list of
  pending/recent admin actions" view.

**Recommended, in order of effort:**

1. **A thin internal CLI** wrapping these three endpoints with input
   validation and a confirmation prompt before any mutating call. Cheap,
   removes the "hand-typed curl JSON" failure mode, no architecture change.
2. **Route grant changes through your existing access-request/ticketing
   system** (ServiceNow, Jira, whatever your org already uses for access
   requests) rather than a bearer token someone has sitting in a terminal.
   The API call becomes the *automated fulfillment step* of an approved
   ticket, not something anyone with an ops-admin token can fire directly.
3. **A real admin UI**, internal-network-only (VPN/private ingress, not the
   same public surface as the demo UI), if operation volume ever justifies
   building one. Not justified today given how infrequent these operations
   likely are — reassess if that changes.

### Example calls (reference)

```bash
# Deactivate an app (incident response)
curl -X POST "$BASE/admin/apps/status" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id": "compromised-app", "active": false}'

# Add a coarse cross-app grant -- scope is required, no default (see AUTHORIZATION.md #1d)
curl -X POST "$BASE/admin/grants" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"grantee_app_id": "reporting-app", "owner_app_id": "payments-svc", "scope": "decrypt"}'

# List all coarse grants
curl "$BASE/admin/grants" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin"

# Add a fine-grained grant, scoped to one dek_name only
curl -X POST "$BASE/admin/dek-grants" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"grantee_app_id": "reporting-app", "owner_app_id": "payments-svc", "dek_name": "customers.ssn", "scope": "decrypt"}'

# List all fine-grained grants
curl "$BASE/admin/dek-grants" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin"

# Look up who owns an EDEK, to resolve a cross-app decrypt denial
curl "$BASE/admin/edek/32dacf35-6fe7-45cb-b120-8d24bbe821b7" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin"

# Approve an app to use a data_classification (see the phased-rollout note above)
curl -X POST "$BASE/admin/apps/classifications" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id": "payments-svc", "data_classification": "pii"}'

# List all classification approvals
curl "$BASE/admin/apps/classifications" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin"

# Reserve a dek_name for an app (see the phased-rollout note above)
curl -X POST "$BASE/admin/kek-registry" \
  -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin" \
  -H "Content-Type: application/json" \
  -d '{"app_id": "payments-svc", "dek_name": "customers.ssn", "kek_name": "hsm-master-kek"}'

# List all kek_registry entries
curl "$BASE/admin/kek-registry" -H "Authorization: Bearer $OPS_ADMIN_TOKEN" -H "X-App-ID: ops-admin"
```
