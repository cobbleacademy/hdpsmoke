# Operational Runbook

Incident response procedures. Where a fact depends on your specific Azure
subscription, on-call structure, or SLA commitments, it's marked `TODO` —
fill in before treating this as a real on-call document, not after.

## Total lockout: no app_id can authenticate or decrypt anything

**There is currently no break-glass path around this.** Read this section
before an incident, not during one — knowing that up front changes how you
triage.

### Diagnose which layer is broken

Every app failing the same way points at one shared layer, not a
per-app problem. Check in this order:

1. **JWT validation** — is `GET /admin/health` reachable at all (it's
   public, no auth)? If yes, the app is up; the problem is auth-specific.
   Check `JWT_JWKS_URL`/`JWT_ISSUER`/`JWT_AUDIENCE` config and whether the
   JWKS endpoint itself is reachable from the pod. A single bad token
   produces `invalid_token: ...` in the audit log for that app only; *every*
   app failing the same way in the same window means the JWKS/issuer
   config itself is broken, not any individual app's credentials.
2. **`app_registrations` table** — query it directly
   (`SELECT app_id, active FROM ${access_schema}.app_registrations`). If
   rows are missing or all `active=false`, every app gets
   `unknown_or_inactive_app`.
3. **`hsm.security.access-rules`** — if a recent config/Helm-values change
   touched this, check whether a rule's `authorities` list was accidentally
   left empty or misspelled — `SecurityConfig` denies by default for
   anything that doesn't match a caller's actual authority strings exactly.

### Recovery paths per cause

| Cause | Fix | Requires |
|---|---|---|
| JWKS/issuer misconfigured | Config fix + redeploy | Access to Helm values / ConfigMap, a deploy pipeline |
| JWKS endpoint itself down (IdP outage) | Wait it out, or see "reduce exposure" below | Nothing you control directly |
| `app_registrations` wiped/corrupted | Restore from DB backup (see `DISASTER_RECOVERY.md`), or re-run the onboarding migrations for known apps | DB restore access |
| `hsm.security.access-rules` misconfigured | Config fix + redeploy | Same as JWKS fix |

Notice the chicken-and-egg problem: fixing `app_registrations` via
`/admin/apps/status` requires an authenticated ops-admin call — which is
exactly what's broken if this *is* the lockout. In that specific case, the
DB fix has to happen directly against the database, not through the API.

### Reduce how often you'd ever need this

- Cache the JWKS response locally with a generous grace TTL so a transient
  IdP blip doesn't cause instant total lockout (`RsaJwtValidator` currently
  re-fetches on a fixed schedule — confirm the TTL is generous enough for
  your IdP's actual reliability, or extend it).
- Treat `app_registrations` and `hsm_access` as Tier-0 backup targets (see
  `DISASTER_RECOVERY.md`) so "wiped" is a fast restore, not a real incident.
- `TODO`: decide whether a genuine break-glass tool is worth building — an
  out-of-band CLI, run by a human with direct Azure RBAC on the HSM and DB,
  entirely outside this service's HTTP API, with dual-control approval
  (e.g. Azure PIM just-in-time) and audit logging to a store independent of
  this service's own DB. This is a real design decision needing security
  sign-off on scope before building, not something to build unilaterally —
  a break-glass tool is itself a high-value attack target.

## KEK expired, expiring or disabled

Full background, setup and alerting: [`KEK_LIFECYCLE.md`](KEK_LIFECYCLE.md).

**Symptoms:**

- Encrypts and `/dek/issue` fail while decrypts still work.
- `/admin/health` shows `status=degraded`; `/admin/health/details` (rotate scope)
  shows `kek_ok=false`.
- Logs show `kek_expiry_check … state=expired|disabled|not_yet_valid`,
  `kek_rotation_target_unusable` or `kek_rotation_job_skipped_keks`.
- `kek_expiry_check … state=expiring` is the early warning, with days left.

**Fix:**

1. Run `az keyvault key rotate --vault-name <vault> --name <kek>` (`--hsm-name`
   for Managed HSM), or extend the current version with
   `az keyvault key set-attributes … --expires <date>`.
2. Encrypts recover at once. No restart is needed, because wraps use the
   latest version.
3. Run `POST /admin/rotate-kek?kekName=<kek>` to move existing rows onto the
   new version.
4. Health details turn `kek_ok=true` within `KEK_EXPIRY_CACHE_TTL_SECONDS` (900s).

**If the version was disabled**, decrypts of rows on it fail too. Re-enable it
with `az keyvault key set-attributes … --version <v> --enabled true`. Only
disable a version after
`SELECT kek_version, rotation_status, count(*) FROM hsm_crypto.edek_records WHERE kek_name = '<kek>' GROUP BY 1, 2`
shows no rows on it. `ROTATED` rows count.

## KEK rotation stuck or partially completed

`RotationService.rotateKek` pages through stale records
(`PAGE_SIZE`-sized batches) and re-wraps each under the new KEK version.

How a KEK rotation happens end to end:

1. **Key Vault creates the new key version.** hsm-core never does: use the
   key's rotation policy, `az keyvault key rotate`, or "New version" in the
   portal. Keep older versions **enabled** until step 2 has finished, because
   rows on them are unwrapped with them.
2. **hsm-core re-wraps every current EDEK** under the latest version: the
   `KekRotationScheduler` (`KEK_ROTATION_CRON`, default `0 2 1 * *`) or
   `POST /admin/rotate-kek[?kekName=…]`. No pod restart is needed between 1
   and 2: wraps always go to Key Vault without a pinned version, and each row
   records the version Key Vault reports it actually used.

To check a rotation:

- Logs: `kek_rotation_scheduler_started` at startup, then
  `kek_rotation_started kek_name=… new_kek_version=…` and
  `kek_rotation_job_completed records=N` (or `…_skipped` / `…_failed`).
- Audit: `kek_rotation_completed` with `new_kek_version`, `records_rotated`,
  `triggered_by`.
- DB, one version per `kek_name` after a full run:
  `SELECT kek_name, kek_version, count(*), max(rotated_at) FROM hsm_crypto.edek_records WHERE rotation_status = 'current' GROUP BY 1, 2;`
  compared with `az keyvault key show --vault-name <vault> -n <kek> --query key.kid`.
- A run that fails with `wrapped under version X while this rotation targets Y
  (rotated again mid-run?)` means the KEK got another new version during the
  run. Rows already done are correct; re-run and it finishes on the newest
  version.
- **Builds before this fix** pinned the KEK version per pod and labelled
  re-wrapped rows with the new version. A rotation run on a pod that had been
  up since before the Key Vault rotation could leave rows labelled with a
  version that cannot unwrap them (decrypt/unwrap fails for those rows only).
  If a Key Vault rotation and a rotation run ever happened without a pod
  restart in between, check for such failures before retiring old versions.

- Check `records_queued` in the response / `kek_rotation_completed` audit
  event against the actual count of records still on the old
  `kek_version` (`SELECT count(*) FROM edek_records WHERE kek_version != '<new>' AND rotation_status = 'current'`).
- Rotation is safe to re-run — it only re-wraps records not already on the
  current version, so a second `POST /admin/rotate-kek` call after a
  partial failure picks up exactly where the first left off, it does not
  double-rotate already-current records.
- If it's failing entirely (not just partial), check Managed HSM
  reachability/throttling first — re-wrap is HSM-call-heavy for a large
  batch.
- `POST /admin/rotate-kek` (or `rekey-kek`, `rekey-kek/revert`) returning
  **409** means another rotation is still running — scheduled or manual, on
  any pod. Wait for its `kek_rotation_completed` / `kek_rekey_completed` /
  `kek_rekey_reverted` audit event and retry. See "Rotation jobs: one runner
  across all pods" below.

## Database schemas (hsm_crypto / hsm_access)

hsm-core-service (and hsm-bulk-service, the same image) keeps its tables in two
Postgres schemas, set by the chart's `config.cryptoSchema` / `config.accessSchema`
(`CRYPTO_SCHEMA` / `ACCESS_SCHEMA`):

| Schema | Tables |
|---|---|
| `hsm_crypto` | `edek_records`, `kek_registry` |
| `hsm_access` | `app_registrations`, `app_grants`, `app_dek_grants`, `app_classification_grants`, `flyway_schema_history` |

- The app's queries name tables without a schema and rely on the connection's
  `search_path`. Every pooled connection (Flyway's too) runs
  `SET search_path TO <crypto>, <access>` (`spring.datasource.hikari.connection-init-sql`),
  so the DB role's own default `search_path` doesn't matter. Builds before this setting
  existed failed with `relation "edek_records" does not exist` (or `app_registrations`)
  unless a DBA had run `ALTER ROLE <role> SET search_path = hsm_crypto, hsm_access`;
  that `ALTER ROLE` is also the workaround for such a build.
- Migration V14 used to drop `idx_edek_current_name` by its bare name, so it ran
  only through that search_path. It now names `${crypto_schema}`; see
  [V14 was edited: `flyway repair` once per database](#v14-was-edited-flyway-repair-once-per-database).
- The DB role needs `USAGE` and `CREATE` on both schemas (Flyway creates the tables),
  or ownership of them.
- Neither value may be empty. An empty env var overrides the `public` default and
  breaks both Flyway and the search_path; use `public` for a single-schema database.
- Overriding the search_path statement (`DB_CONNECTION_INIT_SQL`) is only for a
  database where something else already manages it.
- Tests: every database-backed suite also runs as a `TwoSchema*` variant on H2, and
  `TwoSchemaPostgresContainerTest` runs against real Postgres with a role whose
  search_path is the default (skipped without Docker).

## V14 was edited: `flyway repair` once per database

V14 (`V14__add_scoped_grants_and_global_dek_name_ownership.sql`) was changed after it
shipped: its `DROP INDEX` now names the crypto schema. Its SQL effect is the same, but
its checksum changed, and Flyway checks the checksum of every applied migration at
startup.

**Symptom.** A build with the edited V14, against a database that ran the old one,
fails to start:

```
Validate failed: Migrations have failed validation
Migration checksum mismatch for migration version 14
```

**Fix.** Run `flyway repair` once per database (each environment's hsm-core
database: dev, test, prod, tenant A, tenant B), with the new build's migration
files. Repair rewrites the stored V14 checksum and removes failed rows from the
history. It runs no migration and changes no table. Checked on Postgres 16 with
Flyway 12.4.0:

| Database | Before repair | After repair |
|---|---|---|
| Ran the old V14 | new build fails validation | starts; V14 isn't run again |
| Old V14 failed there (no search_path) | Postgres rolled V14 back, so it's not in the history | no repair needed; the new build runs V14 and succeeds |
| New, empty | no repair needed | |

Run it from any machine that reaches the database, with a checkout of the commit
being deployed. Use hsm-core's own database user and the release's `ACCESS_SCHEMA`
(it holds `flyway_schema_history`). The placeholder values don't affect the checksum,
but pass them anyway, as hsm-core does:

```bash
cd java/hsm-core-service/src/main/resources/db/migration
docker run --rm -v "$PWD":/flyway/sql:ro flyway/flyway:12.4.0 \
  -url='jdbc:postgresql://<host>:5432/<database>?sslmode=require' \
  -user='<db user>' -password="$DATABASE_PASSWORD" \
  -schemas='<ACCESS_SCHEMA>' \
  -placeholders.crypto_schema='<CRYPTO_SCHEMA>' -placeholders.access_schema='<ACCESS_SCHEMA>' \
  -locations=filesystem:/flyway/sql \
  info repair validate
```

`info` lists what's applied, `repair` realigns V14, and `validate` (the check
hsm-core runs at startup with `FLYWAY_MODE=migrate` or `validate`; `off` skips it)
must then pass. Then deploy (or restart) the new build.
The image tag matches the Flyway version in hsm-core's jar; any Flyway CLI of that
version works the same.

**Order, and running two builds side by side.** Every pod validates at startup.
Before the repair, pods of the new build fail; after it, pods of an older build
(before this change) fail, including a v1 pod restarted or rescheduled during a
[side-by-side rollout](#rolling-out-a-new-hsm-core-service-build-v1v2), and a rollback
to an older tag. So:

1. Repair right before the new build's pods start, and finish the move off older
   tags without restarting their pods, or
2. turn Flyway off in the older release for the overlap: add
   `SPRING_FLYWAY_ENABLED=false` to that release's Secret (the chart loads it with
   `envFrom`), as COMPATIBILITY_CONTRACT.md already asks for one of the two
   releases.

Rolling back to an older tag for good needs the reverse: `repair` again from the
older commit's migration files.

Demo mode (H2) keeps its database in `demo_hsm_h2.*` in the working directory. A
fresh container starts empty and needs nothing; a file kept between runs needs
deleting (it's demo data).

## Rotation jobs: one runner across all pods

Every replica of `hsm-core-service` — and of `hsm-bulk-service`, which is the
same image deployed as a second release against the same database —
registers `KekRotationScheduler` and `NamedDekRotationScheduler`. To stop
every pod sweeping the same rows at the same cron tick, `RotationService`
runs each job under a **Postgres session advisory lock**
(`PostgresAdvisoryJobLock`):

| Lock key | Guards |
|---|---|
| `hsm:kek-wrap:<crypto_schema>` | `rotateKek`, `rekey`, `revertRekey` — scheduled and admin-API runs alike, since all three rewrite the same rows' KEK wrapping |
| `hsm:named-dek-rotation:<crypto_schema>` | `rotateNamedDeks` |

`<crypto_schema>` is `CRYPTO_SCHEMA`, trimmed and lower-cased (e.g.
`hsm:kek-wrap:hsm_crypto_dev`). Each pod logs its names at startup:
`rotation_lock_keys kek_wrap=... named_dek=...`. A Postgres advisory lock is
scoped to the **whole database** — not to a schema or role — so the schema in
the name is what keeps environments that share one database apart (see
"Several environments on one database" below). Releases on the same crypto
schema (hsm-core and hsm-bulk of one environment) share the lock, as they must:
they rewrite the same rows. Builds before this change used `hsm:kek-wrap` /
`hsm:named-dek-rotation` with no schema, shared by everything on the database.

**What to expect per tick:** every pod with the scheduler enabled logs
`*_job_triggered`. Exactly one then logs `*_job_completed` (or
`*_job_failed`); every other pod logs `job_lock_held_elsewhere`, then
`*_skipped reason=already_running` and `*_job_skipped reason=already_running`,
and a `*_skipped` audit event records it. The admin endpoints answer
**409 Conflict** instead of queuing. On an empty database a KEK rotation logs
`kek_rotation_job_completed records=0` with no `kek_rotation_started` line
(there is no KEK in use to sweep).

**Who won?** The skipping pod's `job_lock_held_elsewhere` line names the
session that held the lock at that moment:

```
job_lock_held_elsewhere key=hsm:kek-wrap holder_pid=4242 holder_client_addr=10.1.2.3 holder_user=hsm_app holder_application=PostgreSQL JDBC Driver holder_backend_start=... holder_state=active holder_state_change=... holder_query=SELECT pg_try_advisory_lock(...)
```

- `holder_client_addr` is the winning pod's IP (`kubectl get pods -A -o wide`)
  — another replica, the `hsm-bulk-service` release, or a deployment in a
  different namespace pointed at the same database.
- `holder=released_before_lookup`: the winner had already finished when the
  skipping pod looked (normal for a short run, e.g. an empty database).
- `holder_client_addr=null` / `holder_state=null` with a different
  `holder_user`: the holder is another role and this role lacks
  `pg_read_all_stats`, so Postgres hides those columns; pid and user still show.
- `holder=unknown lookup_error=...`: the lookup itself failed; the skip is
  unaffected.

**Ownership by release:** the `hsm-bulk-service` chart sets
`kekRotationEnabled` / `namedDekRotationEnabled` to `"false"`, so rotation
work stays on the primary release's pods. The lock is the backstop if both
ever have them enabled (including v1/v2 running side by side).

**Requirements:**
- `DATABASE_URL` must be a **direct** Postgres connection (port 5432). A
  transaction-mode PgBouncer would run the unlock on a different server
  session than the lock.
- Append `tcpKeepAlive=true` to `DATABASE_URL`. A pod that crashes drops its
  connection and Postgres frees the lock immediately; a pod that *hangs* with
  its TCP connection still open is only detected through keepalive.

**Is a rotation lock stuck?** If every pod skips on every tick and no pod
logs `*_job_completed` / `*_job_failed` for that job, the holder named in
`job_lock_held_elsewhere` is the session to look at; to check by hand:

```sql
-- pg_locks splits a 64-bit advisory key into classid (high 32 bits) and objid (low 32 bits).
-- Replace hsm_crypto with this environment's CRYPTO_SCHEMA; the schema-less names are pre-upgrade pods.
SELECT k.key, l.pid, a.client_addr, a.application_name, a.state, a.backend_start, a.state_change
FROM pg_locks l
JOIN pg_stat_activity a ON a.pid = l.pid
JOIN (VALUES ('hsm:kek-wrap:hsm_crypto'), ('hsm:named-dek-rotation:hsm_crypto'),
             ('hsm:kek-wrap'), ('hsm:named-dek-rotation')) AS k(key)
  ON l.classid = ((hashtextextended(k.key, 0) >> 32) & 4294967295)::oid
 AND l.objid = (hashtextextended(k.key, 0) & 4294967295)::oid
WHERE l.locktype = 'advisory' AND l.objsubid = 1
  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database());
```

If the holder's pod is genuinely gone or hung, restart that pod; only if that
isn't possible, `SELECT pg_terminate_backend(<pid>)` releases the lock.
Rotation is safe to re-run after an interrupted sweep (see above).

**Deploying a change to `RotationService` or the lock:** old and new pods run
side by side during a rolling update and may not share a lock (old pods with no
lock, or — for the per-schema change — old pods on `hsm:kek-wrap` and new ones on
`hsm:kek-wrap:<schema>`), so a rotation could run twice at once for a few
minutes. Deploy outside the rotation windows (default KEK `0 2 1 * *`,
named-DEK `0 3 * * *`) or set `kekRotationEnabled` / `namedDekRotationEnabled`
to `"false"` for the rollout; upgrade hsm-core and hsm-bulk of one environment
in the same window; don't run rekey/revert by hand mid-rollout.

### Several environments on one database

When dev/test/demo share one Postgres database, each needs its own copy of
everything the services key on:

| What | Per environment |
|---|---|
| Schemas | `hsm_crypto_<env>` / `hsm_access_<env>` via `cryptoSchema` / `accessSchema` in both charts (never empty) |
| DB role | One per environment, `USAGE, CREATE` on its own two schemas only — so a misconfigured pod can't touch another environment's tables |
| Flyway history | Already separate: it lives in `ACCESS_SCHEMA` |
| Rotation locks | Separate from this build on (`hsm:kek-wrap:<crypto_schema>`). Before it, every environment shared `hsm:kek-wrap`, so one environment's run made the others skip (`job_lock_held_elsewhere` names the winner) — stagger the crons on older builds |
| CEK secrets | `cekAlphaSecretName` / `cekBetaSecretName` / `cekCurrentKeySecretName` unique per environment (or a vault per environment) — two cache-key-rotators on the same names overwrite each other's keys |
| Redis | Separate instance, database number or key prefix |
| KEKs | Preferably one per environment; a shared KEK works, but a Key Vault rotation of it then hits every environment |

A database per environment on the same server avoids all of the database rows
above at once (advisory locks are per database) and costs nothing extra on
Azure Flexible Server.

## Named-DEK rotation partially failed

`rotateNamedDeks` rotates each due row in its own transaction. A row that
fails (HSM error, constraint violation, …) is rolled back and **stays
current** — it is retried on the next nightly run — and the sweep carries on
with the remaining rows.

- Per failed row: a `named_dek_rotation_row_failed` audit event (`edek_id`,
  `error_type`) plus an ERROR log line with the full exception.
- Per run: `named_dek_rotation_completed` with `records_rotated`,
  `records_failed`, `candidates` and `status` = `success` /
  `partial_failure` / `aborted`.
- `status=aborted`: 10 rows failed in a row, so the sweep stopped early
  (`named_dek_rotation_aborted` in the logs). That pattern is systemic —
  check Managed HSM reachability/throttling and DB health first. The
  remaining rows are picked up on the next run once the cause is fixed.

## CEK rotation service down

`hsm-cache-key-rotator` rotates the Redis cache-encryption key every
`ROTATION_INTERVAL_HOURS` (default 4h). If it's down:

- **Not an emergency.** Pods hold their current CEK indefinitely with no
  errors — `CekHotReloadScheduler`'s poll loop simply finds nothing changed
  each cycle. Decrypt continues working normally (cache hits and HSM
  fallback both unaffected).
- On recovery, rotation resumes immediately (rotation fires right away on
  service restart, not just on the next scheduled interval) — no manual
  catch-up step needed.
- If you want defense-in-depth restored sooner (shorter exposure window on
  the current CEK) rather than waiting for the service to come back, that's
  the only reason to treat this as urgent — see `CACHING_AND_ROTATION.md`
  for why rotation cadence is a security dial, not a performance one.
- The rotator must only ever run as **one** pod — two would flip the same
  alpha/beta Key Vault slots against each other. The chart pins
  `replicaCount: 1` and uses `strategy: Recreate`, so a deploy stops the old
  pod before starting the new one. Expect a few seconds with no rotator
  during a rollout; that's intended, and harmless per the first bullet.

## Redis (DEK cache) down

- **Not an emergency, and not a backup target.** `RedisDekCache` swallows
  Redis errors and falls through to HSM unwrap on every decrypt
  (`DekCache.get` returns `null` on any exception rather than throwing).
  Expect elevated HSM call volume and latency, not failures.
- If Redis is down long enough that HSM throughput becomes the bottleneck,
  that's a capacity/scaling conversation, not a data-loss one.

## Closing out `dek_issue`/`dek_unwrap` access after a bulk window (once Tier 3 is built)

**Not built yet — see `BULK_OPERATIONS.md`'s Tier 3 proposal.** Documented
ahead of time so the procedure exists the moment the capability does,
rather than being improvised during a real onboarding window.

`dek_issue`/`dek_unwrap` are narrow-window scopes by design — granted for
an app's onboarding or de-boarding migration, never meant to stay standing
afterward (see Tier 3's "What this is NOT": onboarding/de-boarding only,
never steady-state traffic). The moment a bulk window closes:

- **Revoke via the admin endpoint, not direct SQL** — see
  `ADMIN_OPERATIONS.md`'s "Prefer the admin API over direct SQL": a raw
  update leaves the app's cached scopes stale for up to the cache TTL, and
  leaves no audit record of the revocation.
- If `hsm-bulk-service` is deployed per onboarding window (per the
  Development Plan's "on/off is a deployment operation" design), also
  scale it to zero / undeploy once the window closes. This is
  belt-and-suspenders, not a substitute for revoking the scope — an app
  with the scope but no reachable service, and an app with a reachable
  service but no scope, should each independently fail closed.
- Confirm via the audit log (the revocation event) and a direct read of
  `app_registrations.allowed_scopes` that the change actually took effect
  before treating the window as closed.

## Tracing a slow or failing single request (later round)

Every request gets one correlation ID (hsm-chassis-web's `RequestIdFilter`,
configured for hsm-core-service as `X-Correlation-Id` / MDC `correlationId`) —
reused from an incoming `X-Correlation-Id` (or, failing that, `X-Request-Id`)
header if the caller supplied a valid one, otherwise a fresh UUID. It's echoed back on the `X-Correlation-Id` response header and
placed in MDC, so it appears on every plain log line for that request
(`logging.pattern.level` in `application.yml`) without grepping timestamps
across concurrent traffic to reconstruct one request's story.

To trace a specific slow/failing request end to end:

1. Get its correlation ID — from the caller (they received it on the
   response header even if the call failed), or from the audit log entry if
   you only have an `app_id`/`edek_id`/timestamp to start from (the audit
   stream doesn't carry the correlation ID today — cross-reference by
   timestamp/app_id instead).
2. `grep "correlationId=<id>"` the service log. For `/encrypt` and
   `/decrypt`, you'll see, in order:
   - `encrypt_request_received` / the start of `decrypt(...)` — request
     accepted, caller/classification logged.
   - `resolve_dek_started` / `resolve_dek_completed duration_ms=<n>` —
     encrypt only; how long DEK resolution (cache hit, or KEK unwrap on a
     miss) took. Not AOP-covered — `resolveDek` is a private method called
     via self-invocation, which Spring AOP proxies cannot intercept, so
     it's timed manually instead.
   - `component_call_started` / `component_call_completed component=<..>
     method=<..> duration_ms=<n> status=success|error` — one pair per call
     into `PbacClient.check`, `KekClient.wrapDek`/`unwrapDek`, or
     `EdekRecordRepository.save` (`ComponentTimingAspect`). These are the
     four collaborators Spring AOP can actually intercept here: each sits
     behind an interface implemented by a distinct Spring bean, called from
     a *different* bean than the one invoking it — proxy-based AOP only
     sees calls that cross a bean boundary. `DekManager` (a `static`
     utility on a non-bean `final` class) is never covered this way for the
     same underlying reason as `resolveDek` above.
   - `encrypt_request_completed .../..._completed total_duration_ms=<n>` —
     full request wall-clock time.
   - A slow request shows up as a large gap between two adjacent lines,
     pointing at exactly which collaborator (PBAC check, KEK
     wrap/unwrap, EDEK save, or DEK resolution) is the bottleneck, rather
     than only knowing the request overall was slow.
3. For `/encrypt/batch` and `/decrypt/batch`, the same log lines repeat once
   per item, but on `batch-executor-N` threads (see `BatchExecutorConfig` in
   `BULK_OPERATIONS.md`) rather than the original `nio-*-exec-N` request
   thread — the correlation ID is deliberately propagated onto those pooled
   worker threads (`MdcPropagatingCallable`) since MDC is thread-local and
   would otherwise be lost the instant work leaves the original request
   thread, making a batch item's logs impossible to correlate back to its
   parent request.
4. Every `/encrypt` and `/decrypt` response also carries `status`, `code`,
   `message`, and `correlation_id` fields directly in the JSON body (a
   caller doesn't have to read a response header to get the ID back) —
   e.g. `{"status": "success", "code": "ENCRYPT_SUCCESS", "message":
   "Encryption completed successfully", "correlation_id": "..."}` alongside
   `ciphertext`. Note: `ciphertext_token` was the field's original name (see
   the additive-envelope round); a later, explicit follow-up decision
   renamed it to `ciphertext` across the whole system (core, bulk, client,
   demo UI, diagrams) — a deliberate breaking wire change, not additive.
   **Later still (minimal/full split)**: `edek_id`, `owner_app_id`,
   `algorithm`, `encoding` (encrypt only — decrypt's `encoding` stays
   default, it's functionally needed to interpret `plaintext`), and
   `kek_version` are no longer in the response by default — they're gated
   behind the `X-Response-Detail: full` request header (absent/anything
   else = minimal: just `ciphertext`/`plaintext`, `reused`, and the
   envelope fields above). The individual binary fields
   (`iv_b64`/`ciphertext_b64`/`tag_b64`) that used to sit alongside
   `ciphertext` for backward compat with a pre-token contract are gone
   entirely now, not gated — this service never had a real external
   consumer, so there was nothing to stay compatible with. See
   `ResponseViews`/`ResponseDetailBodyAdvice` (`com.hsm.core.web`) for the
   mechanism, and `EncryptResponse`/`DecryptResponse` (`com.hsm.core.dto`)
   for the current full field list and which view each field belongs to.
   The demo UI always sends `X-Response-Detail: full` (its field-breakdown
   panel explains every field it gets back) — a fresh `curl` without that
   header is the fastest way to see what a real caller gets by default.
   Error responses (4xx/5xx) go through a separate, unchanged
   `{"detail": "..."}` shape (`GlobalExceptionHandler`) — the caller can
   already always find the correlation ID for a failed call on the
   `X-Correlation-Id` response header regardless.

### Request ids across file-service, core-service and the Istio gateway

- **One id per request, across both services.** hsm-file-service takes `X-Request-Id`
  (MDC `requestId`) and forwards it on its calls to hsm-core-service (or the bulk
  release) as `X-Correlation-Id`, so core's **log lines** for that call carry the same
  id: `[correlationId=<id>]`, e.g. on `component_call_completed … method=unwrapDek`.
  core's **audit** events (`dek_unwrapped`) do **not** carry a correlation id — match
  them by time/app instead (see step 1 above).
- **Only cache misses reach core.** file-service keeps unwrapped DEKs in memory for
  `dekCache.ttl` (default 15 min, swept every 60 s). The first download of a file calls
  `/dek/unwrap` and shows up in core with that request's id; later downloads within the
  TTL are served from the cache and make **no** call to core — so there is no core log
  line for their ids. Don't shorten the TTL for tracing: it is the revocation lag and
  the HSM-call/latency dial. file-service's own log and audit line has every
  request's `request_id`.
- **Blank `[correlationId=]` on core lines is normal outside requests:** the CEK poll,
  rotation jobs, Azure SDK and Splunk-batcher threads aren't serving a request.
- **The Istio ingress gateway replaces external request ids.** Envoy treats requests
  arriving from outside the mesh as untrusted: it drops any incoming `x-request-id`
  and generates its own UUID before the request reaches file-service. A caller who
  sends `X-Request-Id: my-id` through the gateway gets back `x-request-id: <uuid>`,
  and that UUID — not `my-id` — is what file-service and core log. This is Envoy's
  default, not a service bug. (Verified 2026-10-12.)
  - **To trace a gateway request:** use the `x-request-id` the response returned and
    grep that in file-service and core.
  - **To test with your own id:** call from inside the mesh as the BFF identity (e.g.
    a temporary pod with the BFF's ServiceAccount and the sidecar injected). Inside
    the mesh Envoy keeps the caller's id; real BFF → file-service traffic is in-mesh.
  - **Keeping external ids** needs `preserve_external_request_id: true` on the
    gateway (an EnvoyFilter on the gateway's HTTP connection manager). It affects
    **every** service behind that gateway — a gateway-owner decision, tracked as
    GW-1 in [`ACTION_ITEMS.md`](ACTION_ITEMS.md).
- **`X-End-User` is caller-supplied, audit only.** Envoy passes it through unchanged,
  and file-service records whatever value arrives in its audit line (`end_user`). It
  is never used for authorization, by design — but the audit value is only as
  trustworthy as whoever set it. From the BFF (the only intended caller) that's fine;
  if outside callers can reach `/files/…` through the external gateway, they can put
  any name there. Tracked as SEC-1 in [`ACTION_ITEMS.md`](ACTION_ITEMS.md).

### Audit events: correlation and Splunk HEC delivery

- Every hsm-core-service audit event carries `service` (which release emitted it) and,
  inside a request, `request_id` (that request's correlation id); file-service's
  `file_access` carries `request_id`, `service` and `host`. To follow a file download
  into core's audit trail: take file-service's `request_id` and search core's audit
  events for the same `request_id` (only DEK-cache misses produce a core record).
- Direct Splunk HEC delivery is best-effort; stdout (`audit.json`) is always the
  complete record. hsm-core-service turns it on with `SPLUNK_ENABLED` (off everywhere as
  of 2026-10-12); hsm-file-service, now on the same hsm-chassis-audit implementation,
  with `hsm.chassis.audit.hec.*` (off). If enabled:
  - `splunk_hec_events_dropped count=… max_queue_size=…` — the in-memory queue hit its
    bound (`SPLUNK_MAX_QUEUE_SIZE`, default 10000) and the oldest events were dropped
    from HEC delivery (still on stdout). Usually Splunk unreachable or too slow.
  - `splunk_hec_delivery_failed …` — a batch failed and is retried next flush.
  - `splunk_hec_shutdown_undelivered count=…` — events still queued when the
    shutdown budget (`SPLUNK_SHUTDOWN_FLUSH_SECONDS`, default 10) ran out.

### Application log format: text or JSON (OBS-1)

core/bulk, file-service and the cache-key-rotator take their logging from the chassis
(`hsm-chassis-core`). Each chart has one value:

```yaml
logging:
  format: text    # text (default) | json  -> HSM_LOG_FORMAT
```

- `text`: Spring Boot's default line, the same as before the chassis
  (`… INFO [correlationId=…] 1 --- [hsm-core-service] [thread] logger : message`).
- `json`: one JSON object per line, field names aligned with the audit lines:
  `timestamp`, `message` (same text as before), `logger`, `thread`, `level`,
  `request_id` (core/bulk's correlation id, file-service's request id), `service`,
  `host` (pod name), and `stack_trace` (whole trace in one event, max 4000 chars).
  No banner, nothing else on stdout.
- The audit lines (`{"event":…}`) are identical in both formats.
- Switch one release at a time: change the value, `helm upgrade`, pods restart. No rebuild.
  Roll back by setting `text` again. Quick test without Helm:
  `kubectl set env deploy/<name> -n <ns> HSM_LOG_FORMAT=json` (restarts the pods; the next
  `helm upgrade` resets it).
- Before turning `json` on, check the Splunk questions Q1–Q4 in
  `OBS-1_LOGGING_EVALUATION.md` (searches/alerts on the text layout, sourcetype JSON
  extraction, event time, truncation).
- Check after the switch: `kubectl logs <pod> | head` shows only `{…}` lines; in Splunk
  `request_id="<id>"` returns the request's application and audit lines together.
- An unknown value logs `logging_format_invalid value=…` at startup and stays on `text`.

## HTTP client and Netty stack (all Java services)

**Current setup:**
- **Azure SDK:** every module that uses it (core, hsm-cache-key-rotator, crypto-client,
  file-store, and through them bulk-client, file-service and the Spark adapter)
  uses the **JDK HTTP client** (`azure-core-http-jdk-httpclient`).
  `azure-core-http-netty` is excluded from every `com.azure` dependency, which
  keeps reactor-netty off the classpath entirely.
- **Netty:** present only where Lettuce needs it (core's Redis DEK cache,
  hsm-cache-key-rotator's Redis operations), at the single version the parent pom's
  `netty-bom` import sets (4.2.x).

| Symptom | Cause | Action |
|---|---|---|
| `NoClassDefFoundError: io/netty/channel/MultiThreadIoEventLoopGroup` on the first Key Vault, Entra ID, Storage or Redis call | Mixed Netty lines on the classpath: something built for Netty 4.2 (reactor-netty 1.3, Lettuce 7) running on Netty 4.1. This was the state of every service until the Netty 4.2 / JDK-HttpClient change. | Check that the parent pom's `netty-bom` is the 4.2 line and that no module re-added `azure-core-http-netty` |

**Guard:** `HttpStackTest` in core, hsm-cache-key-rotator, crypto-client and file-store
fails the build if any of these break:
- the Azure SDK's default client is the JDK one;
- a real call through it links and fails only to connect;
- reactor-netty and `azure-core-http-netty` are absent;
- core and hsm-cache-key-rotator only: Lettuce links, and exactly one Netty version is
  present.

**Bumping Netty for a CVE:** change the `netty-bom` version in `java/pom.xml`
only, never a single Netty artifact.

## Rolling out a new hsm-core-service build (v1/v2)

> "v1/v2" here means two **builds** (releases) of the service running side by side.
> That is unrelated to the **API versions** `/api/sensec/hsm/v1` and `/v2`, which one build
> serves together; see [`API_VERSIONS.md`](API_VERSIONS.md).

For a build that changes core-service internals but no contract -- e.g. the chassis
adoption (Phase 7): crypto, FIPS, locking and the correlation-id filter moved to
shared libraries; API shapes, token/EDEK/cache formats and lock keys unchanged.
Old (v1) and new (v2) can run side by side against the same database, Key Vault and
Redis, because everything they share is pinned (COMPATIBILITY_CONTRACT.md).

**What makes side-by-side safe:**
- **Rotation jobs:** v1 and v2 use the same advisory-lock keys (`hsm:kek-wrap`,
  `hsm:named-dek-rotation`), so only one pod of either version runs a sweep.
- **Schema:** the build adds no Flyway migration, so v2's startup Flyway run is a
  no-op validation. (Except across the V14 edit: a build with the edited V14 and
  one without it can't both validate against the same database; see
  [V14 was edited](#v14-was-edited-flyway-repair-once-per-database).) (A build that *does* add one needs the add-only rule and a single
  migrating release -- not this procedure.)
- **Data:** tokens, EDEKs and cache entries written by either version are read by
  the other -- pinned by the shared test vectors.

**Procedure** (core first; repeat for the bulk release with its own values):
1. Note the current image tag (rollback point).
2. Install v2 as a **second release** of the same chart (e.g. `hsm-core-service-next`;
   "v2" is only a release label -- the API path stays `/api/sensec/hsm/v1`), with the
   same values file as v1 plus this overlay:
   ```yaml
   image:
     tag: "<new tag>"
   config:
     splunkSource: "hsm-core-service-next"   # tell v1 and v2 apart in Splunk
   serviceAccount:
     create: false                           # REQUIRED: reuse v1's ServiceAccount --
     name: "<v1 ServiceAccount name>"        # Azure Workload Identity trusts that name only
   ```
   Without the `serviceAccount` override the chart creates a new ServiceAccount named
   after the release, which Entra ID has no federated credential for: every Key Vault
   / Managed HSM call from v2 would fail. The release gets its own Service, ConfigMaps,
   HPA, PDB and NetworkPolicy (same rules as v1). Callers keep their URL; your Istio
   VirtualService for that host splits traffic between the v1 and v2 Services.
3. Check v2 pods before any traffic: first log line `Picked up JDK_JAVA_OPTIONS: …
   approved_only=true`; `bc_fips_native … approved_only=true`; no `FIPS check failed`;
   `job_lock_mode=postgres_advisory`.
4. Shift traffic with your Istio VirtualService weights (v1/v2 Services):
   0 → 5% → 25% → 50% → 100%, watching at each step: 4xx/5xx rate, decrypt latency,
   `NoSuchAlgorithm`/`FIPS` errors, and that `correlation_id`s look normal. Optional
   before 5%: **mirror** only `/decrypt`, `/decrypt/batch` and `/dek/unwrap` to v2 --
   never `/encrypt`, `/dek/issue` or admin calls (they write rows).
5. At 100% for the agreed period (suggested 2 weeks with no errors), upgrade the
   original release to the new tag and remove v2 -- or keep v2 and retire v1.
6. **Rollback at any step:** set the weight back to v1 (seconds). v1 keeps running
   throughout; nothing it relies on changed.

**Expected, intended differences in v2:** an incoming `X-Correlation-Id` with
characters outside `[A-Za-z0-9._:-]` (or > 128 chars) is replaced by a UUID instead of
being echoed; a caller sending only `X-Request-Id` gets that id adopted as the
correlation id.

## BC-FIPS approved-only mode (all Java services)

BC-FIPS's approved-only mode must hold on **every thread**, not just the one that
registered the provider. `CryptoServicesRegistrar.setApprovedOnlyMode(true)` — what
every service's `FipsBootstrap` used to rely on — only affects the calling thread:
request threads, schedulers and Spark tasks stayed in general mode and could use
non-approved algorithms. JVM-wide mode comes only from the system property
`org.bouncycastle.fips.approved_only=true`, read once when BC-FIPS initializes.

- **On the chassis** (`hsm-crypto-core` users: cache-key-rotator, file-service,
  bulk-client, Spark adapter): `FipsBootstrap.register()` sets the property before
  BC-FIPS initializes. Spring services on `hsm-chassis-core` verify it from a fresh
  thread at startup and **refuse to start** if it isn't in effect; the
  `bc_fips_native … approved_only=` line and the `fips` health component report the
  JVM-wide value.
- **If a service refuses to start** with `FIPS check failed: BC-FIPS is not in
  approved-only mode JVM-wide`: something initialized BC-FIPS before the property was
  set. Add `-Dorg.bouncycastle.fips.approved_only=true` to the JVM options (e.g.
  `JDK_JAVA_OPTIONS`), which guarantees it regardless of class-loading order.
- **hsm-core-service / hsm-bulk-service** are on the chassis too (Phase 7), so they
  also log `bc_fips_native … approved_only=` and refuse to start if it isn't
  JVM-wide. Their charts additionally pass the JVM flag: `bcFips.approvedOnly: true`
  (default) adds `-Dorg.bouncycastle.fips.approved_only=true` to `JDK_JAVA_OPTIONS`
  (first log line: `NOTE: Picked up JDK_JAVA_OPTIONS: …`). Keep it on: it guarantees
  the mode regardless of class-loading order, and it is what protected a pre-chassis
  image. `--set bcFips.approvedOnly=false` removes it.

## Spark adapter: FIPS flag and redeploying the jar

**Open item** -- tracked as SPARK-1 / SPARK-2 in [`ACTION_ITEMS.md`](ACTION_ITEMS.md).

`hsm-spark-adapter-1.0.0.jar` is a **shaded jar**: at build time Maven copies
`hsm-crypto-client` (and, since Phase 4, `hsm-crypto-core`) *into* it, and a cluster
runs only what is inside that file. Library changes in this repository reach a
cluster only when the jar is rebuilt and redeployed. A jar built before the chassis
work keeps working -- the token, transport and cache formats are unchanged and pinned
by the test vectors -- but it lacks the JVM-wide FIPS fix: **approved-only mode holds
only on the thread that registered BC-FIPS, not on executor task threads** (see
"BC-FIPS approved-only mode" above).

Not to be confused with the Python Databricks UDF (`hsm-databricks-udf`), which needs
none of this.

### Option 1 -- FIPS flag only, no rebuild (SPARK-1)

Closes the FIPS gap even with the old jar.

1. Add to the driver and executor JVM options:
   ```
   spark.driver.extraJavaOptions    -Dorg.bouncycastle.fips.approved_only=true
   spark.executor.extraJavaOptions  -Dorg.bouncycastle.fips.approved_only=true
   ```
   - `spark-submit` / `spark-defaults.conf`: the two lines above.
   - Databricks: Cluster → Edit → Advanced options → Spark → Spark config.
   - **If a key already has a value, append the flag after a space -- don't replace it**,
     e.g. `-Dsome.existing=x -Dorg.bouncycastle.fips.approved_only=true`.
2. Restart the cluster (or resubmit the job) -- JVM options apply to new JVMs only.
3. Verify (Scala notebook cell or `spark-shell`):
   ```scala
   spark.range(8).repartition(8).mapPartitions(_ =>
     Iterator(System.getProperty("org.bouncycastle.fips.approved_only"))).collect()
   // expect: every element "true"
   ```
   Then one `hsm_encrypt` → `hsm_decrypt` round trip, and `hsm_decrypt` on an
   existing (pre-change) value.
4. Rollback: remove the flag, restart.

### Option 2 -- rebuild and redeploy the jar (SPARK-2)

Brings the cluster onto the shared `hsm-crypto-core` code. Keep the Option 1 flag.

1. Build from `main`:
   ```bash
   cd java && mvn -B -pl hsm-spark-adapter -am package -DskipTests
   cp hsm-spark-adapter/target/hsm-spark-adapter-1.0.0.jar \
      hsm-spark-adapter-1.0.0-$(git rev-parse --short HEAD).jar
   ```
   The version is still `1.0.0`: the commit suffix gives the new file a distinct name.
2. Upload it **next to** the old jar, wherever you keep it today (DBFS / Volume /
   workspace files, HDFS / S3 / ADLS, or the container image). **Don't overwrite the old
   jar** -- it is the rollback, and managed platforms cache libraries by path, so an
   overwrite in place may not even take effect.
3. Point the cluster at the new file -- change only the adapter path:
   ```
   spark.jars  <path>/hsm-spark-adapter-1.0.0-<sha>.jar,<path>/bc-fips-2.1.1.jar
   ```
   - Databricks: Cluster → Libraries: install the new jar, uninstall the old one.
   - **`bc-fips-2.1.1.jar` stays exactly as it is, as its own separate jar** -- BC-FIPS
     checks its own integrity and fails (`Module checksum failed`) if bundled.
   - Unchanged: `spark.sql.extensions=com.hsm.spark.HsmUdfExtension`, every `spark.hsm.*`
     setting, and the Option 1 flag.
4. Restart the cluster (or resubmit the job).
5. Verify:
   ```scala
   Class.forName("com.hsm.crypto.FipsBootstrap")             // throws on the OLD jar, succeeds on the new one
   com.hsm.crypto.FipsBootstrap.isApprovedOnlyJvmWide()       // driver: true
   spark.range(8).repartition(8).mapPartitions(_ =>
     Iterator(com.hsm.crypto.FipsBootstrap.isApprovedOnlyJvmWide())).collect()   // executors: all true
   ```
   - `hsm_encrypt` → `hsm_decrypt` round trip returns the original values.
   - `hsm_decrypt` on values encrypted **before** the change returns the originals.
   - Executor logs: no `ClassNotFoundException`, `NoSuchAlgorithm`, `Module checksum failed`.
6. Rollback: point `spark.jars` / the cluster library back at the old jar, restart.

## BC-FIPS native libraries (all Java services)

Applies to `hsm-core-service` (including the `hsm-bulk-service` release),
`hsm-cache-key-rotator`, `hsm-bulk-client` and `hsm-file-service`. The
`hsm-core-service-loadtest` image doesn't load BC-FIPS.

**How it works:**
- BC-FIPS 2.x unpacks small native libraries from its jar at startup and loads
  them: a CPU-feature probe, plus AES, SHA and DRBG acceleration.
- Every image sets `-Dorg.bouncycastle.native.loader.install_dir=/opt/bc-native`.
- Every chart has `bcFips.nativeMode`:
  - `native` (default): the chart mounts a disk-backed `emptyDir` at
    `/opt/bc-native`, so `/tmp` never needs to be executable;
  - `java`: pure Java; the chart sets `-Dorg.bouncycastle.native.cpu_variant=java`,
    and nothing is unpacked or executed from disk.

| Symptom | Cause | Action |
|---|---|---|
| Pod exits at startup: `UnsatisfiedLinkError … /tmp/bc-fips-jni_…/libbc-probe.so: failed to map segment` | Pre-fix image. BC-FIPS unpacked into a `noexec` `/tmp` | Upgrade the image |
| Same error, but the path is `/opt/bc-native/…` | `/opt/bc-native` is writable but `noexec` (policy applied to the volume) | Allow exec on that volume, or set `bcFips.nativeMode: java` |
| Starts normally, but native acceleration is off | `/opt/bc-native` not writable, e.g. a chart without the `bc-native` volume. BC-FIPS falls back to pure Java; it does **not** fail. | Expected with older charts. Upgrade the chart to get native mode back. |

**Checking the mode:**
- `hsm-file-service` logs it at startup:
  `bc_fips_native enabled=true variant=avx aes_gcm_native=true`.
- The other services don't log it. The behaviour above, verified in
  containers, is the reference.

`java` mode uses the same approved algorithms, without the native acceleration.
Confirm with your FIPS compliance owner whether your validated configuration
requires one mode.

## hsm-file-service: triage by error code

Consumers run this service from the image and chart only, so triage starts
from the `error_code` in the response body and the matching `request_id` in
the pod log (`file_request_failed` / `file_request_rejected` /
`file_stream_aborted`) and in the `file_access` audit line. The full code
table is in `FILE_SERVICE.md`, "Error codes".

To reproduce a reported failure, fetch the same path yourself with
port-forward and curl, or through Swagger UI where developer docs are on
(`FILE_SERVICE.md`, "Testing a file quickly"):

```bash
kubectl -n <ns> port-forward deploy/hsm-file-service 8080:8080
curl -sS -D - -o out.bin http://localhost:8080/api/sensec/file/v1/files/<path>
```

| Symptom | Likely cause | Action |
|---|---|---|
| Every request `FS-502-KEY-UNAVAILABLE` right after install | No cross-app grant, or wrong `app_id` / public key | `GET /admin/grants`; compare `config.core.appId` with `app_registrations` |
| `FS-502-KEY-UNAVAILABLE` on one file | Key shredded, or the file was written by an app not covered by the grant | `GET /admin/edek/{edek_id}` (edek_id is in the log detail) |
| `FS-503-CORE-UNAVAILABLE` | hsm-core-service down or unreachable (NetworkPolicy egress, mesh) | Core's own health first; then `networkPolicy.coreServiceNamespace` |
| `FS-502-STORAGE` | Storage RBAC, private endpoint, throttling | Pod identity role assignment; storage metrics |
| `FS-422-INTEGRITY` | Stored file altered, truncated by a failed copy, or not written by a real job | **Treat as a security event.** Preserve the blob, check storage write logs, re-run the producing job for that file |
| `FS-412-FILE-ID-MISMATCH` | File replaced, restored from an old copy, or the BFF's record is stale | **Security-relevant.** Compare the served `X-HSM-File-Id` with the bulk result files |
| Downloads cut off, `outcome=aborted` in audit | Integrity failure after streaming began (large file) | Same as `FS-422-INTEGRITY`; the log carries the reason |
| Sidecar `403 RBAC: access denied` | Caller isn't the BFF principal in `istio.authorizationPolicy.bffPrincipals` | Fix the principal (`cluster.local/ns/<ns>/sa/<sa>`) |
| Pod exits at startup: `UnsatisfiedLinkError … libbc-probe.so: failed to map segment` | BC-FIPS unpack directory is `noexec` | See "BC-FIPS native libraries (all Java services)" above |
| Pods OOM-killed | Buffered burst above the memory budget | Lower `config.delivery.maxBufferedRequests` or raise `resources.limits.memory`; write UI files with 1 MiB chunks |

**Revoking access urgently.** Remove the grant (`DELETE /admin/grants`) or
deactivate the service's app_id. Cached keys keep working for up to the
cache TTL (15 min) plus 60 s. For immediate effect, also restart the
Deployment (`kubectl rollout restart`); shutdown zeroes the cache.

## De-identification export (DEID job)

A Kubernetes Job (`helm/hsm-bulk-client-job` with `deid.enabled=true`) writes one
vendor's de-identified CSV to the client's MFT pick-up folder. Design and
settings: `DEIDENTIFICATION.md`. Values never appear in logs, the manifest or
error messages; errors name the field and row only.

**What a run leaves behind** in `client.deid.output.root`:

- success: `<file>.csv` and `<file>.manifest.json`; exit code 0;
- failure: nothing new (the `.part` file is deleted); exit code non-zero;
  `deid_export_failed` in the log with the reason.

The audit trail is one log event per run on logger `com.hsm.client.deidjob.audit`:
`deid_export_completed` (profile id, version and SHA-256, vendor, basis, rows,
file name and SHA-256) or `deid_export_failed`.

**Triage by message:**

| Message | Cause | Fix |
|---|---|---|
| `deid_profile_problem ... problem=...` (one per problem), then the job fails | The profile breaks a rule: basis, never-export field, unknown option, a field not in the source | Fix the profile (pull request, onboarding-team approval); check with `--dry-run --sample 100` |
| `field 'x' holds HSM ciphertext but isn't decrypt: true` | An encrypted column is listed without `decrypt: true` | Add `decrypt: true` to that field, and a decrypt grant if another app encrypted it |
| `field 'x', row N: decrypt failed for edek_id=<id>: dek/unwrap failed: ...` | No decrypt grant on that column's DEK, or the export's `app_id` lacks `dek_unwrap` | One `app_dek_grants` row per encrypted column (`DEIDENTIFICATION.md` section 11.1) |
| `field 'x', row N: marked decrypt: true but not an HSM ciphertext` | A plain value in a column marked encrypted (a partly migrated column) | Fix the data, or split the export with `db.source.query` |
| `field 'x', row N: not an ISO date or date-time; set input-format` | A date column in another format | Add `input-format` to the field |
| `the surrogate table ... is missing or unusable` | `deid_surrogate` not created, wrong schema, or no SELECT/INSERT grant | The DBA applies `deid/deid-surrogate-<db>.sql` from the jar; set `client.deid.surrogate.schema` |
| `client.deid.surrogate.key-edek-id ... is required` | The profile uses `surrogate`, the key isn't configured | `--deid.init-key --name deid-<app>-surrogate`, then set `DEID_SURROGATE_KEY_EDEK_ID` |
| `... has key_use 'data', so it can't be used as a 'token' key` (or `'surrogate'`) | The key's name isn't registered with that `key_use`, or already has a data DEK | Register a new name with the right `key_use` (`ADMIN_OPERATIONS.md` "Key use per `dek_name`") and create the key again |
| `deid_pinned_key_expires` (warning, the run succeeds) | The pinned key's name has an `expiry_mode`, so the key will be retired after it rotates | Plan a new key before then, or put a legal hold on the name |
| `output file ... already exists; not overwriting it` | A second run on the same day with a `{yyyyMMdd}` name, and the MFT hasn't moved the first file | Let the MFT archive it, or put `{run}` in `output.file` |
| `CSV row N has 7 fields, the header has 6` | A malformed CSV source row | Fix the file, or set `on-bad-row: SKIP` (counted in the manifest) |
| `JSON record N (line L) isn't valid JSON at column C` / `is a JSON array, not an object` / `repeats a key` | A malformed JSON Lines record | Fix the file, or set `on-bad-row: SKIP` (counted in the manifest) |
| `JSON record N isn't valid JSON at line L, column C (in layout: array ... always fails)` | Invalid JSON inside an `ARRAY` file; the rest can't be read | Fix the file; `SKIP` can't help here |
| `path 'x.y' leads to a JSON object, not a single value` / `'x' is a JSON string, not an object` | The profile path doesn't match the file's shape | Fix the path in the profile, or the file |
| `deid_json_paths_not_seen ... paths=[...]` (warning, the run succeeds) | No record has that profile path: a typo, or the field is absent in this file | Check the path; the CSV column is empty. The dry run lists these as `paths_not_seen` |

**Re-running after a failure** is safe: nothing was written to the output
folder. Surrogate rows inserted before the failure stay and are reused by the
next run, so the vendor still sees one surrogate per member.

**Before changing a profile in production:** run the same Job with
`--dry-run --sample 100` (or `DEID_DRY_RUN=true`). It prints the manifest and a
review (method, `phi`, null rate and distinct count per field, the passthrough
fields, the columns dropped by default, unmarked ciphertext) and writes nothing,
not even surrogate rows.

**Creating keys:** register the name with its `key_use` first. Then `--deid.init-key --name deid-<app>-<vendor>-tok` (one token
key per vendor) or `--name deid-<app>-surrogate` prints the `edek_id` to pin.
Needs `dek_issue`; remove that scope once the keys exist (see "Closing out
`dek_issue`/`dek_unwrap` access" above). Never disable the KEK version a pinned
key was issued under (`KEK_LIFECYCLE.md` §4.3).

**Surrogate retention** (`DEIDENTIFICATION.md` section 16): the job never
updates or deletes `deid_surrogate` rows. A vendor's relationship ending:
`DELETE FROM deid_surrogate WHERE scope = '<surrogate-scope>'`, by the data
owner's DBA, recorded in the change log. After that, files already sent to
that vendor can never be mapped back.

## De-identification export on Databricks (`hsm-deid`)

A Databricks job (one per vendor profile, Python wheel task, serverless or a
dedicated cluster) writes the same CSV and manifest as the Kubernetes DEID job,
from a Delta table, to a volume folder the client's MFT picks up from. Setup:
`hsm-databricks-udf/DEID_DEPLOYMENT.md`; design: `DEIDENTIFICATION.md` section 17.
Errors name the field and the `--key-column` value only, never a value.

- **Success:** `<file>.csv` and `<file>.manifest.json` in the output folder; the
  task succeeds; a JSON line `{"event": "deid_export_completed", …}` on logger
  `hsm_databricks_udf.deid.audit` in the driver log.
- **Failure:** the task fails; `deid_export_failed` with the reason; no `.csv`
  and no `_deid_tmp/<run id>/` folder are left.

| Symptom (driver log or task error) | Cause | Action |
|---|---|---|
| `deid_profile_problem … problem=…` | The profile breaks a rule | Fix the profile (pull request, onboarding-team approval); dry-run it |
| `decrypt failed for edek_id=<id>: … 403 …` | No decrypt grant for the job's `app_id`, or no `dek_unwrap` scope | Grant per encrypted column (`DEIDENTIFICATION.md` section 11.1) |
| `the surrogate table … is missing or unusable` | Table or grants missing in Postgres / Lakebase | Create from `deid-surrogate-postgres.sql`; `GRANT SELECT, INSERT` |
| `output file … already exists` | A re-run with the same file name | Move the sent file away, or use `{run}` in `output.file` |
| `secret '…' can't be read outside Databricks` | `dbutils` not available to the task | `DEID_DEPLOYMENT.md` section 9 |
| Connection timeout | Egress to hsm-core or the database | Allow both hosts (serverless network policy) |

**Re-running** is safe: the job never updates or deletes surrogate rows, so
members inserted by a failed run keep their surrogates. Run it again (run now)
once the cause is fixed.

**Dry run:** run now with `--dry-run --sample 100` added to the parameters.
Writes nothing; prints the review JSON to the run output.

**The Java and Python jobs must agree.** `DeidCrossCheckTest` (Java) and
`test_crosscheck.py` (Python) check both against the same expected files in
`hsm-crypto-client/src/test/resources/deid-crosscheck/`. If a deliberate method
change alters them (it changes every vendor's files, so only with the privacy
officer's agreement), regenerate with
`mvn -pl hsm-bulk-client test -Dtest=DeidCrossCheckTest -Ddeid.crosscheck.write=true`
and run `hsm-databricks-udf/tests/deid/spark/run-tests.sh`.

## Break-glass: reactivating a retired DEK

For a DEK retired with `expiry_mode: escrow` (decrypt answers
`410 {"error":"key_retired","recoverable":true}`). A `key_destroyed` DEK (shred, or
escrow past retention) can't be brought back. Design: KEK_LIFECYCLE.md section 8.

**Before:**

1. A ticket with the business reason, and approval from `TODO-breakglass-approvers`.
2. The operator activates the PIM role on the **escrow** vault (Key Vault Crypto
   User on the break-glass KEK only) for the length of the task.
3. A `bg.properties` file (see `BreakGlassConfig`): `service.*` for hsm-core's
   database and its KEK vault, `escrow.*` for the separate escrow vault (usually
   `escrow.credential=default`, the operator's PIM-activated identity), optional
   `max-hours` (never above 24). The DB password comes from the environment
   variable that `service.password-env` names.

**Run** (the hsm-edek-migrate jar):

```bash
java -jar hsm-edek-migrate.jar break-glass status --config bg.properties --edek-id <id>
java -jar hsm-edek-migrate.jar break-glass reactivate --config bg.properties --edek-id <id> --hours 4 --operator <upn> --reason "<why>" --ticket <INC-…>
```

- `reactivate` unwraps the escrow copy in the escrow vault, wraps the DEK under the
  service's KEK (latest version), inserts a rotated `edek_records` row with
  `reactivated_until`, and writes a `break_glass_events` row, in one transaction.
  It prints a `break_glass_audit` JSON line; forward it to Splunk with the ticket.
- The owner app decrypts as usual until `reactivated_until`. Then decrypt answers
  410 again and the next retirement sweep deletes the hot row
  (`break_glass_reactivation_ended`). The history row and escrow copy are untouched.
- Finished early: `break-glass end --config bg.properties --edek-id <id> --operator <upn> --reason "<why>"`.
- Exit codes: 0 done, 1 stopped (database or vault error, nothing written), 2 usage
  or settings, 3 refused (not escrowed, retention ended, already reactivated).

**After:** deactivate the PIM role; attach the audit line and `status` output to
the ticket.

## DEK retirement sweep failed or skipped

`dek_retirement_completed status=partial_failure|aborted`, a non-zero `skipped`, or
`dek_retirement_row_failed edek_id=… phase=…`:

- `dek_retirement_row_skipped reason=escrow_unavailable` (counted as skipped): the name is `escrow` but
  break-glass is off or has no public key. Decrypts already answer 410; rows stay
  in `edek_records` until escrow works. Fix `BREAK_GLASS_*` and let the next run
  retire them.
- A KMS error unwrapping during escrow: the same as any unwrap failure (RUNBOOK
  "KEK expired, expiring or disabled"). The row is untouched and is retried.
- `reactivated EDEK … has no history row`: someone inserted a reactivated row by
  hand. The sweep refuses to delete the only copy; investigate before clearing
  `reactivated_until`.
- `dek_retirement_skipped reason=already_running`: a KEK rotate/rekey or another
  pod holds the KEK-wrap lock. Nothing to do; the next run picks up.
- Five failures in a row abort the run (`aborted`); fix the cause, then wait for the
  next run.

## `TODO`: fill in before this is a real on-call doc

- [ ] Escalation path / on-call rotation for each failure mode above
- [ ] Who has Azure RBAC to query/restore the DB directly during a lockout
- [ ] Whether the break-glass tool described above gets built, and by when
- [ ] Actual JWKS cache TTL vs. your IdP's observed reliability
