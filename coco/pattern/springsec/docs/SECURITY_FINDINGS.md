# Security scan findings: what to expect and why

What SAST, SCA, secret and DAST scanners report on this repository, which findings
are accepted and why, and which are left visible on purpose. Read this before
triaging a scan report; update it when a finding is added, fixed or accepted.

## 1. Running the scans

All from `java/`:

```bash
mvn -Psecurity -DskipTests verify                                   # SpotBugs + FindSecBugs, SBOM, Dependency-Check; reports only
mvn -Psecurity -Dsecurity.fail=true -DskipTests verify              # CI gate: fails on SpotBugs findings or a CVE with CVSS >= 7
mvn -Psecurity -DskipTests -Ddependency-check.skip=true verify      # skip Dependency-Check (no NVD download)
```

| Tool | Profile setting | Output per module |
|---|---|---|
| SpotBugs 4.x + FindSecBugs 1.14 | effort Max, threshold Medium, exclusions in `java/spotbugs-exclude.xml` | `target/spotbugsXml.xml` |
| CycloneDX | `makeBom` | `target/bom.json` (SBOM) |
| OWASP Dependency-Check | reads the NVD API key from `NVD_API_KEY`; suppressions in `java/dependency-check-suppressions.xml` | `target/dependency-check-report.html` / `.json` |

The first Dependency-Check run downloads the NVD database (slow without an API key;
request one at nvd.nist.gov). Every suppression must carry the CVE, the reason and an
`until` date, so it is re-reviewed.

Secret scanners: `.gitleaks.toml` (repo root, `gitleaks detect --source . --config .gitleaks.toml`)
and `.github/secret_scanning.yml` (GitHub) allow exactly one file, see section 4.

## 2. SpotBugs / FindSecBugs triage

Last run: 202 findings before exclusions, 58 after. 34 of the 58 are in the
SECURITY category.

### 2.1 Accepted and excluded (`spotbugs-exclude.xml`)

| Pattern | Where | Why it is accepted |
|---|---|---|
| `EI_EXPOSE_REP`, `EI_EXPOSE_REP2` | records, DTOs, config beans everywhere | Arrays and lists held by records. They never cross a trust boundary inside the JVM; defensive copies would add allocations on the encrypt/decrypt path for nothing. |
| `WEAK_TRUST_MANAGER` | `PermissiveClientTrustManager` (core) | mTLS identity is a pinned certificate fingerprint, not a CA chain: the handshake only proves the caller holds the key for the certificate it presents, and `MtlsAppIdAuthenticationFilter` then compares the fingerprint with the one registered for the claimed `X-App-ID`. Off unless `MTLS_ENABLED=true`. See `AUTHORIZATION.md` (mTLS). |
| `WEAK_TRUST_MANAGER` | `SvcClient$…` (crypto client) | Used only when `SVC_INSECURE_TLS=true`, which prints a warning; for local testing against a self-signed SVC. Not set in any chart or example config. |
| `HARD_CODE_PASSWORD` | `MtlsSupport` | The password of an in-memory PKCS12 keystore that only carries the mTLS key into a `KeyManagerFactory`; the keystore is never written out. |
| `HARD_CODE_KEY` | `MockKekClient` | The demo-mode stand-in for Key Vault. Only with `DEMO_MODE=true`; every chart sets `demoMode: "false"`. |
| `XSS_SERVLET` | `HsmAccessDeniedHandler`, `HsmAuthenticationEntryPoint`, `JwtAppIdAuthenticationFilter`, `MtlsAppIdAuthenticationFilter` | Error bodies are `application/json`, built with Jackson, never HTML. |
| `REDOS` | `JsonRecordSource` | The pattern `[^.\[\]]+(\[])?` has no nested or overlapping quantifiers; it runs in linear time. |
| `UNSAFE_HASH_EQUALS` | `StagingStore` (hsm-edek-migrate) | Compares a row's content hash to detect changes since staging; not a secret or a MAC, so timing reveals nothing. |

### 2.2 Left visible on purpose

**SQL injection (33): `SQL_INJECTION_JDBC` (15) in hsm-edek-migrate's `SourceStore`
and `StagingStore`; `SQL_INJECTION_SPRING_JDBC` (18) in the bulk client's
`CheckpointStore`, `DbBulkJob`, `JdbcRecordSource`, `JdbcSurrogateStore`.**

These are tables, schemas and columns named in the job's own settings, which SQL
can't bind as parameters, so they are concatenated. Every value is a bound parameter.
Each name is checked at start-up, before any SQL runs:

| Tool | Check | Accepts |
|---|---|---|
| hsm-bulk-client | `SqlNames.check` (called from `DbBulkJob`, `CheckpointStore`, `JdbcRecordSource`) | plain identifier `[A-Za-z_#][A-Za-z0-9_$#]*`, `"quoted"` or `[bracketed]` with no closing quote inside, up to 3 dotted parts |
| hsm-bulk-client | `SqlNames.query` for `db.source.query` | a single `SELECT` or `WITH` statement (no second statement after `;`) |
| hsm-bulk-client | `JdbcSurrogateStore` constructor | plain identifiers only |
| hsm-edek-migrate | `MigrateConfig.identifier` | `[a-z_][a-z0-9_]{0,62}` |

`db.source.query` is the operator's own SQL by design (an extract query), run with
the operator's own database credentials from the operator's own settings file. The
settings file is the trust boundary, not the query text. These stay visible so a
new concatenation shows up in review; a finding outside these classes is a real one.

**`USO_UNSAFE_STATIC_METHOD_SYNCHRONIZATION` (1): `FipsBootstrap.register`.** A
`public static synchronized` method locks on the class object, which other code
could also lock. It registers the BouncyCastle FIPS provider once at start-up; a
caller holding that lock can only delay start-up. Low; left visible.

### 2.3 Other (non-security) findings remaining

| Pattern | Count | Where | Note |
|---|---|---|---|
| `CT_CONSTRUCTOR_THROW` | 10 | constructors that validate settings | Finalizer attack; none of these classes is serializable or security-sensitive on a partial object. Low. |
| `NP_NULL_ON_SOME_PATH_FROM_RETURN_VALUE` | 6 | various | Worth a pass; null-safety, not security. |
| `OBL_UNSATISFIED_OBLIGATION_EXCEPTION_EDGE` | 2 | `SourceStore`, `StagingStore` | A statement not closed on an exception path; the CLI exits right after. Fix when touched. |
| `DE_MIGHT_IGNORE` | 1 | `RedisDekCache` | An exception swallowed. Review. |
| `DMI_RANDOM_USED_ONLY_ONCE` | 1 | hsm-edek-migrate `Commands` | A `SecureRandom` made per call for the vault probe's throwaway test bytes. It is a `SecureRandom`, so there is no weakness; style only. |
| `NP_BOOLEAN_RETURN_NULL` | 1 | `PlainIdPbacClient` | A `Boolean` method that can return null. Review. |
| `VA_PRIMITIVE_ARRAY_PASSED_TO_OBJECT_VARARG` | 1 | `RedisOps` | Review. |
| `DLS_DEAD_LOCAL_STORE` | 1 | `AdlsFileStore` | Cleanup. |
| `REC_CATCH_EXCEPTION` | 1 | `FileCheckpointStore` | Cleanup. |

## 3. Design choices a scanner or pen tester will flag

| Flag | Answer |
|---|---|
| CSRF protection disabled (`SecurityConfig`) | Stateless bearer-token API: no cookies, no sessions, so there is no ambient credential for a cross-site request to ride on. |
| Endpoints without authorization | Deny by default: an endpoint with no `hsm.security.access-rules` entry is refused (401/403) with or without a token; a path nothing serves is a 404. Open without a token: `GET <prefix>/admin/health` (status only), the API docs while springdoc is enabled, the demo UI while demo-mode is on. `DenyByDefaultTest` pins this. See `AUTHORIZATION.md`. |
| Information disclosure on the health check | `GET /admin/health` returns only `{"status":"ok"\|"degraded"}`. Vault/DB reachability and KEK expiry are at `GET /admin/health/details`, which needs the `rotate` or `manage_kek_registry` scope. KEK names are in neither. |
| Private key in the repository | `java/chassis/test-vectors/crypto-v1.json` holds a throwaway RSA test key so every Java and Python implementation can check the same vectors. It is generated by `generate_crypto_v1.py`, protects nothing, and is allowlisted by path only (section 4). |
| `SVC_INSECURE_TLS` | Test-only switch in the crypto client, warns on use, absent from every deployed config. |
| SQL from settings | See 2.2. |
| Default demo tokens (`demo-token-*`) | `MockJwtValidator` exists only with `DEMO_MODE=true`; every chart sets it off. |

## 4. Secret scanning

- Allowed: `java/chassis/test-vectors/crypto-v1.json` only, by exact path, in
  `.gitleaks.toml` and `.github/secret_scanning.yml`. A key in any other file is still
  reported.
- The other files that mention `BEGIN PRIVATE KEY` (bulk-client config examples, file
  service tests, the Python example) hold placeholders or keys generated at test run
  time, not committed key material; they were checked when the allowlist was added.
- `.env` is git-ignored; only `.env.example` and `.env.demo` (demo values) are committed.

## 5. DAST / pen test notes

- **Scan with demo mode and docs off** (`DEMO_MODE=false`, `SPRINGDOC_ENABLED` unset), as
  deployed. With them on, the demo UI and Swagger are reachable without a token by design.
- **Give the scanner a token** (an app with a known scope set) and `X-App-ID`; without
  one, every endpoint except health answers 401, and the scan only proves that.
- **Security headers** (`Strict-Transport-Security`, `Content-Security-Policy`,
  `X-Frame-Options`) are expected from the Istio gateway, not the app; the app serves
  JSON only (plus the demo UI in demo mode). The file service sets
  `X-Content-Type-Options: nosniff` on downloads itself. Check the headers at the
  gateway URL, not the pod.
- **Not in the app, expected from the platform:** rate limiting, and Istio
  `PeerAuthentication` / `AuthorizationPolicy` (the core chart has none today). mTLS
  through the gateway needs `tls.mode: MUTUAL`.
- **Error bodies** are JSON `{"detail": …}`. Check that none echoes a stack trace or SQL text.
