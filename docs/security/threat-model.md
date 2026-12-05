# Threat model

Scope: the StreamForge code in this repository and its local deployment profiles (compose, and the Helm
chart as rendered). StreamForge is a portfolio and reference project. It has not been audited and is not
production-ready. The reporting policy and the short list of practices are in
[SECURITY.md](../../SECURITY.md). This page lists what is protected, against what, by which code, and what is
left open.

## Assets

| Asset | Where it lives | Why it matters |
|-------|----------------|----------------|
| Bearer tokens | held by clients; services see only SHA-256 hashes (`tokens_file`) | a token grants ingest, query or admin rights for one tenant |
| PostgreSQL password | a file read through `SF_POSTGRES_PASSWORD_FILE` / `SF_ANALYTICS_POSTGRES_PASSWORD_FILE`; a compose secret | full read and write access to state and projection |
| Tenant event data | Kafka topics, `sf_inbox` (metadata), window aggregates, dead letters (with the original record) | confidentiality between tenants |
| Correctness of aggregates | `sf_window_state`, `sf_outbox`, `sf_analytics` | wrong totals are the main failure a pipeline can have |
| Audit trail of replays | `sf.audit.v1` | who replayed what, and why |
| Availability of the pipeline | services, Kafka, PostgreSQL | overload or one tenant's traffic must not take the pipeline down |

All data in the repository, tests and measured runs is synthetic.

## Trust boundaries

```mermaid
flowchart LR
  subgraph untrusted["Untrusted"]
    client["API clients"]
  end
  subgraph edge["Authenticated edge"]
    ingest["ingest :8080 :8090"]
    query["query :8081"]
  end
  subgraph internal["Internal: loopback or private network only"]
    proc["processor"]
    agg["aggregator"]
    sink["sink"]
    admin["admin listeners: healthz, readyz, metrics, status"]
    kafka[("Kafka, PLAINTEXT")]
    pg[("PostgreSQL")]
  end
  operator["Operator with admin token and DB access"]
  client -->|"bearer token, TLS expected in front"| ingest
  client -->|"bearer token"| query
  ingest --> kafka
  kafka --> proc
  proc --> kafka
  kafka --> agg
  agg --> pg
  kafka --> sink
  sink --> pg
  query -->|"read-only pool"| pg
  operator -->|"CLI"| kafka
  operator -->|"CLI"| pg
```

1. **Client to gateway and query API.** The only boundary meant to face untrusted callers. Everything a
   client sends is parsed strictly and bounded.
2. **Services to Kafka and PostgreSQL.** Trusted network, no broker authentication in the local profile.
3. **Operator CLI.** Admin token for DLQ and accounting commands; direct database credentials for `state` and
   `analytics` commands.
4. **Admin listeners.** No authentication; loopback or internal network only.

## Threats and implemented mitigations

| Threat | Mitigation in the code | Evidence |
|--------|------------------------|----------|
| **Stolen or leaked configuration exposes tokens** | only SHA-256 hashes are configured; lookup by hash (`internal/auth`); tokens are 256-bit random (`auth.GenerateToken`) | `internal/auth` tests |
| **Credentials on command lines or in logs** | tokens are never accepted as CLI flags (`SF_TOKEN_FILE`, `-token-file`); secret config fields accept only `*_FILE` variables and refuse an inline value (`config.applyEnv`); a DSN containing a password is refused and not echoed (`postgres.DSNHasPassword`); `config.Redacted` for diagnostics | `TestSecretsOnlyFromFiles`; `streamforge load` test that no token, path, host or user name is in a run directory |
| **Tenant escape on write** | tenant taken from the principal, never from the body; a mismatching `tenant_id` is rejected (`tenant_mismatch`); the tenant is part of the partition key, the event identity, the semantic hash and every state key | `TestTenantIsolationSameIDs` (same event IDs under two tenants) |
| **Tenant escape on read** | every query is scoped to the token's tenant; no parameter selects a tenant; cursors carry a fingerprint of endpoint, tenant, stage and filters; `pipeline-status` (stage-wide) needs `admin` | query suite on memory and PostgreSQL; mutation leaving the tenant out of the cursor fingerprint fails it |
| **Malformed or hostile JSON** | `event.DecodeStrict`: unknown fields, duplicate and case-variant keys, nesting deeper than 16 and trailing data are rejected; payload at most 64 KiB, body 68 KiB, batch 4 MiB / 500 events; compressed bodies refused (415) | fuzz targets `FuzzDecodeEnvelope`, `FuzzCanonicalize`; a fuzz-found duplicate-key bug fixed with a regression fixture |
| **Malformed protobuf** | gRPC 4 MiB message limit; submissions converted through `internal/wire` and validated like JSON | round-trip tests in `internal/wire` |
| **Schema abuse** | closed registry of four event types and versions; per-field ranges; event time between 2000-01-01, `received_at - 30 days` and `received_at + 5 min`; metric allowlist for queries | `internal/schema` tests |
| **Undecodable records poisoning a tenant** | records without a trustworthy tenant go to the restricted `sf.quarantine.v1`, never attributed to a tenant, never replayable | processor, aggregator and sink tests |
| **SQL injection** | fixed SQL text; every value is a bound parameter; no identifier, sort field or operator from a request; query pools are read-only (`default_transaction_read_only`) with a server `statement_timeout` | injection inputs on both backends; `TestReadOnlyPools` (a `DELETE` fails) |
| **Resource exhaustion at the edge** | in-flight bound (256, reject, no queue); per-tenant and global token buckets; producer-buffer admission at 90 %; bounded tenant buckets (10,000, idle TTL); server timeouts; query `max_concurrent`, `max_rows`, `max_range`, `max_scan`, `max_response_bytes`, `timeout` | `TestOverloadIsBoundedAndRecovers`; failure studies C and J ([results](../benchmarks/failure-results.md)) |
| **Resource exhaustion in the pipeline** | bounded consumer queues (pause and resume), `max_open_windows`, `max_pending_outbox`, bounded Kafka retention, bounded trace file and log repeat limiter | [concurrency](../architecture/concurrency.md#bounded-queues), [state](../architecture/state.md#bounds-and-retention) |
| **A future timestamp finalizing a tenant's windows** | gateway refuses event time beyond `now + 5 min`; aggregator dead-letters `future_event_time` before the store | aggregator tests |
| **Unsafe replay or admin action** | `admin` scope required; dry run is the default; `-execute` requires an 8–512 character `-reason`; an intent audit record must be acknowledged before anything is published; replays are bound to the token's tenant, go only to the stage's own input topic, and never move consumer offsets | `internal/replay` tests, `TestDLQCommand`, `TestReplayAppliesDeadLettersExactlyOnce` |
| **SSRF** | no component fetches a URL taken from an event or request; `streamforge health` accepts loopback HTTP URLs only | `TestHealthRefusesNonLoopbackURLs` |
| **Exposed admin and debug endpoints** | every listener must bind to loopback unless `SF_ALLOW_PUBLIC_BIND=true` (`config.CheckListenAddr`); pprof is off by default and served only on the admin mux | `TestPublicAPIDoesNotServePprof`; config tests |
| **Leakage through telemetry** | metric labels come from an allowlist; no tenant or token in any label value; HTTP labels are route patterns; traces record no SQL arguments | services test scrapes every `/metrics` ([observability](../architecture/observability.md#evidence)) |
| **Container escape or tampering** | app image is `scratch` with a static binary; runs as `65532:65532`, read-only root, `cap_drop: ALL`, `no-new-privileges`, memory and CPU limits; build context limited by `.dockerignore` | `scripts/dev/compose-smoke.sh` records these per container ([deployment profiles](../deploy/profiles.md#compose-profiles)) |
| **Unsafe Kubernetes values** | `values.schema.json` refuses a writable root filesystem, `runAsNonRoot=false`, a password inside a DSN, secret-looking names in `extraEnv` (`PASSWORD`, `TOKEN`, `SECRET`, `DSN`), negative replicas; NetworkPolicy default deny; no service-account token | `scripts/dev/helm-check.sh`: five unsafe values refused. **Never installed on a cluster** |
| **Secrets committed to Git** | gitleaks on the working tree and the full history (`.gitleaks.toml`, default rules) | `scripts/check.sh`, Jenkins stage (defined, not run on Jenkins) |
| **Vulnerable dependencies** | govulncheck in `scripts/check.sh`; `golang.org/x/net` raised to clear findings ([dependencies](../dependencies.md)); `go.sum`; `GOTOOLCHAIN=local`; `-mod=readonly` in containers; images pinned by digest except `apache/kafka:4.4.0` (tag) | `scripts/check.sh` |
| **Cleanup deleting the wrong files** | `streamforge storage clean` only touches project-owned paths and skips symlinks (`internal/storageguard`) | `TestPlanSkipsSymlinks` |

## Non-goals and unmitigated risks

These are known and not addressed. Each would need work before any non-local use.

| Risk | Status |
|------|--------|
| **Plaintext broker** | Kafka listeners are PLAINTEXT with no SASL and no ACLs. `topics.Spec.Owner` is a label, not an enforced ACL. Anyone who reaches the broker can read or write any topic, including the DLQ with original records and the audit topic. |
| **No TLS on the services** | the ingest and query servers have no TLS configuration. TLS termination in front of them is expected for non-local use ([ingestion](../architecture/ingestion.md#authentication-and-tenancy)). The sample client can use TLS for gRPC (`send -grpc-tls`). |
| **No TLS to PostgreSQL** | DSNs use `sslmode=disable`, justified only because the port binds to loopback. Host connections use SCRAM-SHA-256. |
| **Unauthenticated admin endpoints** | `/status`, `/metrics` and `/readyz` reveal partition state, counters and dependency errors to anyone who can reach the admin port. |
| **Static tokens** | the token table is loaded at start and immutable: no expiry, no rotation without a restart, no revocation list. JWT/OIDC is not implemented. |
| **Coarse database privileges** | one database role for every service. The aggregator, sink and query use the same credentials; the query's read-only setting is a session default, not a separate role. |
| **Shared infrastructure between tenants** | tenants share partitions, the DLQ topic and the database. One tenant's backlog delays another's processing (study J states this limitation). Rate limits are process-local: N gateways admit N times the configured global rate. |
| **Single node** | one broker (replication factor 1) and one PostgreSQL instance: no high availability. Losing a volume loses data not yet rebuilt from Kafka retention ([state](../architecture/state.md#durability-and-availability-assumptions)). |
| **Dead letters keep originals** | a dead letter embeds the original record (bounded, truncated when too large). There is no payload redaction policy beyond what the pipeline's redact step is configured to do. |
| **Grafana anonymous viewers** | the compose observability profile allows anonymous Viewer access, bound to loopback. |
| **Kafka and PostgreSQL containers not hardened** | they run with their upstream images' users and capabilities ([deployment profiles](../deploy/profiles.md#compose-profiles)). |
| **No image scan, no SBOM** | no Trivy or equivalent scan and no SBOM are produced. govulncheck covers Go code only. |
| **No CI run** | the Jenkinsfile, including its security stages, has never run on a Jenkins controller ([Jenkins](../ci/jenkins.md)). The checks were run locally. |
| **No audit of operator database access** | `streamforge state end-of-input -yes` and direct SQL are not written to the audit topic. |
