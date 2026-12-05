# Security

Tenant authentication, tenant isolation, resource limits and the gaps that remain. The full table of threats,
mitigations and evidence is the [threat model](../security/threat-model.md); know its last section,
"Non-goals and unmitigated risks", as well as the mitigations. This is a local, single-node project: it has no
TLS, a plaintext broker and static tokens, and you should say so before an interviewer asks.

## 1. Tenant authentication and scopes

**Idea.** Authentication says who the caller is; authorization says what they may do. In a multi-tenant system
the tenant must come from the *credential*, never from data the caller controls, or any caller can write as any
tenant.

**In the code.** [`internal/auth/auth.go`](../../internal/auth/auth.go):

- Opaque bearer tokens. Only their SHA-256 hashes are configured (`auth.NewStaticTokens`, `auth.LoadTokenFile`),
  so a leaked configuration file does not leak credentials. `auth.GenerateToken` makes 256-bit random tokens
  (`streamforge auth gen-token`).
- `StaticTokens.Authenticate` looks the token up by its hash and returns an `auth.Principal`: one tenant and a
  list of scopes (`ingest`, `query`, `admin`).
- `ingress.Service.Submit` requires `ScopeIngest`; `query.Service.wrap` requires each endpoint's scope; replay
  and DLQ commands require `admin`.
- `schema.Registry.Admit` rejects a body whose `tenant_id` differs from the principal's with
  `tenant_mismatch`, and fills it in when absent.

**Question.** Why store token hashes and look tokens up by hash, rather than store tokens and compare strings?

<details>
<summary>Expected reasoning</summary>

- A configuration file, a Kubernetes Secret dump or a backup that leaks contains only hashes. Because tokens are
  256-bit random values, a hash cannot be reversed by guessing; slow password hashing is unnecessary for
  high-entropy tokens.
- Looking up by hash means the caller's input is never compared byte by byte with a secret, so an early-exit
  string comparison cannot leak how many leading characters were right.
- Limits to state: the token table is loaded at start and immutable. There is no expiry, no rotation without a
  restart and no revocation list; JWT/OIDC is not implemented
  ([threat model: non-goals](../security/threat-model.md#non-goals-and-unmitigated-risks)).

</details>

**Exercise.** Generate a token with `go run ./cmd/streamforge auth gen-token -tenant t1 -scopes ingest`. Look at
what it prints, find which part goes into the tokens file and which part the client keeps, and explain what an
attacker could do with each.

**Verify.**

```bash
go test -count=1 -run 'TestStaticTokens|TestTokenEntryValidation|TestGenerateAndLoad|TestBearerToken' -v ./internal/auth/
go test -count=1 -run 'TestTenantIsolationSameIDs|TestAdmitDefaultsAndTenant' -v ./internal/ingress/ ./internal/schema/
```

## 2. Tenant isolation, end to end

**Idea.** Authenticating the tenant at the edge is not enough: every key, identity and query downstream must
include it, or two tenants' data can collide or leak.

**In the code.**

- Write path: the tenant is part of the raw partition key (`event.DefaultPartitionKey`), the event identity,
  the semantic hash, the inbox key `(tenant_id, stage, event_id)` and every window key.
- Read path: `query.Service` scopes every query to the token's tenant; no parameter selects a tenant
  (`parseParams` checks each endpoint's allowlist). Cursors carry a fingerprint of endpoint, tenant, stage and
  filters, so a cursor from tenant A is refused for tenant B ([`internal/query/`](../../internal/query/)).
  `pipeline-status` (stage-wide) needs `admin`.
- Operator path: `streamforge dlq replay` and `streamforge accounting` are bound to the admin token's tenant.
- Records with no trustworthy tenant go to the restricted `sf.quarantine.v1` and are never replayable.

**Question.** Two tenants both send `event_id = "e1"` with different payloads. What happens at each stage?

<details>
<summary>Expected reasoning</summary>

Both are accepted. They have different raw keys, different identities `(tenant, e1)`, different inbox rows and
different windows. Neither is a duplicate or a conflict of the other. `TestTenantIsolationSameIDs` checks it at
the gateway, and step 5 of [exercise 7](exercises/07-duplicate-ids.md) at the store.

</details>

**Exercise.** In the query package, find where the cursor fingerprint is computed (`fingerprint` in
[`internal/query/read.go`](../../internal/query/read.go)). On a branch, remove the tenant from it and run the
query tests. The threat model says this mutation fails the suite; check which test catches it.

**Verify.**

```bash
go test -count=1 ./internal/query/
go test -count=1 -tags exercise -run TestDuplicateIDs -v ./docs/interview/exercises/dupids/
```

## 3. Resource limits as a security control

**Idea.** An unauthenticated or malicious caller should not be able to exhaust memory, CPU, connections or disk.
Every input needs a size bound, every queue a length bound, and every request a time bound.

**In the code.**

| Limit | Value | Where |
|-------|-------|-------|
| Request body / batch | 68 KiB single, 4 MiB and 500 events per batch | `httpAPI.preflight`, `readBody`, ingest config |
| JSON structure | unknown fields, duplicate and case-variant keys, depth > 16, trailing data rejected | `event.DecodeStrict` |
| gRPC message | 4 MiB | `ingress.GRPCMaxRecvBytes` |
| In-flight requests | 256, refused not queued | `ingress.Service.Submit` |
| Rate | per tenant and global token buckets; at most 10,000 tracked tenants, idle TTL 10 min | `internal/ratelimit` |
| HTTP server | header, read, write and idle timeouts; 16 KiB headers | `ingress.NewServer` |
| Query | `max_concurrent`, `max_rows`, `max_range`, `max_scan`, `max_response_bytes`, `timeout` | `query.Config`, `query.Service.wrap` |
| Pipeline | consumer high watermark, `max_open_windows`, `max_pending_outbox`, bounded topic retention | consumer, state |

**Question.** The rate limiter keeps one bucket per tenant in a map. Why is the map bounded, and what is the
attack if it is not?

<details>
<summary>Expected reasoning</summary>

Buckets are created on demand. If tenants could be invented by the caller, each new value would add an entry
and memory would grow without limit. Here the tenant comes from a valid token, so the set is bounded by the token
table, but the limiter does not rely on that: `MaxTenants` (10,000) and the idle TTL bound it independently
(`TestBoundedCardinality`). Defense in depth means the component is safe even if its caller changes.

</details>

**Exercise.** Send a batch with one event nested 17 levels deep (`schema validate` reads files:
`go run ./cmd/streamforge schema validate -tenant t1 file.json`). Predict the error code, then run it.

**Verify.**

```bash
go test -count=1 -run 'TestDecodeEnvelopeStrict|TestDecodeStrictKeys' -v ./internal/event/
go test -count=1 -run 'TestRequestErrors|TestInFlightBoundRejects' -v ./internal/ingress/
go test -count=1 -run 'TestConcurrencyLimit|TestResponseSizeBound' -v ./internal/query/
go test -count=1 -run '^$' -fuzz FuzzDecodeEnvelope -fuzztime 20s ./internal/event/
```

## 4. Injection and secrets

**Idea.** SQL injection happens when request data becomes SQL text. Secrets leak through command lines (visible
in process lists), environment dumps, logs and error messages.

**In the code.**

- SQL text is fixed; every value is a bound parameter. `pgproj.latestStatement` assembles its SQL from constant
  fragments only, one per filter that is set. Query pools are read-only (`default_transaction_read_only`) with a
  server `statement_timeout`.
- Service configuration reads secrets only from `*_FILE` paths (`SF_TOKENS_FILE`, `SF_POSTGRES_PASSWORD_FILE`);
  an inline secret value is refused (`TestSecretsOnlyFromFiles`). Tokens are never accepted as command-line
  flags. The sample client commands (`send`, `load`, `query`) read `SF_TOKEN_FILE`, or `SF_TOKEN` from the
  environment. `postgres.Open` refuses a DSN that contains a
  password and does not echo it.
- Logs and traces never record request headers, configuration values or SQL arguments.

**Question.** `latestStatement` builds SQL with `strings.Builder`. Why is that not an injection risk?

<details>
<summary>Expected reasoning</summary>

Only constant fragments are appended. Each filter's *value* goes into `args` and is referenced as `$n`, so the
database receives it as a parameter, never as SQL text. The *choice* of fragments depends on which filters are
set, which is a closed set decided by the code. The comment above the function also explains a performance
reason: leaving out unset filters (instead of `NOT $n OR ...`) keeps them usable as index conditions in a cached
generic plan.

</details>

**Exercise.** Find every `fmt.Sprintf` in [`internal/state/postgres/store.go`](../../internal/state/postgres/store.go)
and [`internal/analytics/pgproj/pgproj.go`](../../internal/analytics/pgproj/pgproj.go). For each one, decide
whether any part of its output can come from a request.

**Verify.**

```bash
go test -count=1 -run 'TestSecretsOnlyFromFiles' -v ./internal/config/
go test -count=1 -run 'TestDSNHasPassword|TestOpenRefusesPasswordWithoutEchoingIt' -v ./internal/state/postgres/
scripts/test/integration.sh test -run TestReadOnlyPools -v ./internal/query/   # (Docker)
```

## 5. What is not protected

Know this list; claiming more is the fastest way to lose an interviewer's trust. From the
[threat model](../security/threat-model.md#non-goals-and-unmitigated-risks):

- Kafka is PLAINTEXT with no SASL and no ACLs; anyone who reaches the broker can read or write any topic.
- The ingest and query servers have no TLS; PostgreSQL connections use `sslmode=disable` (loopback only).
- Admin endpoints (`/status`, `/metrics`, `/readyz`) are unauthenticated; they must bind to loopback unless
  `SF_ALLOW_PUBLIC_BIND=true`.
- Static tokens: no expiry, rotation or revocation.
- One database role for every service.
- Tenants share partitions, the DLQ and the database; rate limits are per process.
- Dead letters embed the original record.
- Single broker and single database: no high availability.

**Question.** You have one week to make this safe for two real customers on a shared cluster. What do you do
first?

<details>
<summary>Expected reasoning</summary>

Order by exposure: TLS in front of the gateways and query API, SASL and ACLs on Kafka (the DLQ holds original
payloads), authentication on the admin port or a network policy that limits it to the monitoring namespace,
separate database roles (query read-only as a role, not a session default), token rotation. Then replication
(three brokers, min ISR 2) and database backups. Say which items the chart's NetworkPolicy already sketches and
that none of it was tested on a cluster.

</details>

**Exercise.** Pick two rows of the threat model's mitigation table and run their evidence tests.

**Verify.**

```bash
go test -count=1 -run 'TestPublicAPIDoesNotServePprof' -v ./internal/ingress/
go test -count=1 -run 'TestPprofOnlyWhenEnabled' -v ./internal/lifecycle/
```
