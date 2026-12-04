# Ingestion gateway

Code: [`internal/ingress`](../../internal/ingress), [`internal/auth`](../../internal/auth),
[`internal/ratelimit`](../../internal/ratelimit), API: [OpenAPI](../../api/openapi/streamforge.v1.yaml) and
[protobuf](../../api/proto/streamforge/v1/ingest.proto).

## Request path

```mermaid
sequenceDiagram
  participant C as Client
  participant G as Gateway
  participant K as Kafka (sf.raw.v1)
  C->>G: POST /v1/events (Bearer token, event_id E)
  G->>G: authenticate → principal (tenant T, scopes)
  G->>G: in-flight slot? rate tokens for T and global?
  G->>G: strict decode, admit: tenant=T, received_at=now, canonical payload
  G->>K: produce key=partition_key, acks=all (detached from client cancel, bounded by publish_timeout)
  K-->>G: ack (partition, offset)
  G-->>C: 202 accepted
  Note over C,G: timeout after send → 504 outcome_unknown → client retries with the SAME event_id
```

## What an acknowledgement means

`202` / `accepted` = the broker acknowledged the record under the producer durability policy. It does **not** mean
processed, aggregated or queryable. Nothing is acknowledged from a volatile in-process queue.

| Situation | Single event | Batch element | Client action |
|-----------|--------------|---------------|---------------|
| broker ack | 202 | `accepted` | done |
| validation failure | 400 / 413 / 422 | `rejected` + code | fix, resend same ID |
| broker failed before write | 503 + Retry-After | `rejected`, `broker_unavailable`, retryable | retry same ID |
| write outcome unknown (timeout after send) | 504 `outcome_unknown` | `unknown` | retry same ID |
| rate limit / in-flight bound | 429 + Retry-After | whole request | back off, retry |
| draining | 503 `shutting_down` | whole request | retry elsewhere/later |

Batches are not atomic. A client that disconnects after publishing started does not cancel the publish
(`context.WithoutCancel`, bounded by `publish_timeout`); it simply never sees the answer and retries with the same ID,
which downstream deduplication absorbs (tested: `TestClientDisconnectDoesNotCancelPublish`).

## Authentication and tenancy

- Bearer tokens map to a principal `(subject, tenant, scopes)`. Only SHA-256 hashes are configured
  (`tokens_file`, a mounted secret); `streamforge auth gen-token` creates a token and its file entry.
- Scopes: `ingest`, `query`, `admin` (replay/DLQ). Ingest requires `ingest`.
- Tenant identity is taken from the principal. A body `tenant_id` must match or the event is rejected with
  `tenant_mismatch`. The tenant is part of the partition key, event identity, semantic hash and every state key.
- Tokens are never accepted as CLI flags, never logged, and never written into envelopes.
- JWT/OIDC validation is not implemented (planned, optional); TLS termination is expected in front of the gateway
  for non-local use. gRPC clients can use TLS (`send -grpc-tls`); plaintext is for loopback development only.

## Bounds

| Bound | Default | Effect when exceeded |
|-------|---------|----------------------|
| single body | 68 KiB (64 KiB payload + envelope) | 413 before buffering more |
| batch body / events | 4 MiB / 500 | 413 |
| compressed bodies | refused | 415 (no decompression path exists) |
| in-flight requests | 256 | 429 `overloaded` (no queueing) |
| tenant / global rate | 2000/s burst 4000 / 10000/s burst 20000 | 429 `rate_limited` + Retry-After |
| tracked tenant buckets | 10000, idle TTL 10 min | 429 when exhausted |
| server timeouts | header 5s, read 15s, write 20s, idle 60s | connection closed |
| gRPC message | 4 MiB | `ResourceExhausted` from gRPC |

Rate limits are **process-local**: N replicas admit up to N × the configured global rate. No cluster-wide quota is claimed.
