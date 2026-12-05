# Local quickstart

From a fresh clone to three increasingly complete runs:

1. the native demo: the pipeline in one process, no Docker;
2. the integration stack: real Kafka and PostgreSQL, the integration test suite, then teardown;
3. the full compose stack: the five services as containers, Prometheus and Grafana, and the query API.

Every command below exists in this repository. Outputs shown are from one local run and are examples, not
measurements. Status and limits of each profile: [deployment profiles](../deploy/profiles.md).

## Prerequisites

| Needed for | Requirement |
|------------|-------------|
| all steps | Go 1.27.x; a bash shell (Git Bash on Windows, which is the tested setup) |
| steps 2 and 3 | Docker with Compose (tested: Docker Desktop with the WSL2 backend) |
| step 3 | `python` on `PATH` (the smoke script uses it for the disk check and the Prometheus target check); free disk at or above the reserve (below) |

`source scripts/env.sh` keeps Go's build and module caches inside the repository (`.cache/`) and sets
`GOTOOLCHAIN=local`, so no other Go version is downloaded. It picks up a Go SDK at `~/sdk/go1.27.4` if one
is there, `SF_GOROOT` if set, and otherwise the `go` on `PATH`.

```bash
git clone <repository-url> StreamForge
cd StreamForge
source scripts/env.sh
go build ./...
go test ./...
go run ./cmd/streamforge doctor        # read-only environment checks
go run ./cmd/streamforge help          # every command
```

`doctor` exits non-zero if any check fails. On a host with less free disk than the 30 GiB reserve it
reports `fail  disk ... headroom=-0.2GiB` (as in the M18 clean-clone run); steps 1 and 2 still work, and
step 3 needs the reserve lowered explicitly (below).

`streamforge` is not installed on `PATH`. Use `go run ./cmd/streamforge`, or build once with
`go build -o bin/ ./cmd/streamforge` and call `bin/streamforge`.

## 1. Native demo (no Docker)

```bash
go run ./cmd/streamforge demo native
```

It generates a synthetic workload (default 2,000 events, 5 % exact resends, 3 % schema-invalid, plus a few
corrupt records written straight to the raw topic), runs it through the same admission checks the gateway
uses (`internal/schema`), the in-memory broker and the processor, and reconciles the counts. Output of one run with the defaults:

```text
synthetic in-process run (memory broker); not a performance or real-broker result

generated:            duplicate=98 invalid=52 normal=1850
admission accepted:   1948 (unique identities 1850)
admission rejected:   invalid_payload=52
raw topic records:    1952 (includes injected faults)
processor outcomes:   ACCEPTED=1948 FILTERED=0 REJECTED=2 TERMINAL_ERROR=2
topic records:        sf.dlq.v1=2 sf.normalized.v1=1948 sf.quarantine.v1=2 sf.raw.v1=1952
unique normalized ids 1850 (duplicates share a derived id; aggregation dedups them)
remaining lag:        0
transform version:    v1+c0fcc8740062
```

The 98 resends are accepted again (the client cannot know they are duplicates), and their normalized
records share a derived ID, so downstream deduplication counts 1,850 unique events. The 2 undecodable
records go to quarantine and the 2 unknown schema versions to the DLQ.

Flags: `-events`, `-seed`, `-partitions`, `-duplicates`, `-invalid`, `-inject-corrupt`,
`-inject-unknown-version`, `-json`. `scripts/test/demo-check.sh` runs a bounded demo and checks its
accounting, as the Jenkins stage does.

## 2. Integration stack (Kafka and PostgreSQL, then removed)

```bash
scripts/test/integration.sh
```

With no argument (`all`), the script:

1. generates the local PostgreSQL password into `tmp/pg-password` (gitignored, never printed) with
   `scripts/dev/pg-password.sh`;
2. starts an isolated compose project, `streamforge-it`, with Kafka 4.4.0 on `127.0.0.1:19092` and
   PostgreSQL 18.7 on `127.0.0.1:15432`, and waits for both to be healthy;
3. runs `go test -tags integration ./...` against them;
4. checks restart durability (write, restart PostgreSQL, read back) and a backup and restore round trip;
5. removes the project's containers and volumes, even if a step failed.

The first run pulls `apache/kafka:4.4.0` (705 MB) and `postgres:18.7-alpine` (434 MB). Sub-commands for
working against a running stack:

```bash
scripts/test/integration.sh up                       # start and wait for health
scripts/test/integration.sh test ./internal/state/...  # tests against the running stack
scripts/test/integration.sh durability
scripts/test/integration.sh backup
scripts/test/integration.sh down                     # remove this project's containers and volumes
```

To keep a long-lived Kafka and PostgreSQL stack instead, see [local stack](../development/local-stack.md).

## 3. Full compose stack

```bash
SF_SMOKE_KEEP=1 scripts/dev/compose-smoke.sh
```

The smoke script uses its own compose project (`streamforge-smoke`). It:

1. refuses to start if free disk is below the reserve: `SF_SMOKE_RESERVE_GIB`, else `SF_BENCH_RESERVE_GIB`,
   else 30 GiB. Lower it explicitly if you accept less headroom. The load generator checks the same reserve
   again after the image build; if it refuses, the script prints why, exits 1 and leaves the stack running;
2. builds `bin/streamforge` and the `streamforge:dev` image;
3. writes tokens for `tenant-a` into `tmp/compose/` (an ingest token, and an admin token with the `admin`
   and `query` scopes in `tmp/compose/admin-token`) and a Grafana admin password;
4. starts the `core`, `state`, `app` and `observability` profiles (9 containers) and waits until they are
   healthy;
5. sends 30 s of load at 500 events/s through the containerized gateway, runs `streamforge accounting` on
   every accepted event, asks the query API for `pipeline-status`, and checks that Prometheus scrapes all
   five services;
6. writes its evidence to `tmp/compose/smoke-<time>/` and, with `SF_SMOKE_KEEP=1`, leaves the stack running.

The first run pulls the Kafka, PostgreSQL, Prometheus and Grafana images and the Go builder image; Grafana
is the largest at 1.9 GB (sizes in [deployment profiles](../deploy/profiles.md#observed-resources-measured)).
`SF_SMOKE_OBSERVABILITY=0` skips Prometheus and Grafana. Measured results of this script are in [deployment profiles](../deploy/profiles.md#smoke-test).

Every published port binds to `127.0.0.1`:

| Endpoint | Address |
|----------|---------|
| Grafana (anonymous viewer; admin password in `tmp/compose/grafana-admin-password`) | http://127.0.0.1:13000 |
| Query API | http://127.0.0.1:18081 |
| Ingest REST / gRPC | http://127.0.0.1:18080 / 127.0.0.1:18090 |
| Prometheus | http://127.0.0.1:19090 |
| Admin listeners (ingest, processor, aggregator, sink, query) | 127.0.0.1:19181 to 19185 |

In Grafana, the seven provisioned dashboards are named `StreamForge / Pipeline Overview`, `Stream Health`,
`Processing`, `Event-Time Windows`, `Reliability`, `Storage` and `Go Runtime`. Each panel group links to its
runbook.

### Query the API

```bash
curl -sS -H "Authorization: Bearer $(cat tmp/compose/admin-token)" \
  "http://127.0.0.1:18081/v1/analytics/windows?metric=cpu_pct&limit=1"
```

The response has this shape. It is **illustrative**, built from the `Window` and `Meta` schemas of
[api/openapi/query.v1.yaml](../../api/openapi/query.v1.yaml); your values and times will differ:

```json
{
  "data": [
    {
      "aggregation_key": "infra.health|host-3",
      "event_type": "infra.health",
      "entity": "host-3",
      "metric": "cpu_pct",
      "window_start": "2026-12-05T04:10:00Z",
      "window_end": "2026-12-05T04:11:00Z",
      "window_size_ms": 60000,
      "revision": 12,
      "status": "provisional",
      "count": 12,
      "sum": "604.180000",
      "min": "3.210000",
      "max": "97.440000",
      "mean": "50.348333"
    }
  ],
  "next_cursor": "<opaque cursor>",
  "meta": {
    "backend": "projection",
    "stage": "agg.v2",
    "tenant_id": "tenant-a",
    "as_of": "2026-12-05T04:12:03.512Z",
    "last_projected_at": "2026-12-05T04:11:41.208Z",
    "rows": 1
  }
}
```

Why the window is `provisional` with `revision` equal to `count`: a window becomes final only once its
stream's watermark passes its end by `allowed_lateness` (default 1 min, plus `out_of_order` 10 s). A 30 s load
never gets there. Once final, `revision` is `count + 1` ([event time](../architecture/event-time.md#revisions)).
Add `&backend=state` to read the authoritative state instead of the projection, and pass `cursor=<next_cursor>`
for the next page.

The sample client does the same and can follow every page:

```bash
SF_TOKEN_FILE=tmp/compose/admin-token bin/streamforge query -url http://127.0.0.1:18081 windows metric=cpu_pct limit=10
SF_TOKEN_FILE=tmp/compose/admin-token bin/streamforge query -url http://127.0.0.1:18081 pipeline-status
```

All endpoints and error codes: [API reference](../api.md#query).

### Stop it

```bash
scripts/dev/compose-smoke.sh down
```

This removes the smoke project's containers and volumes and nothing else. Images and `tmp/compose/` stay.

## Where next

- [Architecture overview](../architecture/overview.md)
- [Delivery semantics](../architecture/delivery-semantics.md): what a `202` does and does not mean
- [Runbooks](../runbooks/README.md), starting from the alerts in [SLOs](../architecture/slo.md)
