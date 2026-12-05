# Deployment profiles

StreamForge runs in modular profiles. A profile adds only what a task needs, and nothing requires the full
stack. Every figure on this page that is marked *measured* comes from the run named next to it, on the
development machine:

- Windows 11 Pro, Docker Desktop with the WSL2 backend (Docker Engine 29.8.1, Compose 5.5.1);
- 13th Gen Intel Core i5-1335U, 15.6 GB RAM, CPU only.

Untested profiles are labelled as such.

| Profile | What runs | How | Status |
|---------|-----------|-----|--------|
| A native | Go core with the in-memory broker, state and sink | `streamforge demo native`, `go test ./...` | tested (unit and simulation suites); no Docker, no network |
| B minimal | Kafka + PostgreSQL in compose; services as local processes | `docker compose --profile core --profile state up -d`, then `streamforge serve <service>` | tested (integration suite, Studies A–J) |
| B containers | as B, with the five services as containers too | compose profiles `core`, `state`, `app` | tested: `scripts/dev/compose-smoke.sh` |
| C analytics | ClickHouse projection | — | **not built**: the projection runs on PostgreSQL (see [analytics](../architecture/analytics.md)) |
| D observability | Prometheus + Grafana, provisioned from generated files | compose profile `observability` | tested: `scripts/dev/compose-smoke.sh`, [screenshots](#grafana-screenshots) |
| E Kubernetes | Helm chart `deploy/helm/streamforge` | `helm install` against an existing cluster | **rendered and schema-validated only** (`scripts/dev/helm-check.sh`); never installed on a cluster here |

## Container image

`Dockerfile`, multi-stage:

| | |
|---|---|
| builder | `golang:1.27.4-bookworm`, pinned by digest (the same Go as `scripts/env.sh`), `CGO_ENABLED=0`, `-trimpath`, version and revision linked in |
| runtime | `scratch`: the static binary, CA certificates and the default configs (`/etc/streamforge/*.json`) |
| user | `65532:65532`, numeric, non-root |
| filesystem | needs no writable path; compose and Helm mount the root read-only |
| health checks | `streamforge health -url http://127.0.0.1:<admin>/readyz`. It accepts loopback HTTP URLs only, since the image has no shell or curl |
| size | **38 MB** (measured, `docker image ls`) |
| build context | `.dockerignore` admits only `go.mod`, `go.sum`, `api/`, `cmd/`, `internal/` and `configs/local/`. Tests, caches, results, `tmp/` and Git metadata never enter the image |

```bash
docker build -t streamforge:dev --build-arg REVISION=$(git rev-parse HEAD) .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges streamforge:dev version -json
```

## Compose profiles

`compose.yaml` holds four profiles. Every host port binds to `127.0.0.1`.

| Profile | Containers | Limits (memory / CPU) |
|---------|------------|-----------------------|
| `core` | Kafka 4.4.0, KRaft, one node | 1 GiB / 2 |
| `state` | PostgreSQL 18.7 (alpine, by digest) | 512 MiB / 1 |
| `app` | ingest, processor, aggregator, sink, query (image above) | 256 MiB / 1 each |
| `observability` | Prometheus v3.13.5 and Grafana 13.2.7 (distroless), both by digest | 512 MiB / 1 and 384 MiB / 1 |

**`app` containers.**

- **Hardening.** Each runs as `65532:65532` with `read_only: true`, `cap_drop: [ALL]` and
  `no-new-privileges`.
- **Secrets.** Each gets only the secrets it needs, as files: the PostgreSQL password for the aggregator,
  sink and query; the hashed token list for ingest and query. Nothing secret is in the environment.
- **Listeners.** Inside the container the listeners bind all interfaces (`SF_ALLOW_PUBLIC_BIND=true`); the
  published ports bind to loopback.
- **Start order** follows health checks: Kafka, then ingest (provisions topics), processor, PostgreSQL and
  aggregator (migrates the state schema), sink (migrates the projection), query (read-only).
- **Stopping.** `stop_grace_period` is 30 s, longer than any service's `shutdown_timeout`, so a stop drains
  and commits.

**`observability` containers.**

- Prometheus scrapes the `app` containers by service name, from generated targets
  (`deploy/observability/prometheus/targets-compose/`, rendered by `internal/obsgen` like the rest).
- Grafana provisions the data source and the seven generated dashboards read-only. It allows anonymous
  viewers on loopback only, and its admin password is a secret file.
- **Plugin downloads are disabled.** With Grafana's default automatic plugin updates, the first smoke run
  found Grafana fetching a newer Prometheus plugin from grafana.com at start. It could not replace the
  bundled one on the read-only filesystem and was left with no Prometheus plugin ("plugin not
  registered"). `GF_PLUGINS_PREINSTALL_DISABLED` and `GF_PLUGINS_PREINSTALL_AUTO_UPDATE=false` turn that
  off, and the bundled plugins are used.

**Kafka and PostgreSQL** use their upstream images' own users and writable data directories, without
`cap_drop`. PostgreSQL's entrypoint needs root to set up its data directory. Hardening them further is
left to a deployment that owns those images; these are development dependencies.

### Smoke test

```bash
scripts/dev/compose-smoke.sh                 # build, up --wait, load, accounting, checks, down -v
SF_SMOKE_KEEP=1 scripts/dev/compose-smoke.sh # keep it running; later: scripts/dev/compose-smoke.sh down
```

The script uses its own compose project (`streamforge-smoke`) and ports, and removes only that project's
containers and volumes. The measured run is `tmp/compose/smoke-20261205T040945Z`, image
`5bf2a3a…-dirty` (the M16 changes before their commit, including the plan-cache fix below). It is local
evidence, not committed.

| Check | Result |
|-------|--------|
| all nine containers up; every one with a health check healthy | 44 s from `up` to healthy |
| app containers: user, read-only root, capabilities, no-new-privileges, privileged | `65532:65532`, `true`, `[ALL]`, `no-new-privileges:true`, `false` (`containers.txt`) |
| 30 s at 500 events/s through the containerized gateway (`20261205T041044Z-6043c9`) | 12,500 of 12,500 accepted in the measured window; p50 / p95 / p99 20.5 / 64.5 / 107.5 ms |
| accounting (warm-up included) | 15,000 accepted, 15,000 processed: zero loss |
| query API in its container | `pipeline-status` answers: 224 windows, 15,401 projected revisions, outbox empty |
| PostgreSQL statements over 500 ms (`log_min_duration_statement`); aggregator warnings; consumer retries | 0; 0; 0 |
| Prometheus | all five `streamforge-*` jobs up, label `profile=compose` |
| Grafana | `/api/health`: database ok, version 13.2.7 |

Gateway latency varied between the three smoke runs at the same rate: p99 66.6, 69.6 and 107.5 ms. The
slowest was the run right after an image rebuild. One run each is not enough to say more, and the cause
was not investigated.

**Found by the smoke run: a cached generic plan.** In the run before the fix
(`tmp/compose/smoke-20261205T040443Z`):

- 35 executions of the aggregator's inbox lookup took 0.5–2.6 s.
- One transaction hit the 5 s `tx_timeout` and was retried.
- Accounting was still exact.

The cause, reproduced in `psql`:

- pgx caches prepared statements, and after five executions PostgreSQL may keep a generic plan.
- The generic plan built while `sf_inbox` was empty is a nested loop that compares every inbox row with
  every key. With 15,000 rows it made 3.0 M comparisons per 200 keys: 381 ms on an idle database.
- The plan stays until the first autoanalyze, which came about 70 s after start, after the load had
  ended.

Every StreamForge connection now sets `plan_cache_mode=force_custom_plan`. The integration test
`TestNoGenericPlanFromAnEmptyTable` checks this: no generic plan after eight executions; it fails without
the setting. The run above has no slow statement.

### Observed resources (*measured*)

These are single `docker stats` readings taken at the end of the smoke run (`stats-idle.txt`), about
1 minute after its load. They are not peaks.

| Container | Limit | Memory, idle after the smoke load | CPU, idle |
|-----------|-------|-----------------------------------|-----------|
| ingest | 256 MiB | 16.3 MiB | 0.0% |
| processor | 256 MiB | 13.0 MiB | 0.4% |
| aggregator | 256 MiB | 16.4 MiB | 4.8% |
| sink | 256 MiB | 15.4 MiB | 0.4% |
| query | 256 MiB | 10.6 MiB | 0.0% |
| kafka | 1 GiB | 445 MiB | 6.8% |
| postgres | 512 MiB | 99 MiB | 0.5% |
| prometheus | 512 MiB | 45 MiB | 10.5% |
| grafana | 384 MiB | 303 MiB | 2.6% |

Grafana sits closest to its limit, at 79%. A deployment with more dashboards or users should raise it.

| Disk | Size |
|------|------|
| images: `streamforge:dev` | 38 MB |
| `apache/kafka:4.4.0` | 705 MB |
| `postgres:18.7-alpine` | 434 MB |
| `prom/prometheus:v3.13.5` | 362 MB |
| `grafana/grafana:13.2.7-distroless` | 1.9 GB; pulled in M16, free disk fell by 0.93 GB |
| Docker build cache after the image builds | 1.09 GB (module and build caches of the builder stage) |
| volumes after the smoke run | Kafka 9.2 MB, PostgreSQL 123 MB, Prometheus 72 KB; all removed by `down -v` |

The Grafana image is the largest single item. Without the `observability` profile, the container profiles
need about 1.2 GB of images.

### Grafana screenshots

These were captured from the compose stack with `scripts/render/grafana-screenshots.sh`, using headless
Chrome and a throwaway profile under `tmp/`. `scripts/render/demo-load.sh` drives the load. The run used an
uncommitted copy of that script with the same steps; the committed copy has not been run as such.

```bash
SF_SMOKE_KEEP=1 scripts/dev/compose-smoke.sh
scripts/render/demo-load.sh
scripts/render/grafana-screenshots.sh 2026-12-05T04:17:30Z 2026-12-05T04:23:00Z   # times from tmp/compose/demo-markers.txt
scripts/dev/compose-smoke.sh down
```

The run behind the screenshots:

- the window was 2026-12-05 04:17:30–04:23:00 UTC, on the image with the plan-cache fix;
- the demo run was `20261205T041751Z-b7b90b`: 240 s at 600 events/s with bursts to 1,500/s every 60 s;
- the sink container was stopped at 04:19:21 and started at 04:19:54;
- 172,500 of 172,500 events were accepted in the measured window, p99 68.6 ms. Accounting, warm-up
  included: 180,010 accepted, 180,010 processed.

They are in [`docs/assets/grafana/`](../assets/grafana/) and listed in
[`docs/assets/manifest.json`](../assets/manifest.json). The sink's lag shows the stop: its scrape target was
down while stopped, and its first reading afterwards was about 27,000 records, drained within the next
scrape. The processing dashboard shows no handler errors or retries.

During this demo, 30 PostgreSQL statements took 0.5–1.3 s, but none was the inbox lookup:

- They were commits and inserts.
- Several connections stalled at the same instant; for example, four commits of about 1.3 s each ended at
  04:18:11.86. A checkpoint was in progress then: it completed at 04:18:42, writing 3,066 buffers over
  221 s, and a WAL-triggered one started right after. The stalls' cause was not investigated.
- They caused no retries and no warnings.

The first screenshots were taken before the fix, on an earlier stack. They also showed aggregator retries.
That stack's logs were not inspected, so the retries are only likely to have the cause described under
[smoke test](#smoke-test).

## Helm chart (profile E)

`deploy/helm/streamforge` deploys the five services against an existing Kafka and PostgreSQL.

- **Pods.** One Deployment and one ClusterIP Service per service. No Ingress.
- **Security.** Non-root `65532`, `readOnlyRootFilesystem`, all capabilities dropped, `RuntimeDefault`
  seccomp, no service-account token. Each pod has a 64 MiB `emptyDir` at `/tmp`.
- **Secrets.** Referenced, never created: the PostgreSQL password and the hashed token list, mounted as
  files into only the pods that need them.
- **Probes.** The startup and readiness probes use `/readyz`, which includes the dependencies. The liveness
  probe uses `/healthz`, the process only, so a broker or database outage makes pods not ready rather than
  restarting them. `terminationGracePeriodSeconds` is 30, longer than the drain.
- **NetworkPolicy.** Default deny, then allows for the API ports, metrics scraping from a monitoring
  namespace, DNS, and the Kafka and PostgreSQL ports (optionally restricted to CIDRs).
- **PodDisruptionBudget** only for services with more than one replica.
- **Optional ServiceMonitor** that keeps the `streamforge-<service>` job names and the `traffic` label of
  the dashboards.
- **Replicas** beyond the topic's partition count only stand by. That is noted in `values.yaml`; no
  autoscaler is provided.
- **`values.schema.json`** refuses a writable root filesystem, root, a password inside a DSN, secret-looking
  names in `extraEnv`, and negative replicas.

```bash
scripts/dev/helm-check.sh   # helm lint --strict, helm template, schema refusals, kubeconform -strict (Kubernetes 1.31)
```

**Measured result:**

| Render | Resources | Result |
|--------|-----------|--------|
| default values | 13 | all valid |
| 3 processors, 2 aggregators, ServiceMonitor and a Kafka CIDR | 20 | 15 valid; 5 ServiceMonitors skipped (CRD, no schema) |

The five unsafe values above were refused. Helm 4.3.2 and kubeconform v0.8.0 ran from pinned images.

**Not tested:** an install on a cluster, NetworkPolicy enforcement, rolling updates, and the PDBs. No local
cluster (kind or k3d) was set up, so nothing here claims that the chart runs.

## Windows notes

- Docker Desktop's WSL2 backend was the only container runtime tested.
- Compose bind-mounts secret files with their host permissions. The hashed token list is made readable
  (0644) because the services run as uid 65532. It contains only token hashes; the plain tokens stay in
  `tmp/compose/` with mode 0600.
- Git Bash rewrites absolute container paths in `docker run` arguments. The scripts set
  `MSYS_NO_PATHCONV=1` where a container path is passed.
