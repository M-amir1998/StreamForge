# Kubernetes

StreamForge ships a Helm chart, [`deploy/helm/streamforge`](../../deploy/helm/streamforge/), for the five
services against an external Kafka and PostgreSQL.

**State it plainly in an interview: the chart was rendered and validated, never installed.**
`scripts/dev/helm-check.sh` ran `helm lint --strict`, `helm template` and `kubeconform -strict` (Kubernetes
1.31): 13 resources valid with default values, and five unsafe values refused by `values.schema.json`. No
cluster was set up. Probes, NetworkPolicy enforcement, rolling updates and PDBs have not run anywhere
([deployment profiles: Helm chart](../deploy/profiles.md#helm-chart-profile-e)).

Everything on this page is therefore about the *design* of the chart and the code it relies on.

## 1. Probes

**Idea.** Kubernetes has three probes:

- **startup:** has the process finished starting? Until it passes, the other two do not run.
- **readiness:** should this pod receive traffic now? On failure the pod is removed from Service endpoints,
  not restarted.
- **liveness:** is the process wedged? On failure the kubelet restarts the container.

The classic mistake is a liveness probe that checks dependencies. When the database goes down, every pod is
restarted in a loop, which fixes nothing and adds load during recovery.

**In the code.**

- `lifecycle.AdminMux` ([`internal/lifecycle/admin.go`](../../internal/lifecycle/admin.go)): `/healthz` returns
  `ok` if the process can serve HTTP; `/readyz` runs every registered check with a 2 s timeout and answers 503
  if any fails.
- The chart: startup and readiness use `/readyz`, liveness uses `/healthz`
  ([`templates/deployment.yaml`](../../deploy/helm/streamforge/templates/deployment.yaml)). Values: startup every
  5 s up to 36 failures (3 min, covering topic provisioning and migrations); readiness every 5 s, 3 failures;
  liveness every 10 s, 6 failures; 3 s timeouts ([`values.yaml`](../../deploy/helm/streamforge/values.yaml)).

**Question.** During failure study F (on Compose, not Kubernetes), which services became not ready when
PostgreSQL stopped, and what would Kubernetes have done with those pods under this chart?

<details>
<summary>Expected reasoning</summary>

- Measured: the aggregator, sink and query reported not ready; ingest and the processor, which do not use the
  database, stayed ready. When Kafka stopped, ingest, processor, aggregator and sink became not ready; query,
  which reads only PostgreSQL, stayed ready
  ([failure results: readiness during the outages](../benchmarks/failure-results.md#readiness-during-the-outages)).
- Under the chart, those pods would have been removed from their Service's endpoints and *not restarted*,
  because liveness checks only the process. They would return to
  endpoints when `/readyz` passed again. This is design reasoning; the chart was never installed.

</details>

**Exercise.** Readiness is not ownership. Failure study D3 found that a restarted consumer was ready after
about 2 s but consumed again only after the dead member's 15 s session expired. Design a `/readyz` check for
consumers that reflects partition ownership, then argue why you might *not* want it (hint: a member with no
partitions because there are more members than partitions is healthy).

**Verify.**

```bash
go test -count=1 -run 'TestRunIngestLifecycle|TestRunProcessorLifecycle' -v ./internal/app/
go test -count=1 -run 'TestHealthExitsZeroOnlyOn200|TestHealthRefusesNonLoopbackURLs' -v ./cmd/streamforge/
scripts/dev/helm-check.sh   # (Docker) lint, render, schema refusals, kubeconform
```

## 2. Requests and limits

**Idea.** A *request* is what the scheduler reserves for the pod; a *limit* is the most it may use. Above its
memory limit a container is OOM-killed. Above its CPU limit it is throttled, which shows up as latency, not as
an error. Requests that are too low pack nodes until they contend; limits that are too low cause kills or
throttling under bursts.

**In the code.**

- Requests: 50–100m CPU and 32–64 MiB memory per service; limits: 1 CPU and 256 MiB for every service
  ([`values.yaml`](../../deploy/helm/streamforge/values.yaml)).
- Each pod has a 64 MiB `emptyDir` at `/tmp` with a size limit.
- What memory bounds the code enforces: consumer queues (`HighWatermark + MaxPoll` records per partition), the
  gateway's in-flight bound, the trace file size, the log repeat limiter.
- Measured on Compose: idle services used 10.6–16.4 MiB after the smoke run
  ([profiles: observed resources](../deploy/profiles.md#observed-resources-measured)); under failure study C's
  overload, the largest resident memory was the aggregator's 80.6 MiB
  ([failure results C](../benchmarks/failure-results.md#c-backpressure)).

**Question.** Is 256 MiB the right memory limit for the aggregator?

<details>
<summary>Expected reasoning</summary>

- The evidence: 80.6 MiB peak under study C's overload on one laptop, with its configuration (4 partitions,
  `high_watermark` 5000, `max_poll` 1000). Memory per partition is bounded by `high_watermark + max_poll`
  records, so the bound scales with *owned partitions* and record size, not with traffic.
- So 256 MiB gives roughly 3× headroom *for that configuration*. A pod that owns more partitions, or larger
  records (`-pad-bytes` was never swept), needs the estimate redone: partitions × (high watermark + max poll) ×
  record size, plus the Go runtime's overhead.
- One measurement is not a distribution. Before production you would load-test with the target partition count
  and record size and watch `go_memstats_heap_inuse_bytes` (alert `StreamForgeHighMemory` at 512 MiB).

</details>

**Exercise.** Go does not read the container's memory limit by itself; `GOMEMLIMIT` makes the garbage collector
work harder as the heap approaches a soft limit. Decide whether you would set `GOMEMLIMIT` in `extraEnv` for a
256 MiB limit, and to what value. (The repository does not set it.)

**Verify.**

```bash
go test -count=1 -run TestOverloadIsBoundedAndRecovers -v ./internal/e2e/
go test -count=1 -run TestRuntimeBackpressurePausesAndResumes -v ./internal/consumer/
```

## 3. Scaling

**Idea.** Stateless HTTP services scale horizontally behind a Service. Kafka consumers scale only up to the
number of partitions: each partition has one owner in a group, so extra members stand by. Autoscaling on CPU
fits the first kind; for consumers, lag is the better signal, and the ceiling is the partition count.

**In the code.**

- `values.yaml` says it directly: "consumer parallelism is bounded by the topic's partitions; more replicas
  than partitions only stand by." Topics have 4 partitions locally, and partition counts are never changed in
  place (`kafka.Admin.EnsureTopics` refuses with `ErrPartitionMismatch`).
- No autoscaler is provided.
- A PodDisruptionBudget (`maxUnavailable: 1`) is rendered only for services with more than one replica: with a
  single replica it would block node drains
  ([`templates/policy.yaml`](../../deploy/helm/streamforge/templates/policy.yaml)).
- Rolling update: `maxUnavailable: 1`, `maxSurge: 0`. `terminationGracePeriodSeconds` is 30, longer than every
  service's shutdown timeout, so consumers drain and commit before the kubelet kills them.
- Ingest and query rate limits are per process: N gateway replicas admit up to N times the global rate.

**Question.** You set the processor to 8 replicas with 4 partitions and add a CPU-based HorizontalPodAutoscaler.
What happens under load?

<details>
<summary>Expected reasoning</summary>

- Only 4 replicas own partitions; the other 4 are idle members. Their CPU is near zero, which lowers the average
  CPU the HPA sees, so it may *scale down* while the 4 busy pods are saturated, causing rebalances in the middle
  of the load.
- Every scale event is a rebalance: partitions are revoked, drained and reassigned. With cooperative-sticky only
  moved partitions pause, but each move still costs a drain and a commit.
- Better: size replicas to at most the partition count, raise `lanes` for a processor-bound workload, and if
  autoscaling, use consumer lag (records ÷ input rate = seconds behind) with a max replica count equal to the
  partitions.

</details>

**Exercise.** With `maxSurge: 0` and one ingest replica, what does a client see during a rolling update? List
what would have to change (replicas, PDB, readiness gate) to update with no refused requests, and what the
client's retry with stable IDs already covers.

**Verify.**

```bash
scripts/dev/helm-check.sh   # (Docker) renders 3 processors and 2 aggregators among its cases
go test -count=1 -run 'TestRunProcessorRejectsDrainBeyondRebalance' -v ./internal/app/
```
