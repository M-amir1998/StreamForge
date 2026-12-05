package obsgen

import "fmt"

// SLOTarget is the example ingest availability objective of the local
// profile (a target to alert against, not a measured achievement).
const SLOTarget = 0.99

// LatencyTargetSeconds is the example p95 ingest-to-commit objective.
const LatencyTargetSeconds = 30

// sloWindows are the windows of the multiwindow burn-rate alerts.
var sloWindows = []string{"5m", "30m", "1h", "6h"}

// Recordings returns the SLO recording rules. Every series keeps the
// traffic label, so synthetic and real traffic are never mixed.
func Recordings() []Recording {
	var out []Recording
	budget := 1 - SLOTarget
	for _, w := range sloWindows {
		out = append(out,
			Recording{"streamforge:ingest_events_eligible:rate" + w,
				fmt.Sprintf(`sum by (traffic) (rate(streamforge_ingest_events_total{outcome=~"accepted|unavailable|unknown"}[%s]))`, w)},
			Recording{"streamforge:ingest_events_failed:rate" + w,
				fmt.Sprintf(`sum by (traffic) (rate(streamforge_ingest_events_total{outcome=~"unavailable|unknown"}[%s]))`, w)},
			Recording{"streamforge:ingest_availability:ratio_rate" + w,
				fmt.Sprintf(`1 - streamforge:ingest_events_failed:rate%[1]s / streamforge:ingest_events_eligible:rate%[1]s`, w)},
			Recording{"streamforge:ingest_error_budget:burn_rate" + w,
				fmt.Sprintf(`(streamforge:ingest_events_failed:rate%[1]s / streamforge:ingest_events_eligible:rate%[1]s) / %[2]g`, w, budget)},
		)
	}
	return out
}

// Alerts returns the alerting rules. Probe-derived values are absent when
// unknown, so every alert on one is paired with an alert on the probe or
// the target itself: an unknown value never silences an alert.
func Alerts() []Alert {
	return []Alert{
		{Name: "StreamForgeTargetDown", Expr: `up{job=~"streamforge-.*"} == 0`, For: "2m", Severity: "page",
			Summary: "{{ $labels.job }} on {{ $labels.instance }} is not scraped", Description: "Prometheus cannot reach the service's /metrics.", Runbook: "service-down.md"},
		{Name: "StreamForgeNotReady", Expr: `streamforge_ready == 0`, For: "5m", Severity: "page",
			Summary: "{{ $labels.job }} reports not ready", Description: "The service is up but /readyz fails (starting, draining or a dependency is down).", Runbook: "service-down.md"},
		{Name: "StreamForgeTelemetryProbeFailing", Expr: `(streamforge_probe_up == 0) or (streamforge_probe_age_seconds > 300)`, For: "10m", Severity: "ticket",
			Summary: "probe {{ $labels.probe }} of {{ $labels.job }} has no fresh observation", Description: "Values the probe serves (lag, outbox, watermarks, disk) are stale or absent; alerts on them cannot fire.", Runbook: "telemetry-probes.md"},
		{Name: "StreamForgeBrokerUnavailable",
			Expr: `sum by (job) (rate(streamforge_broker_produce_records_total{outcome!="ok"}[5m])) > 0 and sum by (job) (rate(streamforge_broker_produce_records_total{outcome="ok"}[5m])) == 0`,
			For:  "2m", Severity: "page",
			Summary: "{{ $labels.job }} cannot publish to the broker", Description: "Every produce in the last 5 minutes failed or was ambiguous.", Runbook: "broker-down.md"},
		{Name: "StreamForgeIngestAvailabilityFastBurn",
			Expr: `streamforge:ingest_error_budget:burn_rate1h > 14.4 and streamforge:ingest_error_budget:burn_rate5m > 14.4`,
			For:  "2m", Severity: "page",
			Summary: "ingest is burning its error budget fast ({{ $labels.traffic }} traffic)", Description: fmt.Sprintf("Failed (unavailable or ambiguous) events exceed 14.4x the %g%% example objective's budget over 1h and 5m.", SLOTarget*100), Runbook: "broker-down.md"},
		{Name: "StreamForgeIngestAvailabilitySlowBurn",
			Expr: `streamforge:ingest_error_budget:burn_rate6h > 6 and streamforge:ingest_error_budget:burn_rate30m > 6`,
			For:  "15m", Severity: "ticket",
			Summary: "ingest is burning its error budget ({{ $labels.traffic }} traffic)", Description: "Failed events exceed 6x the budget over 6h and 30m.", Runbook: "broker-down.md"},
		{Name: "StreamForgeIngestLoadShedding",
			Expr: `sum by (job) (rate(streamforge_ingest_requests_refused_total{reason=~"overloaded|backpressured"}[5m])) > 1`,
			For:  "10m", Severity: "ticket",
			Summary: "ingest is refusing requests under overload", Description: "More than 1 request/s refused by the in-flight bound or producer backpressure for 10 minutes.", Runbook: "ingest-overload.md"},
		{Name: "StreamForgeConsumerLagHigh", Expr: `max by (job, group, topic) (streamforge_consumer_lag_records) > 10000`, For: "10m", Severity: "ticket",
			Summary: "{{ $labels.group }} is {{ $value }} records behind on {{ $labels.topic }}", Description: "Lag above 10000 records for 10 minutes.", Runbook: "consumer-lag.md"},
		{Name: "StreamForgeConsumerLagUnknown", Expr: `min by (job, group, topic) (streamforge_consumer_lag_known) == 0`, For: "10m", Severity: "ticket",
			Summary: "lag of {{ $labels.group }} is unknown", Description: "Some partition's committed or end offset cannot be read.", Runbook: "broker-down.md"},
		{Name: "StreamForgeHandlerFailing",
			Expr: `max by (job, group) (streamforge_consumer_partitions{state="failing"}) > 0 and max by (job, group) (streamforge_consumer_oldest_queued_seconds) > 300`,
			For:  "5m", Severity: "page",
			Summary: "{{ $labels.group }} is retrying a failing batch", Description: "A partition's handler keeps failing and its oldest record is older than 5 minutes: nothing behind it commits.", Runbook: "high-error-rate.md"},
		{Name: "StreamForgeSinkStalled",
			Expr: `max by (job, group) (streamforge_consumer_lag_records{job="streamforge-sink"}) > 0 and sum by (job, group) (rate(streamforge_consumer_events_total{job="streamforge-sink",event="handled"}[10m])) == 0`,
			For:  "10m", Severity: "page",
			Summary: "the sink has lag but handles nothing", Description: "Aggregate revisions are waiting and the sink handled no record in 10 minutes.", Runbook: "slow-sink.md"},
		{Name: "StreamForgeProcessingLatencyHigh",
			Expr: fmt.Sprintf(`histogram_quantile(0.95, sum by (le, job) (rate(streamforge_aggregator_ingest_to_commit_seconds_bucket[10m]))) > %d`, LatencyTargetSeconds),
			For:  "10m", Severity: "ticket",
			Summary: "p95 ingest-to-commit latency is above the example objective", Description: fmt.Sprintf("p95 above %d s for 10 minutes.", LatencyTargetSeconds), Runbook: "consumer-lag.md"},
		{Name: "StreamForgeOutboxBacklog", Expr: `max by (job) (streamforge_outbox_oldest_pending_seconds) > 120`, For: "5m", Severity: "page",
			Summary: "window revisions wait {{ $value }}s for publication", Description: "The oldest unpublished outbox row is older than 2 minutes.", Runbook: "outbox-backlog.md"},
		{Name: "StreamForgeOutboxParked", Expr: `max by (job) (streamforge_outbox_parked_rows) > 0`, For: "5m", Severity: "ticket",
			Summary: "the broker refused outbox rows permanently", Description: "Parked rows are not published until an operator acts.", Runbook: "outbox-backlog.md"},
		{Name: "StreamForgeAPIErrorRate",
			Expr: `sum by (job, server) (rate(streamforge_http_requests_total{code=~"5.."}[5m])) / sum by (job, server) (rate(streamforge_http_requests_total[5m])) > 0.05`,
			For:  "5m", Severity: "page",
			Summary: "{{ $labels.server }} API answers over 5% with 5xx", Description: "Server errors above 5% of requests for 5 minutes.", Runbook: "high-error-rate.md"},
		{Name: "StreamForgeStateStoreErrors",
			Expr: `sum by (job) (rate(streamforge_aggregator_errors_total{kind="store"}[5m])) > 0 or sum by (job) (rate(streamforge_sink_errors_total{kind="store"}[5m])) > 0`,
			For:  "5m", Severity: "page",
			Summary: "{{ $labels.job }} cannot commit to PostgreSQL", Description: "Batches fail on the database for 5 minutes; their partitions retry and stop committing.", Runbook: "db-failure.md"},
		{Name: "StreamForgeDBPoolSaturated",
			Expr: `sum by (job, pool) (rate(streamforge_db_pool_empty_acquire_wait_seconds_total[5m])) > 0.5`,
			For:  "10m", Severity: "ticket",
			Summary: "{{ $labels.job }} waits for {{ $labels.pool }} connections", Description: "Callers spend more than 0.5 s per second waiting for a pool connection.", Runbook: "db-failure.md"},
		{Name: "StreamForgeDeadLetterRate",
			Expr: `(sum by (job) (rate(streamforge_processor_records_total{outcome=~"dead_lettered|quarantined"}[10m])) or sum by (job) (rate(streamforge_aggregator_events_total{outcome=~"conflict|invalid|future_event_time|late|state_rejected"}[10m])) or sum by (job) (rate(streamforge_sink_revisions_total{outcome=~"invalid|divergent"}[10m]))) > 0.1`,
			For:  "10m", Severity: "ticket",
			Summary: "{{ $labels.job }} dead-letters {{ $value }} records/s", Description: "More than 0.1 records/s go to the DLQ or quarantine for 10 minutes.", Runbook: "dlq.md"},
		{Name: "StreamForgeDeadLetterPublishFailing",
			Expr: `sum by (job) (rate(streamforge_aggregator_errors_total{kind="dlq"}[5m])) > 0 or sum by (job) (rate(streamforge_sink_errors_total{kind="dlq"}[5m])) > 0`,
			For:  "5m", Severity: "page",
			Summary: "{{ $labels.job }} cannot publish dead letters", Description: "The stage fails closed: partitions stop until the DLQ accepts.", Runbook: "dlq.md"},
		{Name: "StreamForgeSlowQueries",
			Expr: `histogram_quantile(0.95, sum by (le, job) (rate(streamforge_http_request_duration_seconds_bucket{server="query"}[5m]))) > 1`,
			For:  "10m", Severity: "ticket",
			Summary: "p95 query latency above 1 s", Description: "Analytics API p95 above 1 s for 10 minutes.", Runbook: "slow-query.md"},
		{Name: "StreamForgeDiskReserve",
			Expr: `min by (job, instance) (streamforge_disk_free_bytes) < max by (job, instance) (streamforge_disk_reserve_bytes)`,
			For:  "5m", Severity: "page",
			Summary: "free disk of {{ $labels.job }} is below its reserve", Description: "Free bytes on disk_path's filesystem are below disk_reserve_bytes.", Runbook: "disk-reserve.md"},
		{Name: "StreamForgeHighMemory", Expr: `max by (job, instance) (go_memstats_heap_inuse_bytes) > 512 * 1024 * 1024`, For: "10m", Severity: "ticket",
			Summary: "{{ $labels.job }} heap above 512 MiB", Description: "Example threshold for the local profile; set it below the container memory limit.", Runbook: "high-memory.md"},
	}
}
