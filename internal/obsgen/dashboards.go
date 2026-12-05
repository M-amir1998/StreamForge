package obsgen

import "fmt"

func ts(title, unit, desc, runbook string, targets ...Target) Panel {
	return Panel{Title: title, Unit: unit, Description: desc, Runbook: runbook, Targets: targets}
}

func stat(title, unit, desc, runbook string, targets ...Target) Panel {
	p := ts(title, unit, desc, runbook, targets...)
	p.Stat = true
	return p
}

func q(expr, legend string) Target { return Target{Expr: expr, Legend: legend} }

// quantiles returns p50/p95/p99 of a histogram, aggregated by le and by,
// never averaged across instances.
func quantiles(metric, matchers, by string) []Target {
	var out []Target
	for _, p := range []string{"0.5", "0.95", "0.99"} {
		out = append(out, q(fmt.Sprintf(`histogram_quantile(%s, sum by (le, %s) (rate(%s_bucket{%s}[RANGE])))`, p, by, metric, matchers),
			fmt.Sprintf("p%s {{%s}}", p[2:], by)))
	}
	out[0].Legend = "p50 {{" + by + "}}"
	return out
}

// Dashboards returns the provisioned dashboards.
func Dashboards() []Dashboard {
	return []Dashboard{pipelineOverview(), streamHealth(), processing(), eventTime(), storage(), goRuntime(), reliability()}
}

func pipelineOverview() Dashboard {
	return Dashboard{UID: "sf-pipeline-overview", Title: "StreamForge / Pipeline Overview",
		Description: "Event rates and outcomes at every stage, and service readiness.",
		Rows: []Row{
			{"Readiness", []Panel{
				stat("Scrape target up", "short", "1 when Prometheus reached the service's /metrics.", "service-down.md",
					q(`up{job=~"streamforge-.*",SEL}`, "{{job}} {{instance}}")),
				stat("Ready", "short", "1 while the service reports ready (/readyz without dependency checks).", "service-down.md",
					q(`min by (job) (streamforge_ready{SEL})`, "{{job}}")),
			}},
			{"Ingest", []Panel{
				ts("Ingest events by outcome", "ops", "accepted: acknowledged by the broker; rejected: invalid; unavailable: broker refused (retryable); unknown: ambiguous.", "broker-down.md",
					q(`sum by (outcome) (rate(streamforge_ingest_events_total{SEL}[RANGE]))`, "{{outcome}}")),
				ts("Ingest requests refused", "reqps", "Refused before admission: rate_limited (tenant quota), overloaded (in-flight bound), backpressured (producer buffer).", "ingest-overload.md",
					q(`sum by (reason) (rate(streamforge_ingest_requests_refused_total{SEL}[RANGE]))`, "{{reason}}")),
				ts("Ingest API requests", "reqps", "HTTP requests by route pattern and status; gRPC by method and code.", "high-error-rate.md",
					q(`sum by (route, code) (rate(streamforge_http_requests_total{server="ingest",SEL}[RANGE]))`, "{{route}} {{code}}"),
					q(`sum by (method, code) (rate(streamforge_grpc_requests_total{SEL}[RANGE]))`, "{{method}} {{code}}")),
			}},
			{"Stages", []Panel{
				ts("Processor records by outcome", "ops", "", "dlq.md",
					q(`sum by (outcome) (rate(streamforge_processor_records_total{SEL}[RANGE]))`, "{{outcome}}")),
				ts("Aggregator events by outcome", "ops", "applied changed window state; duplicate was already applied.", "dlq.md",
					q(`sum by (outcome) (rate(streamforge_aggregator_events_total{SEL}[RANGE]))`, "{{outcome}}")),
				ts("Sink revisions by outcome", "ops", "", "slow-sink.md",
					q(`sum by (outcome) (rate(streamforge_sink_revisions_total{SEL}[RANGE]))`, "{{outcome}}")),
				ts("Query requests by result", "reqps", "", "slow-query.md",
					q(`sum by (result) (rate(streamforge_query_requests_total{SEL}[RANGE]))`, "{{result}}")),
			}},
		}}
}

func streamHealth() Dashboard {
	return Dashboard{UID: "sf-stream-health", Title: "StreamForge / Stream Health",
		Description: "Consumer lag, queues, backpressure and rebalances. Lag is absent (not zero) when unknown.",
		Rows: []Row{
			{"Lag", []Panel{
				ts("Consumer lag", "short", "Records between committed and end offsets (background probe; absent while unknown).", "consumer-lag.md",
					q(`max by (group, topic) (streamforge_consumer_lag_records{SEL})`, "{{group}} {{topic}}")),
				stat("Lag known", "short", "0 when some partition's lag could not be read (broker unreachable).", "broker-down.md",
					q(`min by (group) (streamforge_consumer_lag_known{SEL})`, "{{group}}")),
				ts("Probe health", "short", "1 if the probe's last observation succeeded.", "telemetry-probes.md",
					q(`min by (job, probe) (streamforge_probe_up{SEL})`, "{{job}} {{probe}}")),
			}},
			{"Queues and backpressure", []Panel{
				ts("Queued records", "short", "Polled but not yet committable (bounded by the high watermark).", "consumer-lag.md",
					q(`sum by (group) (streamforge_consumer_queued_records{SEL})`, "{{group}}")),
				ts("Oldest queued record", "s", "", "high-error-rate.md",
					q(`max by (group) (streamforge_consumer_oldest_queued_seconds{SEL})`, "{{group}}")),
				ts("Partitions by state", "short", "paused: high watermark reached; failing: handler retrying.", "consumer-lag.md",
					q(`sum by (group, state) (streamforge_consumer_partitions{SEL})`, "{{group}} {{state}}")),
				ts("Pause and resume", "short", "", "slow-sink.md",
					q(`sum by (group, event) (increase(streamforge_consumer_events_total{event=~"pause|resume",SEL}[RANGE]))`, "{{group}} {{event}}")),
				ts("Ingest in flight", "short", "Admitted requests against the max_in_flight bound.", "ingest-overload.md",
					q(`sum(streamforge_ingest_in_flight_requests{SEL})`, "in flight"),
					q(`sum(streamforge_ingest_in_flight_capacity{SEL})`, "capacity")),
			}},
			{"Rebalances and broker", []Panel{
				ts("Rebalance events", "short", "", "consumer-lag.md",
					q(`sum by (group, event) (increase(streamforge_consumer_events_total{event=~"assigned|revoked|lost|fenced_session|fenced_record",SEL}[RANGE]))`, "{{group}} {{event}}")),
				ts("Produced records by outcome", "ops", "ambiguous: may have been written.", "broker-down.md",
					q(`sum by (job, topic, outcome) (rate(streamforge_broker_produce_records_total{SEL}[RANGE]))`, "{{job}} {{topic}} {{outcome}}")),
				ts("Produce latency", "s", "One produce call until every record is acknowledged or failed.", "broker-down.md",
					quantiles("streamforge_broker_produce_duration_seconds", "SEL", "job")...),
			}},
		}}
}

func processing() Dashboard {
	return Dashboard{UID: "sf-processing", Title: "StreamForge / Processing",
		Description: "Handler latency, errors, retries, deduplication and dead letters.",
		Rows: []Row{
			{"Latency", []Panel{
				ts("Handler attempt latency", "s", "One handler attempt over a batch, including its transaction and publishes.", "slow-sink.md",
					quantiles("streamforge_consumer_handle_duration_seconds", "SEL", "group")...),
				ts("Offset commit latency", "s", "", "broker-down.md",
					quantiles("streamforge_consumer_commit_duration_seconds", "SEL", "group")...),
				ts("Batch size", "short", "", "",
					quantiles("streamforge_consumer_batch_records", "SEL", "group")...),
				ts("Ingest to durable state commit", "s", "Aggregator commit clock minus the gateway's received_at (two hosts' clocks).", "consumer-lag.md",
					quantiles("streamforge_aggregator_ingest_to_commit_seconds", "SEL", "job")...),
			}},
			{"Errors and retries", []Panel{
				ts("Handler errors and retries", "short", "", "high-error-rate.md",
					q(`sum by (group, event) (increase(streamforge_consumer_events_total{event=~"handler_error|retry|commit_error|drain_timeout|session_start_error",SEL}[RANGE]))`, "{{group}} {{event}}")),
				ts("Aggregator batch failures", "short", "", "db-failure.md",
					q(`sum by (kind) (increase(streamforge_aggregator_errors_total{SEL}[RANGE]))`, "{{kind}}")),
				ts("Sink batch failures", "short", "", "db-failure.md",
					q(`sum by (kind) (increase(streamforge_sink_errors_total{SEL}[RANGE]))`, "{{kind}}")),
				ts("Processor publish failures", "short", "", "broker-down.md",
					q(`sum(increase(streamforge_processor_publish_failures_total{SEL}[RANGE]))`, "not acknowledged"),
					q(`sum(increase(streamforge_processor_output_rejected_total{SEL}[RANGE]))`, "refused permanently")),
			}},
			{"Deduplication and dead letters", []Panel{
				ts("Duplicates", "ops", "Records dropped by the runtime and contributions already applied.", "",
					q(`sum by (group) (rate(streamforge_consumer_events_total{event="duplicate",SEL}[RANGE]))`, "runtime {{group}}"),
					q(`sum(rate(streamforge_aggregator_events_total{outcome="duplicate",SEL}[RANGE]))`, "aggregator"),
					q(`sum(rate(streamforge_sink_revisions_total{outcome="duplicate",SEL}[RANGE]))`, "sink")),
				ts("Dead-lettered and quarantined", "ops", "", "dlq.md",
					q(`sum by (outcome) (rate(streamforge_processor_records_total{outcome=~"dead_lettered|quarantined",SEL}[RANGE]))`, "processor {{outcome}}"),
					q(`sum by (outcome) (rate(streamforge_aggregator_events_total{outcome=~"conflict|invalid|future_event_time|late|state_rejected",SEL}[RANGE]))`, "aggregator {{outcome}}"),
					q(`sum by (outcome) (rate(streamforge_sink_revisions_total{outcome=~"invalid|divergent",SEL}[RANGE]))`, "sink {{outcome}}")),
			}},
		}}
}

func eventTime() Dashboard {
	return Dashboard{UID: "sf-event-time", Title: "StreamForge / Event-Time Windows",
		Description: "Watermarks, late events and window state.",
		Rows: []Row{
			{"Watermarks", []Panel{
				ts("Event-time lag", "s", "Wall clock minus the oldest maximum event time among streams with open windows (absent when none).", "consumer-lag.md",
					q(`max by (stage) (streamforge_eventtime_lag_seconds{SEL})`, "{{stage}}")),
				ts("Event-time streams", "short", "", "",
					q(`sum by (stage, state) (streamforge_eventtime_streams{SEL})`, "{{stage}} {{state}}")),
			}},
			{"Windows", []Panel{
				ts("Open windows", "short", "Window state cardinality (bounded by max_open_windows per partition and tenant).", "high-memory.md",
					q(`sum by (stage) (streamforge_window_state_open{SEL})`, "{{stage}}")),
				ts("Windows finalized", "ops", "", "",
					q(`sum(rate(streamforge_aggregator_windows_finalized_total{SEL}[RANGE]))`, "finalized")),
				ts("Late and future events", "ops", "late: every window containing the event is final (dead-lettered).", "dlq.md",
					q(`sum by (outcome) (rate(streamforge_aggregator_events_total{outcome=~"late|future_event_time",SEL}[RANGE]))`, "{{outcome}}"),
					q(`sum(rate(streamforge_aggregator_late_window_updates_dropped_total{SEL}[RANGE]))`, "window updates dropped")),
			}},
		}}
}

func storage() Dashboard {
	return Dashboard{UID: "sf-storage", Title: "StreamForge / Storage",
		Description: "Outbox, database pools, analytics projection and disk.",
		Rows: []Row{
			{"Outbox", []Panel{
				ts("Outbox backlog", "short", "", "outbox-backlog.md",
					q(`max(streamforge_outbox_pending_rows{SEL})`, "pending"),
					q(`max(streamforge_outbox_parked_rows{SEL})`, "parked")),
				ts("Oldest pending outbox row", "s", "Revisions committed in the state but not yet published: a freshness proxy for the projection.", "outbox-backlog.md",
					q(`max(streamforge_outbox_oldest_pending_seconds{SEL})`, "oldest")),
				ts("Relay rows", "ops", "", "outbox-backlog.md",
					q(`sum by (event) (rate(streamforge_outbox_relay_rows_total{SEL}[RANGE]))`, "{{event}}"),
					q(`sum(rate(streamforge_outbox_rows_written_total{SEL}[RANGE]))`, "written")),
				ts("Relay errors", "short", "", "outbox-backlog.md",
					q(`sum by (kind) (increase(streamforge_outbox_relay_errors_total{SEL}[RANGE]))`, "{{kind}}")),
			}},
			{"PostgreSQL pools", []Panel{
				ts("Pool connections", "short", "", "db-failure.md",
					q(`sum by (job, pool, state) (streamforge_db_pool_connections{SEL})`, "{{job}} {{pool}} {{state}}"),
					q(`max by (job, pool) (streamforge_db_pool_max_connections{SEL})`, "{{job}} {{pool}} max")),
				ts("Time waiting for a connection", "s", "Seconds spent waiting per second (above 1: on average more than one caller waits).", "db-failure.md",
					q(`sum by (job, pool) (rate(streamforge_db_pool_empty_acquire_wait_seconds_total{SEL}[RANGE]))`, "{{job}} {{pool}}")),
				ts("Acquisitions", "ops", "", "db-failure.md",
					q(`sum by (job, pool) (rate(streamforge_db_pool_acquires_total{SEL}[RANGE]))`, "{{job}} {{pool}}"),
					q(`sum by (job, pool) (rate(streamforge_db_pool_empty_acquires_total{SEL}[RANGE]))`, "{{job}} {{pool}} waited"),
					q(`sum by (job, pool) (rate(streamforge_db_pool_canceled_acquires_total{SEL}[RANGE]))`, "{{job}} {{pool}} canceled")),
			}},
			{"Projection and disk", []Panel{
				ts("Projection pruning", "ops", "", "",
					q(`sum(rate(streamforge_projection_pruned_revisions_total{SEL}[RANGE]))`, "pruned"),
					q(`sum(increase(streamforge_projection_prune_errors_total{SEL}[RANGE]))`, "errors")),
				ts("Disk free against reserve", "bytes", "Only services configured with disk_path report.", "disk-reserve.md",
					q(`min by (job) (streamforge_disk_free_bytes{SEL})`, "{{job}} free"),
					q(`max by (job) (streamforge_disk_reserve_bytes{SEL})`, "{{job}} reserve")),
				ts("Trace spans dropped", "short", "The trace file reached trace_max_bytes.", "disk-reserve.md",
					q(`sum by (job) (increase(streamforge_trace_spans_dropped_total{SEL}[RANGE]))`, "{{job}}")),
			}},
		}}
}

func goRuntime() Dashboard {
	return Dashboard{UID: "sf-go-runtime", Title: "StreamForge / Go Runtime",
		Description: "Heap, GC, goroutines and CPU per service instance.",
		Rows: []Row{
			{"Memory", []Panel{
				ts("Heap in use", "bytes", "", "high-memory.md", q(`sum by (job, instance) (go_memstats_heap_inuse_bytes{SEL})`, "{{job}} {{instance}}")),
				ts("Resident memory", "bytes", "", "high-memory.md", q(`sum by (job, instance) (process_resident_memory_bytes{SEL})`, "{{job}} {{instance}}")),
			}},
			{"GC and scheduling", []Panel{
				ts("GC pause time per second", "s", "", "high-memory.md",
					q(`sum by (job, instance) (rate(go_gc_duration_seconds_sum{SEL}[RANGE]))`, "{{job}} {{instance}}")),
				ts("Goroutines", "short", "", "high-memory.md", q(`sum by (job, instance) (go_goroutines{SEL})`, "{{job}} {{instance}}")),
				ts("CPU", "percentunit", "CPU seconds per second.", "", q(`sum by (job, instance) (rate(process_cpu_seconds_total{SEL}[RANGE]))`, "{{job}} {{instance}}")),
			}},
		}}
}

func reliability() Dashboard {
	return Dashboard{UID: "sf-reliability", Title: "StreamForge / Reliability",
		Description: "Example SLOs for the local profile (targets, not measured achievements): ingest availability burn, processing latency, freshness proxies, recovery.",
		Rows: []Row{
			{"Ingest availability (example SLO 99%)", []Panel{
				ts("Availability", "percentunit", "Accepted / (accepted + unavailable + unknown) events; invalid input excluded; overload refusals reported separately.", "broker-down.md",
					q(`streamforge:ingest_availability:ratio_rate5m{SEL}`, "5m {{traffic}}"),
					q(`streamforge:ingest_availability:ratio_rate1h{SEL}`, "1h {{traffic}}")),
				ts("Error budget burn rate", "short", "1 consumes the budget exactly over the SLO window; the fast-burn alert fires above 14.4 over 1h and 5m.", "broker-down.md",
					q(`streamforge:ingest_error_budget:burn_rate1h{SEL}`, "1h {{traffic}}"),
					q(`streamforge:ingest_error_budget:burn_rate6h{SEL}`, "6h {{traffic}}")),
				ts("Load shed", "reqps", "Requests refused under overload (not counted in availability).", "ingest-overload.md",
					q(`sum by (reason) (rate(streamforge_ingest_requests_refused_total{reason=~"overloaded|backpressured",SEL}[RANGE]))`, "{{reason}}")),
			}},
			{"Latency and freshness", []Panel{
				ts("Ingest to durable commit, p95 (example SLO 30 s)", "s", "", "consumer-lag.md",
					q(`histogram_quantile(0.95, sum by (le) (rate(streamforge_aggregator_ingest_to_commit_seconds_bucket{SEL}[RANGE])))`, "p95")),
				ts("Clock skew observations", "short", "received_at after the aggregator's commit clock (not observed as latency).", "",
					q(`sum(increase(streamforge_aggregator_ingest_clock_skew_total{SEL}[RANGE]))`, "skewed")),
				ts("Projection freshness proxies", "short", "Unpublished revisions' age (s) and sink lag (records); end-to-end freshness is checked by `streamforge analytics reconcile`.", "slow-sink.md",
					q(`max(streamforge_outbox_oldest_pending_seconds{SEL})`, "outbox oldest pending (s)"),
					q(`max(streamforge_consumer_lag_records{job="streamforge-sink",SEL})`, "sink lag (records)")),
			}},
			{"Recovery", []Panel{
				ts("Ownership changes and fencing", "short", "", "restore-replay.md",
					q(`sum by (group, event) (increase(streamforge_consumer_events_total{event=~"lost|fenced_session|fenced_record|drain_timeout",SEL}[RANGE]))`, "{{group}} {{event}}"),
					q(`sum(increase(streamforge_aggregator_sessions_total{SEL}[RANGE]))`, "aggregator sessions")),
				ts("Lag drain", "short", "Negative while lag drains after an outage.", "consumer-lag.md",
					q(`sum by (group) (deriv(streamforge_consumer_lag_records{SEL}[10m]))`, "{{group}}")),
			}},
		}}
}
