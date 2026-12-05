# Exercise 6: implement a new pure transformation

**Goal.** Add a configurable, deterministic stage to the processing pipeline and reason about what a
configuration change does to derived IDs and to replays.

**Where.** A branch of the real code: [`internal/pipeline/config.go`](../../../internal/pipeline/config.go),
[`internal/pipeline/pipeline.go`](../../../internal/pipeline/pipeline.go) and
[`internal/pipeline/pipeline_test.go`](../../../internal/pipeline/pipeline_test.go).

## Background

- `Pipeline.Process` runs decode → validate → normalize → filter → enrich → redact → route on one raw record
  and returns an `Outcome`. It does no I/O. Side effects (publishing, DLQ, commits) belong to
  `internal/processor`.
- "Pure" here means: same input bytes and same configuration give the same `Outcome`, including derived IDs,
  and stages build a new `Normalized` value rather than mutating their input.
- The configuration is validated at startup (`Config.Validate`); there is no expression language.
- `Config.TransformVersion` is the operator's version plus a hash of the whole configuration, and it is part
  of `NormalizedID` (`event.DeriveID("sf.normalized", version, tenant, event_id)`).

## The change

Add `drop_metrics`: a list of metric names removed from the normalized output, so they are never aggregated.

## Steps

1. Add `DropMetrics []string` to `Config` with JSON name `drop_metrics`. Validate it: valid names, no
   duplicates, a bounded length.
2. Apply it in `Process`. Decide where in the stage order it belongs and what happens when no metric is left.
3. Make sure later mutation of the caller's config cannot change a running pipeline (`New` copies slices and
   maps; copy yours too).
4. Write `TestDropMetrics`: the metric is removed, the transform version changes, an event with no metric left
   gets a deliberate disposition, invalid configs are refused.
5. Run the whole processing path, not just the package.

## Verify

```bash
source scripts/env.sh
go test -count=1 ./internal/pipeline/ ./internal/processor/ ./internal/demo/ ./internal/e2e/ ./internal/config/
go test -count=1 -run TestOrderIndependenceProperty -v ./internal/pipeline/
```

<details>
<summary>Hint: stage order</summary>

Filters can test metrics (`metric:<name>`). If you drop a metric before the filters run, a filter on it
silently stops matching. Run the new stage after the filters.

</details>

<details>
<summary>Hint: no metric left</summary>

`state.Contribution.Validate` requires 1 to 16 metrics. An accepted event with none would reach the
aggregator and be dead-lettered there as `invalid_contribution`, far from the cause. Decide it in the
pipeline: `FILTERED`, with a reason, is an explicit, auditable outcome.

</details>

<details>
<summary>Solution (verified on a copy of the repository: pipeline, processor, demo, e2e, app and config tests pass)</summary>

`config.go`, in `Config`:

```go
	// DropMetrics lists metric names removed from normalized output (they
	// are not aggregated). An event left with no metric is FILTERED.
	DropMetrics []string `json:"drop_metrics,omitempty"`
```

`config.go`, in `Validate` before the routes loop:

```go
	if len(c.DropMetrics) > MaxRedactFields {
		return fmt.Errorf("pipeline: at most %d dropped metrics", MaxRedactFields)
	}
	dropped := map[string]bool{}
	for _, m := range c.DropMetrics {
		if !fieldRe.MatchString(m) || dropped[m] {
			return fmt.Errorf("pipeline: invalid or duplicate drop_metrics entry %q", m)
		}
		dropped[m] = true
	}
```

`pipeline.go`, in `New` after `cp.Routes = maps.Clone(cfg.Routes)`:

```go
	cp.DropMetrics = append([]string(nil), cfg.DropMetrics...)
```

`pipeline.go`, in `Process` between the filter and enrich stages (add `"slices"` to the imports):

```go
	// Stage: drop metrics (after the filters, which may test any metric).
	if len(p.cfg.DropMetrics) > 0 {
		kept := make([]Metric, 0, len(n.Metrics))
		for _, m := range n.Metrics {
			if !slices.Contains(p.cfg.DropMetrics, m.Name) {
				kept = append(kept, m)
			}
		}
		if len(kept) == 0 {
			return Outcome{Disposition: Filtered, Reason: ReasonFilterPrefix + "drop_metrics", Envelope: env}
		}
		n.Metrics = kept
	}
```

`pipeline_test.go`:

```go
func TestDropMetrics(t *testing.T) {
	p := newPipe(t, Config{Version: "v1", DropMetrics: []string{"battery_pct"}})
	o := p.Process(raw(t, "tenant-a", "e1", "device.temperature", tempF), Lineage{})
	if o.Disposition != Accepted || len(o.Output.Metrics) != 1 || o.Output.Metrics[0].Name != "temperature_c" {
		t.Fatalf("outcome %v metrics %+v", o.Disposition, o.Output.Metrics)
	}
	// The config is part of the transform version, so derived IDs change.
	if p.TransformVersion() == newPipe(t, Config{Version: "v1"}).TransformVersion() {
		t.Fatal("transform version did not change")
	}
	all := newPipe(t, Config{Version: "v1", DropMetrics: []string{"battery_pct", "temperature_c"}})
	if o := all.Process(raw(t, "tenant-a", "e1", "device.temperature", tempF), Lineage{}); o.Disposition != Filtered {
		t.Fatalf("no metric left: %v", o.Disposition)
	}
	if _, err := New(Config{Version: "v1", DropMetrics: []string{"x", "x"}}, schema.Builtin(), event.DefaultTimePolicy); err == nil {
		t.Fatal("duplicate entry accepted")
	}
}
```

</details>

<details>
<summary>Questions and expected reasoning</summary>

- **The transform version changed, so every `NormalizedID` changes. Does a replay double count?** No. The
  aggregator's inbox key is `(tenant_id, event_id)` and the conflict check compares the semantic hash of the
  original event (`event.SemanticHash`), neither of which depends on the pipeline configuration. A replayed
  event is a duplicate.
- **So can a config change ever fix old windows?** Not in the same stage: events already applied stay
  applied with their old metrics. Recomputing history with the new rule needs a new `state_stage` (and
  consumer group) rebuilt from the normalized topic within its retention, which is how window-definition
  changes work too ([state](../../architecture/state.md#event-time-watermarks-and-late-data)).
- **Why is FILTERED not data loss?** It is an explicit disposition with a reason code, counted by the
  processor (`Stats.Filtered`). The accounting report notes that filtered IDs appear as unaccounted because
  they are not recorded by ID; with this rule configured that caveat applies.
- **Why copy the slice in `New`?** The caller owns `cfg`. Without a copy, a caller appending to or editing
  its slice later would change a pipeline that several lanes use concurrently: a data race and a silent
  semantic change.

</details>
