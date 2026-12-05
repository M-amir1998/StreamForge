# Practical exercises

Ten exercises. Each one names a goal, the code to read, the steps, a command that proves the result, and hints
and a solution in collapsed blocks. Open a block only after you have tried.

| # | Exercise | Needs Docker | Fixture |
|---|----------|--------------|---------|
| 1 | [Fix an offset-gap bug](01-offset-gap.md) | no | [`offsetgap/`](offsetgap/) (broken on purpose) |
| 2 | [Find a data race with `-race`](02-race.md) | yes, for `-race` (no C compiler on this machine) | [`racehunt/`](racehunt/) (broken on purpose) |
| 3 | [Tune batch size](03-batch-size.md) | no (optional system run) | [`batchtune/`](batchtune/) |
| 4 | [Investigate a slow sink](04-slow-sink.md) | no (optional system run) | [`slowsink/`](slowsink/) |
| 5 | [Add an event schema version](05-schema-version.md) | no | edits real code on a branch |
| 6 | [Implement a new pure transformation](06-pure-transformation.md) | no | edits real code on a branch |
| 7 | [Handle duplicate IDs](07-duplicate-ids.md) | no | [`dupids/`](dupids/) |
| 8 | [Explain a late revision](08-late-revision.md) | no | [`laterevision/`](laterevision/) |
| 9 | [Analyze EXPLAIN output](09-explain.md) | optional | committed plans + `TestExplainPlans` |
| 10 | [Trace a failed event](10-trace-failed-event.md) | optional | `streamforge demo native`, DLQ tools |

## How the fixtures are isolated

Every Go file under `docs/interview/exercises/` starts with `//go:build exercise`. Without that tag the Go tool
sees no package there, so `go build ./...`, `go vet ./...`, `go test ./...` and staticcheck ignore the
deliberately broken code. The fixtures are stdlib-only or import the project's own packages, so they add no
dependency.

```bash
source scripts/env.sh
go list ./... | grep interview                 # prints nothing
go list -tags exercise ./... | grep interview  # prints the six fixture packages
go test -tags exercise ./docs/interview/exercises/offsetgap/   # fails until you fix exercise 1
```

Two fixtures are broken on purpose:

- **`offsetgap`:** its tests fail until the bug is fixed.
- **`racehunt`:** its test passes without the race detector and fails under `-race`.

The other four fixtures pass. They are instruments: you run them, read their log, change a constant and run
them again.

## Ground rules

- Work on a branch. Exercises 5 and 6 change production code; throw the branch away afterwards or keep it as
  practice, but do not merge it without review.
- Write your prediction down before you run anything. The value of exercises 3, 4, 7 and 8 is the gap
  between what you expected and what you saw.
- When a solution differs from yours, run the tests against yours first. There is more than one correct fix.
