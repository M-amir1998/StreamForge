# Exercise 2: find a data race with `-race`

**Goal.** Use the race detector to find a data race that ordinary tests do not show, fix it, and explain why
the test passed without the detector.

**Fixture.** [`racehunt/lane.go`](racehunt/lane.go): one lane of a consumer, cut down from `Runtime.lane` and
`Runtime.Status` in [`internal/consumer/runtime.go`](../../../internal/consumer/runtime.go). A worker goroutine
handles offsets and retries failures; an operator reads `Status()` at any time.

## Background

- The race detector instruments memory accesses and reports two accesses to the same address from different
  goroutines, at least one a write, with no happens-before order between them.
- It needs cgo. This machine has no C compiler, so the project runs `-race` in a Linux container:
  [`scripts/test/race.sh`](../../../scripts/test/race.sh) (uses `golang:1.27.4-bookworm`).
- It only finds races that happen during the run. A test that never exercises the concurrent path proves
  nothing.

## Steps

1. Run the test without the detector. It passes.

   ```bash
   source scripts/env.sh
   go test -tags exercise -count=1 -v ./docs/interview/exercises/racehunt/
   ```

2. Read `Lane.Run` and `Lane.Status`. Before running anything else, write down which fields you think race.
3. Run it with the detector (Docker):

   ```bash
   SF_RACE_TAGS=exercise scripts/test/race.sh ./docs/interview/exercises/racehunt/
   ```

   Abridged output from the run made for this guide:

   ```text
   WARNING: DATA RACE
   Read at 0x00c00012e170 by goroutine 8:
     .../racehunt.(*Lane).Status()
         /src/docs/interview/exercises/racehunt/lane.go:78 +0xfe
   Previous write at 0x00c00012e170 by goroutine 9:
     .../racehunt.(*Lane).Run()
         /src/docs/interview/exercises/racehunt/lane.go:65 +0xcd
   --- FAIL: TestStatusWhileRunning (0.04s)
       testing.go:1867: race detected during execution of test
   FAIL
   ```

4. Fix it so that the `-race` run passes. Run it with `SF_RACE_COUNT=3` to repeat it.
5. Answer: why did the test pass without the detector, and why is that not evidence of correctness?

## Verify

```bash
SF_RACE_TAGS=exercise SF_RACE_COUNT=3 scripts/test/race.sh ./docs/interview/exercises/racehunt/
scripts/test/race.sh ./internal/consumer/    # the real runtime under -race
```

<details>
<summary>Hint</summary>

`Status` takes `l.mu`. Does every writer of the fields it reads take `l.mu` too? A lock protects data only if
every access to that data holds it. One careful side is not enough.

</details>

<details>
<summary>Solution (verified under -race, 3 runs)</summary>

`Run` writes `attempts`, `handled` and `last` without the mutex while `Status` reads them under it. Take the
lock for the writes; keep `Handle` (the slow call, which in the real code does network I/O) outside it:

```go
		for attempt := 1; ; attempt++ {
			err := l.Handle(off)
			if err == nil {
				break
			}
			l.mu.Lock()
			l.attempts = attempt
			l.mu.Unlock()
		}
		l.mu.Lock()
		l.attempts = 0
		l.handled++
		l.last = off
		l.mu.Unlock()
```

Atomics would also remove the race for each field, but `Status` would then read three fields at different
moments and could report a combination that never existed. The real runtime keeps the failure state of a
partition (`failingSince`, `attempts`, `lastErr` in `part`) under `part.mu` for that reason, and uses atomics
only for independent counters (`Stats`).

Why it passed: on amd64 an aligned word write is not torn, there is a single writer, and the test only
checks plausibility. The Go memory model still makes the program's behaviour undefined: the compiler may
keep a value in a register or reorder the writes. "It works on my machine" is exactly what the detector is
for.

</details>

## Follow-up questions

- `TestStatusWhileRunning` reads `Status()` after `<-l.Done()` without a race report. Which edge creates the
  happens-before order? (Closing a channel happens before a receive that returns because it was closed.)
- The real runtime passes 20 consecutive `-race` runs of its suite (see
  [consumer runtime](../../architecture/consumer-runtime.md#evidence)). What kind of race could still exist?
