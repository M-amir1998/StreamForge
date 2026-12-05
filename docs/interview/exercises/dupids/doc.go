//go:build exercise

// Package dupids is an interview exercise: it sends duplicates, replays and
// identity conflicts through the real deduplicating inbox (state.Memory, the
// in-process implementation of the same contract as internal/state/postgres)
// and checks what each step does. Predict every step's result before you run
// it; the exercise text is in ../07-duplicate-ids.md.
package dupids
