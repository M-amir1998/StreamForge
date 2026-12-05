//go:build exercise

// Package laterevision is an interview exercise: it walks events through the
// real event-time rules (package window) and the real state contract
// (state.Memory) and shows how one window gets several revisions: a
// provisional one, an update after its end, a final one, and then a late
// event that changes nothing. Predict each step before you run it; the
// exercise text is in ../08-late-revision.md.
package laterevision
