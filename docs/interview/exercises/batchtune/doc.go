//go:build exercise

// Package batchtune is an interview exercise: it measures how the consumer
// runtime's max_batch changes throughput when every handler call has a fixed
// cost, as a database transaction does. It runs the real runtime
// (internal/consumer) on the in-memory broker (internal/broker/memory); the
// handler only sleeps, so the numbers describe the cost model, not
// PostgreSQL. Compare them with Study B2 in docs/benchmarks/results.md.
package batchtune
