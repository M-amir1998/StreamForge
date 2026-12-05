//go:build exercise

// Package slowsink is an interview exercise: a slow handler behind the real
// consumer runtime (internal/consumer) on the in-memory broker. It shows what
// a slow sink looks like from the inside (queued records, pause/resume,
// commit progress, lag) and that nothing is lost when it recovers. It is a
// model: the handler sleeps instead of writing to PostgreSQL.
package slowsink
