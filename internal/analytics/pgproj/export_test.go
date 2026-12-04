package pgproj

import "github.com/M-amir1998/StreamForge/internal/analytics"

// LatestStatement exposes the latest-revision statement to the plan test, so
// it explains exactly what Latest runs.
func LatestStatement(q analytics.Query) (string, []any) { return latestStatement(q) }
