package postgres

import "github.com/M-amir1998/StreamForge/internal/state"

// WindowsAfterStatement exposes WindowsAfter's page query to the plan test,
// so it explains exactly what WindowsAfter runs.
func WindowsAfterStatement(stage, tenantID string, after *state.WindowKey, limit int) (string, []any) {
	return windowsAfterStatement(stage, tenantID, after, limit)
}
