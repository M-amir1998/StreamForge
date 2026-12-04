package event

import (
	"errors"
	"fmt"
)

// Code is a stable, machine-readable reason code. Codes are part of the public
// API (HTTP/gRPC error bodies, DLQ records, metrics labels) and must not be renamed.
type Code string

// Validation reason codes.
const (
	CodeMalformed            Code = "malformed_envelope"
	CodeInvalidField         Code = "invalid_field"
	CodeTenantMismatch       Code = "tenant_mismatch"
	CodeUnknownEventType     Code = "unknown_event_type"
	CodeUnknownSchemaVersion Code = "unknown_schema_version"
	CodeInvalidPayload       Code = "invalid_payload"
	CodePayloadTooLarge      Code = "payload_too_large"
	CodeTimestampOutOfRange  Code = "timestamp_out_of_range"
	CodeFutureTimestamp      Code = "future_timestamp"
	CodeIdentityConflict     Code = "identity_conflict"
)

// ValidationError is a permanent (non-retryable) contract violation.
type ValidationError struct {
	Code   Code   `json:"code"`
	Field  string `json:"field,omitempty"`
	Detail string `json:"detail"`
}

func (e *ValidationError) Error() string {
	if e.Field != "" {
		return fmt.Sprintf("%s: %s: %s", e.Code, e.Field, e.Detail)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Detail)
}

// Invalid constructs a ValidationError.
func Invalid(code Code, field, format string, args ...any) *ValidationError {
	return &ValidationError{Code: code, Field: field, Detail: fmt.Sprintf(format, args...)}
}

// CodeOf extracts the validation code of err, or "" if err is not a ValidationError.
func CodeOf(err error) Code {
	var ve *ValidationError
	if errors.As(err, &ve) {
		return ve.Code
	}
	return ""
}
