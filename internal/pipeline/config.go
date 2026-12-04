package pipeline

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Config is the declarative, versioned pipeline configuration. It is
// validated at startup; there is no expression language, no eval, no plugins.
type Config struct {
	// Version is the operator-chosen transformation version, e.g. "v1".
	Version string `json:"version"`
	// Filters drop matching events with disposition FILTERED.
	Filters []FilterRule `json:"filters,omitempty"`
	// Enrichment adds attributes from a small immutable lookup table.
	Enrichment *Enrichment `json:"enrichment,omitempty"`
	// Redact lists top-level payload fields removed from normalized output.
	Redact []string `json:"redact,omitempty"`
	// Routes maps event types to output topics; default is the normalized topic.
	Routes map[string]string `json:"routes,omitempty"`
}

// Allowed filter fields. "metric:<name>" selects a numeric metric.
const (
	FieldEventType = "event_type"
	FieldSourceID  = "source_id"
	FieldEntity    = "entity"
	MetricPrefix   = "metric:"
)

// Filter operators.
const (
	OpEq    = "eq"
	OpNeq   = "neq"
	OpIn    = "in"
	OpNotIn = "not_in"
	OpGt    = "gt"
	OpGte   = "gte"
	OpLt    = "lt"
	OpLte   = "lte"
)

// FilterRule drops events for which the condition holds.
type FilterRule struct {
	Name   string   `json:"name"`
	Field  string   `json:"field"`
	Op     string   `json:"op"`
	Value  string   `json:"value,omitempty"`
	Values []string `json:"values,omitempty"`
	Number *float64 `json:"number,omitempty"`
}

// Enrichment joins a lookup table on a field.
type Enrichment struct {
	Field string                       `json:"field"` // source_id or entity
	Table map[string]map[string]string `json:"table"`
}

// Limits for configuration size.
const (
	MaxFilters        = 64
	MaxEnrichmentRows = 10000
	MaxAttrsPerRow    = 16
	MaxAttrLen        = 128
	MaxRedactFields   = 32
)

var (
	nameRe    = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)
	versionRe = regexp.MustCompile(`^v[0-9]{1,4}(\.[0-9]{1,4}){0,2}$`)
	attrRe    = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	fieldRe   = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
)

// Validate checks the configuration and returns the first problem found.
func (c *Config) Validate() error {
	if !versionRe.MatchString(c.Version) {
		return fmt.Errorf("pipeline: version %q must look like v1 or v1.2.3", c.Version)
	}
	if len(c.Filters) > MaxFilters {
		return fmt.Errorf("pipeline: at most %d filters", MaxFilters)
	}
	seen := map[string]bool{}
	for i, f := range c.Filters {
		if !nameRe.MatchString(f.Name) || seen[f.Name] {
			return fmt.Errorf("pipeline: filter %d: missing, invalid or duplicate name", i)
		}
		seen[f.Name] = true
		if err := f.validate(); err != nil {
			return fmt.Errorf("pipeline: filter %s: %w", f.Name, err)
		}
	}
	if e := c.Enrichment; e != nil {
		if e.Field != FieldSourceID && e.Field != FieldEntity {
			return fmt.Errorf("pipeline: enrichment field must be %s or %s", FieldSourceID, FieldEntity)
		}
		if len(e.Table) > MaxEnrichmentRows {
			return fmt.Errorf("pipeline: enrichment table exceeds %d rows", MaxEnrichmentRows)
		}
		for k, row := range e.Table {
			if len(row) > MaxAttrsPerRow {
				return fmt.Errorf("pipeline: enrichment row %q exceeds %d attributes", k, MaxAttrsPerRow)
			}
			for a, v := range row {
				if !attrRe.MatchString(a) || len(v) > MaxAttrLen {
					return fmt.Errorf("pipeline: enrichment row %q: invalid attribute %q", k, a)
				}
			}
		}
	}
	if len(c.Redact) > MaxRedactFields {
		return fmt.Errorf("pipeline: at most %d redacted fields", MaxRedactFields)
	}
	for _, f := range c.Redact {
		if !fieldRe.MatchString(f) {
			return fmt.Errorf("pipeline: invalid redact field %q", f)
		}
	}
	for t, topic := range c.Routes {
		if !nameRe.MatchString(t) || !topics.ValidName(topic) {
			return fmt.Errorf("pipeline: invalid route %q -> %q", t, topic)
		}
	}
	return nil
}

func (f FilterRule) validate() error {
	switch {
	case f.Field == FieldEventType, f.Field == FieldSourceID, f.Field == FieldEntity:
		switch f.Op {
		case OpEq, OpNeq:
			if f.Value == "" || f.Number != nil || len(f.Values) > 0 {
				return fmt.Errorf("op %s needs only 'value'", f.Op)
			}
		case OpIn, OpNotIn:
			if len(f.Values) == 0 || len(f.Values) > 256 || f.Value != "" || f.Number != nil {
				return fmt.Errorf("op %s needs 1..256 'values'", f.Op)
			}
		default:
			return fmt.Errorf("op %q not allowed for string field", f.Op)
		}
	case strings.HasPrefix(f.Field, MetricPrefix) && fieldRe.MatchString(strings.TrimPrefix(f.Field, MetricPrefix)):
		switch f.Op {
		case OpEq, OpNeq, OpGt, OpGte, OpLt, OpLte:
			if f.Number == nil || f.Value != "" || len(f.Values) > 0 {
				return fmt.Errorf("op %s on a metric needs only 'number'", f.Op)
			}
		default:
			return fmt.Errorf("op %q not allowed for metric", f.Op)
		}
	default:
		return fmt.Errorf("field %q is not filterable", f.Field)
	}
	return nil
}

// TransformVersion identifies the exact transformation semantics: the
// operator version plus a fingerprint of the full configuration. Any config
// change yields a new value, so derived IDs and lineage change with it.
func (c *Config) TransformVersion() string {
	// json.Marshal sorts map keys, so this is deterministic.
	b, _ := json.Marshal(c)
	sum := sha256.Sum256(b)
	return c.Version + "+" + hex.EncodeToString(sum[:6])
}

// sortedRedact returns redact fields sorted (for deterministic application).
func (c *Config) sortedRedact() []string {
	out := append([]string(nil), c.Redact...)
	sort.Strings(out)
	return out
}
