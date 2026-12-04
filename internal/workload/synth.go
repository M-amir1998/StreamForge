// Package workload generates deterministic synthetic events.
//
// All data is synthetic and non-sensitive. For a given Spec (including Seed)
// the generated sequence is identical across runs and platforms: it uses
// math/rand/v2's PCG source, whose algorithm is specified.
package workload

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
)

// Kind classifies a generated item.
type Kind int

// Item kinds.
const (
	Normal    Kind = iota
	Duplicate      // exact resend of an earlier event (same ID, same content)
	Invalid        // schema-invalid payload (rejected at admission or by the processor)
)

func (k Kind) String() string {
	return [...]string{"normal", "duplicate", "invalid"}[k]
}

// Spec configures a generator.
type Spec struct {
	Seed     uint64
	Tenants  []string
	Sources  int           // per tenant
	Entities int           // per event type and tenant
	Types    []string      // subset of the builtin types; default all
	Start    time.Time     // event time of the first event
	Step     time.Duration // event time advance per event
	// Disorder shifts each event time back by a uniform random amount in [0, Disorder).
	Disorder      time.Duration
	DuplicateRate float64
	InvalidRate   float64
	// HotKeyRate routes this fraction of events to entity 0 (skew).
	HotKeyRate float64
	// PayloadPadding adds a bounded number of bytes to http.request routes to reach larger payload sizes.
	PayloadPadding int
}

// DefaultSpec returns a small balanced workload.
func DefaultSpec() Spec {
	return Spec{
		Seed: 1, Tenants: []string{"tenant-a", "tenant-b"}, Sources: 3, Entities: 4,
		Start: time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC), Step: 100 * time.Millisecond,
	}
}

// Item is one generated submission.
type Item struct {
	Tenant string
	Sub    *event.Submission
	Kind   Kind
}

// Generator is not safe for concurrent use.
type Generator struct {
	spec    Spec
	rng     *rand.Rand
	seq     int
	history []Item // bounded ring of recent normal items for duplicates
}

const historySize = 1024

// New validates spec and returns a generator.
func New(spec Spec) (*Generator, error) {
	if len(spec.Tenants) == 0 || spec.Sources <= 0 || spec.Entities <= 0 || spec.Step < 0 {
		return nil, fmt.Errorf("workload: tenants, sources and entities must be positive")
	}
	for _, t := range spec.Tenants {
		if err := event.CheckTenantID(t); err != nil {
			return nil, err
		}
	}
	if len(spec.Types) == 0 {
		spec.Types = []string{"device.temperature", "http.request", "inventory.level", "infra.health"}
	}
	for _, r := range []float64{spec.DuplicateRate, spec.InvalidRate, spec.HotKeyRate} {
		if r < 0 || r > 1 {
			return nil, fmt.Errorf("workload: rates must be in [0,1]")
		}
	}
	if spec.PayloadPadding < 0 || spec.PayloadPadding > 100 {
		return nil, fmt.Errorf("workload: payload padding must be in [0,100]")
	}
	return &Generator{spec: spec, rng: rand.New(rand.NewPCG(spec.Seed, spec.Seed^0x5f0e)), history: make([]Item, 0, historySize)}, nil
}

// Next returns the next item.
func (g *Generator) Next() Item {
	s := g.spec
	if len(g.history) > 0 && s.DuplicateRate > 0 && g.rng.Float64() < s.DuplicateRate {
		prev := g.history[g.rng.IntN(len(g.history))]
		cp := *prev.Sub
		return Item{Tenant: prev.Tenant, Sub: &cp, Kind: Duplicate}
	}
	g.seq++
	tenant := s.Tenants[g.rng.IntN(len(s.Tenants))]
	typ := s.Types[g.rng.IntN(len(s.Types))]
	source := fmt.Sprintf("src-%d", g.rng.IntN(s.Sources))
	entity := g.rng.IntN(s.Entities)
	if s.HotKeyRate > 0 && g.rng.Float64() < s.HotKeyRate {
		entity = 0
	}
	et := s.Start.Add(time.Duration(g.seq-1) * s.Step)
	if s.Disorder > 0 {
		et = et.Add(-time.Duration(g.rng.Int64N(int64(s.Disorder))))
	}
	invalid := s.InvalidRate > 0 && g.rng.Float64() < s.InvalidRate
	sub := &event.Submission{
		EventID:       fmt.Sprintf("e-%08d", g.seq),
		SourceID:      source,
		EventType:     typ,
		SchemaVersion: 1,
		EventTime:     et.UTC(),
		Payload:       g.payload(typ, entity, invalid),
	}
	it := Item{Tenant: tenant, Sub: sub, Kind: Normal}
	if invalid {
		it.Kind = Invalid
		return it
	}
	if len(g.history) < historySize {
		g.history = append(g.history, it)
	} else {
		g.history[g.seq%historySize] = it
	}
	return it
}

func (g *Generator) payload(typ string, entity int, invalid bool) json.RawMessage {
	var v any
	r := g.rng
	switch typ {
	case "device.temperature":
		val := 15 + r.Float64()*15
		if invalid {
			val = 999
		}
		v = map[string]any{"device_id": fmt.Sprintf("dev-%d", entity), "value": round(val), "unit": "C"}
	case "http.request":
		status := []int{200, 200, 200, 201, 404, 500, 503}[r.IntN(7)]
		if invalid {
			status = 999
		}
		route := fmt.Sprintf("/api/r%d", entity)
		if g.spec.PayloadPadding > 0 {
			route += "/" + padding(g.spec.PayloadPadding)
		}
		v = map[string]any{"service": "svc", "route": route, "method": "GET", "status": status, "latency_ms": round(1 + r.ExpFloat64()*40), "bytes": r.IntN(20000)}
	case "inventory.level":
		q := r.IntN(1000)
		if invalid {
			q = -1
		}
		v = map[string]any{"sku": fmt.Sprintf("sku-%d", entity), "warehouse": "wh-1", "quantity": q}
	default: // infra.health
		cpu := round(r.Float64() * 100)
		if invalid {
			cpu = 150
		}
		v = map[string]any{"host": fmt.Sprintf("host-%d", entity), "cpu_pct": cpu, "mem_pct": round(r.Float64() * 100), "healthy": r.IntN(10) != 0}
	}
	b, _ := json.Marshal(v)
	return b
}

func padding(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'x'
	}
	return string(b)
}

func round(f float64) float64 { return float64(int64(f*1000)) / 1000 }
