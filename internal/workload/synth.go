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
	Late           // valid event whose event time is Spec.LateBy behind the stream
)

// NumKinds is the number of kinds.
const NumKinds = 4

func (k Kind) String() string {
	return [...]string{"normal", "duplicate", "invalid", "late"}[k]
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
	// HotKeyRate routes this fraction of events to source 0 and entity 0. The
	// partition key is tenant/source, so hot events share one partition.
	HotKeyRate float64
	// LateRate makes this fraction of new events (after the first LateAfter)
	// late: their event time is LateBy further back than the stream's. With
	// LateBy above the aggregator's disorder bound plus allowed lateness plus
	// one window, such events arrive after their window is final.
	LateRate  float64
	LateBy    time.Duration
	LateAfter int
	// IDPrefix is prepended to every event ID, so separate runs against the
	// same pipeline never reuse IDs. At most MaxIDPrefix identifier bytes.
	IDPrefix string
	// PadBytes adds valid filler to reach larger events: the correlation ID
	// first, then the event ID, the source ID and (http.request) the route.
	// At most MaxPadBytes; the schemas allow no larger valid event.
	PadBytes int
}

// Bounds of Spec fields.
const (
	MaxIDPrefix = 40
	MaxPadBytes = 400
)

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
	if spec.LateBy < 0 || spec.LateAfter < 0 || (spec.LateRate > 0 && spec.LateBy == 0) {
		return nil, fmt.Errorf("workload: late events need late_by > 0 and late_after >= 0")
	}
	for _, r := range []float64{spec.DuplicateRate, spec.InvalidRate, spec.HotKeyRate, spec.LateRate} {
		if r < 0 || r > 1 {
			return nil, fmt.Errorf("workload: rates must be in [0,1]")
		}
	}
	if spec.PadBytes < 0 || spec.PadBytes > MaxPadBytes {
		return nil, fmt.Errorf("workload: pad bytes must be in [0,%d]", MaxPadBytes)
	}
	if spec.IDPrefix != "" {
		if err := event.CheckIdentifier("id_prefix", spec.IDPrefix, MaxIDPrefix); err != nil {
			return nil, err
		}
	}
	return &Generator{spec: spec, rng: rand.New(rand.NewPCG(spec.Seed, spec.Seed^0x5f0e)), history: make([]Item, 0, historySize)}, nil
}

// Next returns the next item. Event times advance by Spec.Step from Spec.Start.
func (g *Generator) Next() Item {
	return g.next(func() time.Time { return g.spec.Start.Add(time.Duration(g.seq-1) * g.spec.Step) })
}

// NextAt returns the next item with nominal event time at (before disorder),
// e.g. its scheduled send time. A duplicate keeps its original event time.
func (g *Generator) NextAt(at time.Time) Item {
	return g.next(func() time.Time { return at })
}

func (g *Generator) next(nominal func() time.Time) Item {
	s := g.spec
	if len(g.history) > 0 && s.DuplicateRate > 0 && g.rng.Float64() < s.DuplicateRate {
		prev := g.history[g.rng.IntN(len(g.history))]
		cp := *prev.Sub
		return Item{Tenant: prev.Tenant, Sub: &cp, Kind: Duplicate}
	}
	g.seq++
	tenant := s.Tenants[g.rng.IntN(len(s.Tenants))]
	typ := s.Types[g.rng.IntN(len(s.Types))]
	src := g.rng.IntN(s.Sources)
	entity := g.rng.IntN(s.Entities)
	if s.HotKeyRate > 0 && g.rng.Float64() < s.HotKeyRate {
		src, entity = 0, 0
	}
	pad := g.pads()
	source := fmt.Sprintf("src-%d", src)
	if pad.source > 0 {
		source += "-" + padding(pad.source-1)
	}
	et := nominal()
	if s.Disorder > 0 {
		et = et.Add(-time.Duration(g.rng.Int64N(int64(s.Disorder))))
	}
	invalid := s.InvalidRate > 0 && g.rng.Float64() < s.InvalidRate
	late := !invalid && s.LateRate > 0 && g.seq > s.LateAfter && g.rng.Float64() < s.LateRate
	if late {
		et = et.Add(-s.LateBy)
	}
	id := fmt.Sprintf("%se-%08d", s.IDPrefix, g.seq)
	if pad.id > 0 {
		id += "-" + padding(pad.id-1)
	}
	sub := &event.Submission{
		EventID:       id,
		SourceID:      source,
		EventType:     typ,
		SchemaVersion: 1,
		EventTime:     et.UTC(),
		Payload:       g.payload(typ, entity, invalid, pad.route),
	}
	if pad.correlation > 0 {
		sub.CorrelationID = padding(pad.correlation)
	}
	it := Item{Tenant: tenant, Sub: sub, Kind: Normal}
	if invalid {
		it.Kind = Invalid
		return it
	}
	if late {
		it.Kind = Late // not kept for duplicates: a duplicate is a resend of an on-time event
		return it
	}
	if len(g.history) < historySize {
		g.history = append(g.history, it)
	} else {
		g.history[g.seq%historySize] = it
	}
	return it
}

// padSplit is how Spec.PadBytes is spread over the fields that can carry it.
type padSplit struct{ correlation, id, source, route int }

// pads fills fields in order up to their limits (event.MaxCorrelationLen; the
// identifier limits minus the generated part; the route limit of http.request).
func (g *Generator) pads() padSplit {
	rest := g.spec.PadBytes
	take := func(max int) int {
		n := min(rest, max)
		rest -= n
		return n
	}
	var p padSplit
	p.correlation = take(event.MaxCorrelationLen)
	p.id = take(event.MaxEventIDLen - len(g.spec.IDPrefix) - 13) // "e-" and up to 10 digits, "-"
	p.source = take(event.MaxSourceIDLen - 12)                   // "src-%d" and "-"
	p.route = take(100)                                          // route "/api/rN/" + padding stays <= 128
	return p
}

func (g *Generator) payload(typ string, entity int, invalid bool, routePad int) json.RawMessage {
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
		if routePad > 0 {
			route += "/" + padding(routePad-1)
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
