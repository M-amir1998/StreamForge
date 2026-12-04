package schema

import (
	"math"

	"github.com/M-amir1998/StreamForge/internal/event"
)

// Metric is one numeric observation extracted from a payload for aggregation.
type Metric struct {
	Name  string
	Value float64
}

// Payload is a typed, validated event body. Implementations are plain value
// structs; the registry decodes JSON into them strictly (unknown fields rejected).
type Payload interface {
	// Validate checks field presence and ranges.
	Validate() error
	// Entity returns the natural entity identifier (device, route, sku, host),
	// used as the default aggregation dimension.
	Entity() string
	// Metrics returns the numeric observations carried by the payload.
	Metrics() []Metric
}

func finite(field string, v, lo, hi float64) error {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return event.Invalid(event.CodeInvalidPayload, field, "must be finite")
	}
	if v < lo || v > hi {
		return event.Invalid(event.CodeInvalidPayload, field, "must be in [%g,%g]", lo, hi)
	}
	return nil
}

func ident(field, v string, maxLen int) error {
	if err := event.CheckIdentifier(field, v, maxLen); err != nil {
		ve := err.(*event.ValidationError)
		ve.Code = event.CodeInvalidPayload
		return ve
	}
	return nil
}

// TemperatureV1 is "device.temperature" v1: a device telemetry reading.
// Unit is one of C, F, K; normalization converts to Celsius.
type TemperatureV1 struct {
	DeviceID string  `json:"device_id"`
	Value    float64 `json:"value"`
	Unit     string  `json:"unit"`
	// BatteryPct is an additive optional field (added in v1 without a version bump).
	BatteryPct *float64 `json:"battery_pct,omitempty"`
}

// Validate implements Payload.
func (p TemperatureV1) Validate() error {
	if err := ident("device_id", p.DeviceID, 64); err != nil {
		return err
	}
	switch p.Unit {
	case "C":
		if err := finite("value", p.Value, -90, 150); err != nil {
			return err
		}
	case "F":
		if err := finite("value", p.Value, -130, 302); err != nil {
			return err
		}
	case "K":
		if err := finite("value", p.Value, 183.15, 423.15); err != nil {
			return err
		}
	default:
		return event.Invalid(event.CodeInvalidPayload, "unit", "must be C, F or K")
	}
	if p.BatteryPct != nil {
		return finite("battery_pct", *p.BatteryPct, 0, 100)
	}
	return nil
}

// Entity implements Payload.
func (p TemperatureV1) Entity() string { return p.DeviceID }

// Celsius returns the reading in degrees Celsius.
func (p TemperatureV1) Celsius() float64 {
	switch p.Unit {
	case "F":
		return (p.Value - 32) * 5 / 9
	case "K":
		return p.Value - 273.15
	default:
		return p.Value
	}
}

// Metrics implements Payload.
func (p TemperatureV1) Metrics() []Metric {
	m := []Metric{{Name: "temperature_c", Value: p.Celsius()}}
	if p.BatteryPct != nil {
		m = append(m, Metric{Name: "battery_pct", Value: *p.BatteryPct})
	}
	return m
}

// HTTPRequestV1 is "http.request" v1: a synthetic HTTP access observation.
type HTTPRequestV1 struct {
	Service   string  `json:"service"`
	Route     string  `json:"route"`
	Method    string  `json:"method"`
	Status    int     `json:"status"`
	LatencyMS float64 `json:"latency_ms"`
	Bytes     int64   `json:"bytes"`
}

var allowedMethods = map[string]bool{"GET": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true, "HEAD": true, "OPTIONS": true}

// Validate implements Payload.
func (p HTTPRequestV1) Validate() error {
	if err := ident("service", p.Service, 64); err != nil {
		return err
	}
	if p.Route == "" || len(p.Route) > 128 || p.Route[0] != '/' {
		return event.Invalid(event.CodeInvalidPayload, "route", "must start with '/' and be at most 128 bytes")
	}
	for i := 0; i < len(p.Route); i++ {
		if c := p.Route[i]; c < 0x21 || c > 0x7e {
			return event.Invalid(event.CodeInvalidPayload, "route", "must be printable ASCII without spaces")
		}
	}
	if !allowedMethods[p.Method] {
		return event.Invalid(event.CodeInvalidPayload, "method", "unsupported method")
	}
	if p.Status < 100 || p.Status > 599 {
		return event.Invalid(event.CodeInvalidPayload, "status", "must be in [100,599]")
	}
	if p.Bytes < 0 || p.Bytes > 1<<40 {
		return event.Invalid(event.CodeInvalidPayload, "bytes", "must be in [0,2^40]")
	}
	return finite("latency_ms", p.LatencyMS, 0, 600000)
}

// Entity implements Payload.
func (p HTTPRequestV1) Entity() string { return p.Service + p.Route }

// Metrics implements Payload.
func (p HTTPRequestV1) Metrics() []Metric {
	errVal := 0.0
	if p.Status >= 500 {
		errVal = 1
	}
	return []Metric{{Name: "latency_ms", Value: p.LatencyMS}, {Name: "server_error", Value: errVal}}
}

// InventoryLevelV1 is "inventory.level" v1: non-transactional stock telemetry.
type InventoryLevelV1 struct {
	SKU       string `json:"sku"`
	Warehouse string `json:"warehouse"`
	Quantity  int64  `json:"quantity"`
}

// Validate implements Payload.
func (p InventoryLevelV1) Validate() error {
	if err := ident("sku", p.SKU, 64); err != nil {
		return err
	}
	if err := ident("warehouse", p.Warehouse, 64); err != nil {
		return err
	}
	if p.Quantity < 0 || p.Quantity > 1_000_000_000 {
		return event.Invalid(event.CodeInvalidPayload, "quantity", "must be in [0,1e9]")
	}
	return nil
}

// Entity implements Payload.
func (p InventoryLevelV1) Entity() string { return p.Warehouse + ":" + p.SKU }

// Metrics implements Payload. Quantities up to 1e9 are exact in float64.
func (p InventoryLevelV1) Metrics() []Metric {
	return []Metric{{Name: "quantity", Value: float64(p.Quantity)}}
}

// InfraHealthV1 is "infra.health" v1: host health sample.
type InfraHealthV1 struct {
	Host    string  `json:"host"`
	CPUPct  float64 `json:"cpu_pct"`
	MemPct  float64 `json:"mem_pct"`
	Healthy bool    `json:"healthy"`
}

// Validate implements Payload.
func (p InfraHealthV1) Validate() error {
	if err := ident("host", p.Host, 64); err != nil {
		return err
	}
	if err := finite("cpu_pct", p.CPUPct, 0, 100); err != nil {
		return err
	}
	return finite("mem_pct", p.MemPct, 0, 100)
}

// Entity implements Payload.
func (p InfraHealthV1) Entity() string { return p.Host }

// Metrics implements Payload.
func (p InfraHealthV1) Metrics() []Metric {
	unhealthy := 0.0
	if !p.Healthy {
		unhealthy = 1
	}
	return []Metric{{Name: "cpu_pct", Value: p.CPUPct}, {Name: "mem_pct", Value: p.MemPct}, {Name: "unhealthy", Value: unhealthy}}
}

// Normalizer is implemented by payloads that have a canonical unit or
// representation different from what producers may send.
type Normalizer interface {
	Normalize() Payload
}

// Normalize converts the reading to Celsius, rounded to 1e-6 so the result is
// deterministic and free of conversion noise (e.g. 71.6°F → 22 °C exactly).
func (p TemperatureV1) Normalize() Payload {
	p.Value = math.Round(p.Celsius()*1e6) / 1e6
	p.Unit = "C"
	return p
}
