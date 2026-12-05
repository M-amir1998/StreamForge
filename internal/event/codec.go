package event

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
)

// MaxEnvelopeBytes bounds a single encoded envelope (payload plus metadata).
const MaxEnvelopeBytes = MaxPayloadBytes + 4<<10

var newline = []byte{10}

// MaxJSONDepth bounds nesting of any decoded document.
const MaxJSONDepth = 16

// DecodeStrict decodes exactly one JSON value into v. Beyond encoding/json's
// DisallowUnknownFields it also enforces, via a bounded token pre-pass:
//   - no duplicate object keys at any depth (compared case-insensitively,
//     because encoding/json matches field names case-insensitively and
//     "last duplicate wins" would let two parsers disagree on a value);
//   - top-level keys must match a struct field's JSON name exactly (case-sensitive);
//   - nesting depth at most MaxJSONDepth;
//   - no trailing data.
//
// The caller is responsible for bounding len(data).
func DecodeStrict(data []byte, v any) error {
	if err := checkKeys(data, fieldNames(v)); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return Invalid(CodeMalformed, "", "%s", jsonErrDetail(err))
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Invalid(CodeMalformed, "", "trailing data after JSON value")
	}
	return nil
}

var fieldNameCache sync.Map // reflect.Type -> map[string]bool

// fieldNames returns the exact JSON names of v's struct fields, or nil if v is
// not a pointer to a struct (no top-level exact-name check is then applied).
func fieldNames(v any) map[string]bool {
	t := reflect.TypeOf(v)
	if t == nil || t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Struct {
		return nil
	}
	t = t.Elem()
	if m, ok := fieldNameCache.Load(t); ok {
		return m.(map[string]bool)
	}
	m := map[string]bool{}
	collectFieldNames(t, m)
	fieldNameCache.Store(t, m)
	return m
}

// collectFieldNames follows encoding/json's rules for the cases StreamForge
// uses: tagged names, untagged exported names, and untagged embedded structs
// whose fields are promoted to the parent object.
func collectFieldNames(t reflect.Type, m map[string]bool) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if f.Anonymous && name == "" && f.Type.Kind() == reflect.Struct {
			collectFieldNames(f.Type, m)
			continue
		}
		if !f.IsExported() {
			continue
		}
		if name == "" {
			name = f.Name
		}
		m[name] = true
	}
}

type frame struct {
	object bool
	keys   map[string]bool
	expect bool // next string token in this object is a key
}

// checkKeysTokens walks the token stream of encoding/json once. It is
// bounded by len(data) and MaxJSONDepth. checkKeys is the fast path; this
// is its reference (differential fuzz test) and its fallback for malformed
// input, so syntax errors are reported exactly as before.
func checkKeysTokens(data []byte, topLevel map[string]bool) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var stack []*frame
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return Invalid(CodeMalformed, "", "%s", jsonErrDetail(err))
		}
		var top *frame
		if len(stack) > 0 {
			top = stack[len(stack)-1]
		}
		if top != nil && top.object && top.expect {
			if d, ok := tok.(json.Delim); ok && d == '}' {
				stack = stack[:len(stack)-1]
				markValueDone(stack)
				continue
			}
			key, _ := tok.(string)
			lk := strings.ToLower(key)
			if top.keys[lk] {
				return Invalid(CodeMalformed, key, "duplicate object key")
			}
			top.keys[lk] = true
			if len(stack) == 1 && topLevel != nil && !topLevel[key] {
				return Invalid(CodeMalformed, key, "unknown field (field names are case-sensitive)")
			}
			top.expect = false
			continue
		}
		switch d := tok.(type) {
		case json.Delim:
			switch d {
			case '{', '[':
				if len(stack) >= MaxJSONDepth {
					return Invalid(CodeMalformed, "", "nesting deeper than %d", MaxJSONDepth)
				}
				stack = append(stack, &frame{object: d == '{', keys: map[string]bool{}, expect: d == '{'})
			case '}', ']':
				stack = stack[:len(stack)-1]
				markValueDone(stack)
			}
		default:
			markValueDone(stack)
		}
	}
}

// markValueDone records that a value inside the current object was consumed,
// so the next token is a key.
func markValueDone(stack []*frame) {
	if n := len(stack); n > 0 && stack[n-1].object {
		stack[n-1].expect = true
	}
}

func jsonErrDetail(err error) string {
	var se *json.SyntaxError
	var te *json.UnmarshalTypeError
	switch {
	case errors.As(err, &se):
		return fmt.Sprintf("invalid JSON at byte %d", se.Offset)
	case errors.As(err, &te):
		return fmt.Sprintf("field %q has wrong type %s", te.Field, te.Value)
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected end of JSON"
	default:
		// Includes "unknown field" messages; bounded length to keep error bodies small.
		s := err.Error()
		if len(s) > 200 {
			s = s[:200]
		}
		return s
	}
}

// DecodeEnvelope decodes a wire envelope (as stored on topics) strictly and
// normalizes timestamps to UTC. It does not validate payload semantics.
func DecodeEnvelope(data []byte) (*Envelope, error) {
	if len(data) > MaxEnvelopeBytes {
		return nil, Invalid(CodePayloadTooLarge, "", "envelope %d bytes exceeds %d", len(data), MaxEnvelopeBytes)
	}
	var e Envelope
	if err := DecodeStrict(data, &e); err != nil {
		return nil, err
	}
	e.EventTime = e.EventTime.UTC()
	e.ReceivedAt = e.ReceivedAt.UTC()
	return &e, nil
}

// EncodeEnvelope encodes an envelope for the wire. Encoding is deterministic
// for a given envelope because struct fields have a fixed order.
// HTML escaping is disabled so canonical payload bytes are preserved verbatim.
func EncodeEnvelope(e *Envelope) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(e); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), newline), nil
}
