// Package config loads typed service configuration.
//
// Precedence (highest first): command-line flags handled by the caller,
// environment variables (SF_*), the JSON config file, built-in defaults.
// The file is parsed strictly (unknown fields are errors). Secrets are never
// put in the file: fields tagged secret accept only *_FILE environment
// variables pointing at a mounted file, and are redacted in diagnostics.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
)

// Duration is a time.Duration encoded as a Go duration string in JSON ("5s").
type Duration struct{ time.Duration }

// MarshalJSON implements json.Marshaler.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }

// UnmarshalJSON implements json.Unmarshaler.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"5s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	d.Duration = v
	return nil
}

// Load fills dst (pointer to struct, pre-populated with defaults) from an
// optional JSON file and from environment variables named by `env` tags.
func Load(path string, dst any, getenv func(string) string) error {
	if getenv == nil {
		getenv = os.Getenv
	}
	if path != "" {
		b, err := os.ReadFile(path) //nolint:gosec // operator-supplied config path
		if err != nil {
			return fmt.Errorf("config: %w", err)
		}
		if len(b) > 1<<20 {
			return errors.New("config: file larger than 1 MiB")
		}
		if err := event.DecodeStrict(b, dst); err != nil {
			return fmt.Errorf("config: %s: %w", path, err)
		}
	}
	return applyEnv(reflect.ValueOf(dst).Elem(), getenv)
}

var durationType = reflect.TypeOf(Duration{})

func applyEnv(v reflect.Value, getenv func(string) string) error {
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		f, fv := t.Field(i), v.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Type.Kind() == reflect.Struct && f.Type != durationType {
			if err := applyEnv(fv, getenv); err != nil {
				return err
			}
			continue
		}
		name := f.Tag.Get("env")
		if name == "" {
			continue
		}
		raw := getenv(name)
		if f.Tag.Get("secret") == "true" {
			if raw != "" {
				return fmt.Errorf("config: %s must not carry a secret inline; use %s_FILE", name, name)
			}
			p := getenv(name + "_FILE")
			if p == "" {
				continue
			}
			b, err := os.ReadFile(p) //nolint:gosec // mounted secret path
			if err != nil {
				return fmt.Errorf("config: %s_FILE: %w", name, err)
			}
			raw = strings.TrimSpace(string(b))
		}
		if raw == "" {
			continue
		}
		if err := setField(fv, raw); err != nil {
			return fmt.Errorf("config: %s: %w", name, err)
		}
	}
	return nil
}

func setField(fv reflect.Value, raw string) error {
	if fv.Type() == durationType {
		d, err := time.ParseDuration(raw)
		if err != nil {
			return err
		}
		fv.Set(reflect.ValueOf(Duration{d}))
		return nil
	}
	switch fv.Kind() {
	case reflect.String:
		fv.SetString(raw)
	case reflect.Bool:
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return err
		}
		fv.SetBool(b)
	case reflect.Int, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(raw, 10, fv.Type().Bits())
		if err != nil {
			return err
		}
		fv.SetInt(n)
	case reflect.Float64:
		n, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return err
		}
		fv.SetFloat(n)
	case reflect.Slice:
		if fv.Type().Elem().Kind() != reflect.String {
			return errors.New("unsupported slice type")
		}
		parts := strings.Split(raw, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		fv.Set(reflect.ValueOf(out))
	default:
		return fmt.Errorf("unsupported field kind %s", fv.Kind())
	}
	return nil
}

// CheckListenAddr validates host:port and refuses non-loopback binds unless allowed.
func CheckListenAddr(name, addr string, allowPublic bool) error {
	if addr == "" {
		return nil // listener disabled
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("config: %s: %w", name, err)
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 0 || p > 65535 {
		return fmt.Errorf("config: %s: invalid port %q", name, port)
	}
	if allowPublic {
		return nil
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("config: %s %q is not a loopback address; set SF_ALLOW_PUBLIC_BIND=true to expose it deliberately", name, addr)
	}
	return nil
}

// Redacted returns a JSON rendering of cfg with secret fields replaced.
func Redacted(cfg any) ([]byte, error) {
	v := reflect.New(reflect.TypeOf(cfg)).Elem()
	v.Set(reflect.ValueOf(cfg))
	redact(v)
	return json.MarshalIndent(v.Interface(), "", "  ")
}

func redact(v reflect.Value) {
	t := v.Type()
	for i := 0; i < t.NumField(); i++ {
		f, fv := t.Field(i), v.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Tag.Get("secret") == "true" && fv.Kind() == reflect.String && fv.String() != "" {
			fv.SetString("[redacted]")
			continue
		}
		if f.Type.Kind() == reflect.Struct && f.Type != durationType {
			redact(fv)
		}
	}
}
