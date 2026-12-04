package postgres

import (
	"context"
	"strings"
	"testing"
	"testing/fstest"
)

func TestDSNHasPassword(t *testing.T) {
	for dsn, want := range map[string]bool{
		"postgres://u@h:5432/db?sslmode=disable": false,
		"postgres://u:pw@h/db":                   true,
		"postgresql://u@h/db?password=pw":        true,
		"host=h user=u dbname=db":                false,
		"host=h user=u Password=pw":              true,
		"postgres://%zz":                         true, // unparseable: refused
	} {
		if got := DSNHasPassword(dsn); got != want {
			t.Errorf("%q: got %v", dsn, got)
		}
	}
}

func TestOpenRefusesPasswordWithoutEchoingIt(t *testing.T) {
	_, err := Open(context.Background(), Config{DSN: "postgres://u:hunter2@127.0.0.1:1/db"})
	if err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("got %v", err)
	}
}

func TestLoadMigrations(t *testing.T) {
	ms, err := LoadMigrations(Migrations())
	if err != nil || len(ms) == 0 || ms[0].Version != 1 || len(ms[0].Checksum) != 64 {
		t.Fatalf("embedded: %+v %v", ms, err)
	}
	for name, fsys := range map[string]fstest.MapFS{
		"bad name":  {"one.sql": {Data: []byte("SELECT 1")}},
		"duplicate": {"0001_a.sql": {Data: []byte("SELECT 1")}, "0001_b.sql": {Data: []byte("SELECT 1")}},
	} {
		if _, err := LoadMigrations(fsys); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	ms, _ = LoadMigrations(fstest.MapFS{"0010_c.sql": {Data: []byte("x")}, "0002_b.sql": {Data: []byte("y")}, "README.md": {Data: []byte("z")}})
	if len(ms) != 2 || ms[0].Version != 2 || ms[1].Version != 10 {
		t.Fatalf("ordering: %+v", ms)
	}
}
