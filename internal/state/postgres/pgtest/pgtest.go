// Package pgtest provides throwaway PostgreSQL databases for tests. It reads
// SF_POSTGRES_DSN (no password) and SF_POSTGRES_PASSWORD_FILE, as set by
// scripts/test/integration.sh, and skips the test when they are absent.
package pgtest

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/M-amir1998/StreamForge/internal/state/postgres"
)

// Base returns the configuration of the server's default database.
func Base(t testing.TB) postgres.Config {
	t.Helper()
	dsn := os.Getenv("SF_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SF_POSTGRES_DSN not set; run scripts/test/integration.sh")
	}
	cfg := postgres.Config{DSN: dsn, MaxConns: 8, TxTimeout: 10 * time.Second, LockTimeout: 5 * time.Second}
	if p := os.Getenv("SF_POSTGRES_PASSWORD_FILE"); p != "" {
		b, err := os.ReadFile(p) //nolint:gosec // test secret path from the environment
		if err != nil {
			t.Fatalf("password file: %v", err)
		}
		cfg.Password = strings.TrimSpace(string(b))
	}
	return cfg
}

// WithDatabase returns dsn pointing at database db.
func WithDatabase(dsn, db string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		panic(err)
	}
	u.Path = "/" + db
	return u.String()
}

// Exec runs one statement on the base database.
func Exec(t testing.TB, base postgres.Config, sql string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cc, err := pgx.ParseConfig(base.DSN)
	if err != nil {
		t.Fatal(err)
	}
	cc.Password = base.Password
	conn, err := pgx.ConnectConfig(ctx, cc)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// FreshDB creates an empty database, dropped when the test ends, and
// returns a configuration pointing at it.
func FreshDB(t testing.TB, name string) postgres.Config {
	t.Helper()
	base := Base(t)
	db := fmt.Sprintf("sf_it_%s_%d_%d", name, time.Now().UnixNano()%1_000_000_000, rand.IntN(1000))
	Exec(t, base, "CREATE DATABASE "+pgx.Identifier{db}.Sanitize())
	t.Cleanup(func() { Exec(t, base, "DROP DATABASE IF EXISTS "+pgx.Identifier{db}.Sanitize()+" WITH (FORCE)") })
	cfg := base
	cfg.DSN = WithDatabase(base.DSN, db)
	return cfg
}

// Open opens and migrates a store, closed when the test ends.
func Open(t testing.TB, cfg postgres.Config) *postgres.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := postgres.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if _, err := postgres.Migrate(ctx, s.Pool(), postgres.Migrations()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return s
}

// ExplainPrepared prepares query as a cached prepared statement would be,
// and returns the plan of its execution with args under the plan cache mode
// mode (force_custom_plan, force_generic_plan) and the extra settings, in a
// transaction that is rolled back. EXPLAIN EXECUTE takes literals, so args
// (the test's own values: strings, times, integers) are inlined.
func ExplainPrepared(t testing.TB, pool *pgxpool.Pool, query string, args []any, mode string, settings ...string) string {
	t.Helper()
	ctx := context.Background()
	lits := make([]string, len(args))
	for i, a := range args {
		switch v := a.(type) {
		case string:
			lits[i] = "'" + strings.ReplaceAll(v, "'", "''") + "'"
		case time.Time:
			lits[i] = "'" + v.UTC().Format(time.RFC3339Nano) + "'"
		case int, int32, int64, bool:
			lits[i] = fmt.Sprint(v)
		default:
			t.Fatalf("ExplainPrepared: argument %d has unsupported type %T", i, a)
		}
	}
	// PREPARE is per session and not transactional: a fresh name each time.
	name := fmt.Sprintf("explain_%d", rand.Uint64())
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, set := range append([]string{"SET LOCAL plan_cache_mode = " + mode, "PREPARE " + name + " AS " + query}, settings...) {
		if _, err := tx.Exec(ctx, set); err != nil {
			t.Fatalf("%s: %v", set, err)
		}
	}
	rows, err := tx.Query(ctx, "EXPLAIN (COSTS OFF) EXECUTE "+name+"("+strings.Join(lits, ",")+")")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line + "\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "DEALLOCATE "+name); err != nil {
		t.Fatal(err)
	}
	return plan.String()
}

// KeysetInIndexCond reports whether a plan compares a row keyset (ROW(...))
// and does so only in index conditions: a filter would read every row before
// the cursor and discard it.
func KeysetInIndexCond(plan string) bool {
	for _, line := range strings.Split(plan, "\n") {
		if strings.Contains(line, "ROW(") && !strings.Contains(line, "Index Cond:") {
			return false
		}
	}
	return strings.Contains(plan, "ROW(")
}
