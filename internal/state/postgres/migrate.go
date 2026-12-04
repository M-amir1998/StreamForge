package postgres

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var embedded embed.FS

// Migrations returns the embedded migration set.
func Migrations() fs.FS {
	sub, err := fs.Sub(embedded, "migrations")
	if err != nil {
		panic(err) // embedded directory always exists
	}
	return sub
}

// Migration is one numbered SQL file.
type Migration struct {
	Version  int
	Name     string
	SQL      string
	Checksum string
}

// LoadMigrations reads NNNN_name.sql files from fsys in version order.
func LoadMigrations(fsys fs.FS) ([]Migration, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	var out []Migration
	seen := map[int]bool{}
	for _, e := range entries {
		if e.IsDir() || path.Ext(e.Name()) != ".sql" {
			continue
		}
		num, name, ok := strings.Cut(strings.TrimSuffix(e.Name(), ".sql"), "_")
		v, err := strconv.Atoi(num)
		if !ok || err != nil || v <= 0 {
			return nil, fmt.Errorf("migrate: file %q must be named NNNN_name.sql", e.Name())
		}
		if seen[v] {
			return nil, fmt.Errorf("migrate: duplicate version %d", v)
		}
		seen[v] = true
		b, err := fs.ReadFile(fsys, e.Name())
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(b)
		out = append(out, Migration{Version: v, Name: name, SQL: string(b), Checksum: hex.EncodeToString(sum[:])})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	return out, nil
}

// ErrChecksum is returned when an applied migration's file was edited.
var ErrChecksum = errors.New("migrate: applied migration was modified")

const migrationLock = 0x5f53_4d49_4752 // arbitrary project-wide advisory lock key

// Migrate applies pending migrations, each in its own transaction holding a
// transaction-scoped advisory lock (so concurrent migrators serialize and the
// lock is released even if a connection dies). A failing migration rolls back
// completely and is not recorded. Applied migrations are verified by checksum.
// It never drops or rewrites existing objects.
func Migrate(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) (applied []int, err error) {
	return MigrateSet(ctx, pool, Set{FS: fsys, Table: "sf_schema_migrations"})
}

// Set is an independent migration sequence with its own bookkeeping table.
// Schema, if set, is created first and holds the bookkeeping table (the
// analytics projection keeps its schema separate from the state store's).
type Set struct {
	FS     fs.FS
	Schema string // optional; a plain identifier
	Table  string // bookkeeping table name (plain identifier)
}

var identRE = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

// MigrateSet applies a migration set (see Migrate).
func MigrateSet(ctx context.Context, pool *pgxpool.Pool, set Set) (applied []int, err error) {
	if !identRE.MatchString(set.Table) || (set.Schema != "" && !identRE.MatchString(set.Schema)) {
		return nil, errors.New("migrate: schema and table must be plain lowercase identifiers")
	}
	table := set.Table
	if set.Schema != "" {
		table = set.Schema + "." + set.Table
	}
	ms, err := LoadMigrations(set.FS)
	if err != nil {
		return nil, err
	}
	// Concurrent first-time migrators would race on CREATE TABLE IF NOT
	// EXISTS; create the bookkeeping table under the same lock.
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(migrationLock)); err != nil {
			return err
		}
		if set.Schema != "" {
			if _, err := tx.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+set.Schema); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+table+` (
			version integer PRIMARY KEY, name text NOT NULL, checksum char(64) NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())`)
		return err
	}); err != nil {
		return nil, fmt.Errorf("migrate: bookkeeping table: %w", err)
	}
	for _, m := range ms {
		did, err := applyOne(ctx, pool, table, m)
		if err != nil {
			return applied, err
		}
		if did {
			applied = append(applied, m.Version)
		}
	}
	return applied, nil
}

func applyOne(ctx context.Context, pool *pgxpool.Pool, table string, m Migration) (bool, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, int64(migrationLock)); err != nil {
		return false, err
	}
	var sum string
	err = tx.QueryRow(ctx, `SELECT checksum FROM `+table+` WHERE version = $1`, m.Version).Scan(&sum)
	switch {
	case err == nil:
		if sum != m.Checksum {
			return false, fmt.Errorf("%w: version %d (%s)", ErrChecksum, m.Version, m.Name)
		}
		return false, nil
	case !errors.Is(err, pgx.ErrNoRows):
		return false, err
	}
	if _, err := tx.Exec(ctx, m.SQL); err != nil {
		return false, fmt.Errorf("migrate: version %d (%s): %w", m.Version, m.Name, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO `+table+` (version, name, checksum) VALUES ($1, $2, $3)`, m.Version, m.Name, m.Checksum); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
