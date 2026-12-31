package pgstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const onlineMigrateAdvisoryLock = 7467819

const schemaMigrationsDDL = `
CREATE TABLE IF NOT EXISTS schema_migrations (
	name       text        PRIMARY KEY,
	applied_at timestamptz NOT NULL DEFAULT now()
);`

// OnlineMigration is one additive, backwards-compatible SchemaVersion=1 DDL
// step. ApplyOnline runs outside a transaction on live POP1/POP2 databases
// using non-blocking DDL (CREATE INDEX CONCURRENTLY, ADD CONSTRAINT ... NOT
// VALID + VALIDATE CONSTRAINT, ALTER TABLE ... SET (...)), and must be
// idempotent across interrupted runs. ApplyInTx runs the exact equivalent DDL
// inside Initialize's single empty-DB transaction so Initialize stays atomic.
type OnlineMigration struct {
	Name        string
	ApplyOnline func(ctx context.Context, conn *pgxpool.Conn) error
	ApplyInTx   func(ctx context.Context, tx pgx.Tx) error
}

type indexDef struct {
	name      string
	createSQL string // must contain "CONCURRENTLY" for ApplyOnline; stripped for ApplyInTx
}

var gcPartialIndexes = []indexDef{
	{
		name: "objects_gc_available_age",
		createSQL: `CREATE INDEX CONCURRENTLY objects_gc_available_age
			ON objects (unreferenced_at, object_id)
			WHERE state = 'available' AND unreferenced_at IS NOT NULL`,
	},
	{
		name: "objects_gc_uploading_age",
		createSQL: `CREATE INDEX CONCURRENTLY objects_gc_uploading_age
			ON objects (created_at, object_id)
			WHERE state = 'uploading'`,
	},
	{
		name: "objects_gc_deleting",
		createSQL: `CREATE INDEX CONCURRENTLY objects_gc_deleting
			ON objects (object_id)
			WHERE state = 'deleting'`,
	},
}

const metadataKVAutovacuumSQL = `ALTER TABLE metadata_kv SET (
	autovacuum_vacuum_scale_factor = 0.01,
	autovacuum_analyze_scale_factor = 0.01
)`

// onlineMigrations is the ordered manifest of SchemaVersion=1-compatible online
// DDL steps applied by `jetstream storage migrate` on existing databases and
// atomically by `Store.Initialize` on fresh databases so both produce the exact
// same schema.
var onlineMigrations = []OnlineMigration{
	{
		Name: "0001_objects_gc_partial_indexes",
		ApplyOnline: func(ctx context.Context, conn *pgxpool.Conn) error {
			for _, idx := range gcPartialIndexes {
				if err := ensureConcurrentIndex(ctx, conn, idx.name, idx.createSQL); err != nil {
					return err
				}
			}
			return nil
		},
		ApplyInTx: func(ctx context.Context, tx pgx.Tx) error {
			for _, idx := range gcPartialIndexes {
				if _, err := tx.Exec(ctx, stripConcurrently(idx.createSQL)); err != nil {
					return fmt.Errorf("create index %s: %w", idx.name, err)
				}
			}
			return nil
		},
	},
	{
		Name: "0002_metadata_kv_autovacuum",
		ApplyOnline: func(ctx context.Context, conn *pgxpool.Conn) error {
			_, err := conn.Exec(ctx, metadataKVAutovacuumSQL)
			return err
		},
		ApplyInTx: func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, metadataKVAutovacuumSQL)
			return err
		},
	},
}

func stripConcurrently(sql string) string {
	return strings.Replace(sql, " CONCURRENTLY ", " ", 1)
}

// applyOnlineMigrationsInTx applies every compiled online migration inside
// Initialize's empty-database transaction and records each in
// schema_migrations so fresh and migrated databases hold the exact same state.
func applyOnlineMigrationsInTx(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, schemaMigrationsDDL); err != nil {
		return fmt.Errorf("pgstore: create schema_migrations table: %w", err)
	}
	for _, m := range onlineMigrations {
		if err := m.ApplyInTx(ctx, tx); err != nil {
			return fmt.Errorf("pgstore: online migration %s: %w", m.Name, err)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO schema_migrations (name) VALUES ($1) ON CONFLICT (name) DO NOTHING`, m.Name); err != nil {
			return fmt.Errorf("pgstore: record online migration %s: %w", m.Name, err)
		}
	}
	return nil
}

// OnlineMigrationNames returns the ordered names of all compiled online
// migrations.
func OnlineMigrationNames() []string {
	names := make([]string, len(onlineMigrations))
	for i, m := range onlineMigrations {
		names[i] = m.Name
	}
	return names
}

// MigrateOnline applies every pending SchemaVersion=1-compatible online DDL
// migration in order, returning the names of migrations applied during this
// call. It is idempotent and safe to run concurrently against a live database:
// a session advisory lock serializes runners, statement_timeout is disabled on
// the dedicated migration connection so concurrent index builds on multi-million
// row tables do not trip the 10s write timeout, and any INVALID index left by an
// interrupted run is dropped concurrently and rebuilt.
func (s *Store) MigrateOnline(ctx context.Context) ([]string, error) {
	if _, err := s.CheckVersions(ctx); err != nil {
		return nil, err
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("pgstore: migrate online acquire: %w", err)
	}
	var (
		locked       bool
		timeoutReset bool
		discardConn  bool
	)
	defer func() {
		cleanCtx := context.WithoutCancel(ctx)
		if timeoutReset {
			if _, rerr := conn.Exec(cleanCtx, `RESET statement_timeout`); rerr != nil {
				discardConn = true
			}
		}
		if locked {
			if _, uerr := conn.Exec(cleanCtx, `SELECT pg_advisory_unlock($1)`, onlineMigrateAdvisoryLock); uerr != nil {
				discardConn = true
			}
		}
		if discardConn {
			_ = conn.Conn().Close(cleanCtx)
		}
		conn.Release()
	}()

	// Use pg_try_advisory_lock in a short poll loop rather than blocking in
	// pg_advisory_lock: a backend blocked inside pg_advisory_lock holds a
	// virtual XID that CREATE INDEX CONCURRENTLY waits on, causing a 40P01
	// deadlock between concurrent MigrateOnline callers.
	if err := acquireSessionAdvisoryLock(ctx, conn, onlineMigrateAdvisoryLock); err != nil {
		return nil, fmt.Errorf("pgstore: migrate online lock: %w", err)
	}
	locked = true

	if _, err := conn.Exec(ctx, `SET statement_timeout = 0`); err != nil {
		discardConn = true
		return nil, fmt.Errorf("pgstore: migrate online disable statement_timeout: %w", err)
	}
	timeoutReset = true

	if _, err := conn.Exec(ctx, schemaMigrationsDDL); err != nil {
		return nil, fmt.Errorf("pgstore: ensure schema_migrations: %w", err)
	}

	appliedSet, err := loadAppliedOnlineMigrations(ctx, conn)
	if err != nil {
		return nil, err
	}

	var applied []string
	for _, m := range onlineMigrations {
		if appliedSet[m.Name] {
			continue
		}
		if err := m.ApplyOnline(ctx, conn); err != nil {
			return applied, fmt.Errorf("pgstore: online migration %s: %w", m.Name, err)
		}
		if _, err := conn.Exec(ctx,
			`INSERT INTO schema_migrations (name) VALUES ($1) ON CONFLICT (name) DO NOTHING`, m.Name); err != nil {
			return applied, fmt.Errorf("pgstore: record online migration %s: %w", m.Name, err)
		}
		applied = append(applied, m.Name)
	}
	return applied, nil
}

// AppliedOnlineMigrations returns the recorded online migration names in
// application order. If schema_migrations does not exist yet it returns nil, nil.
func (s *Store) AppliedOnlineMigrations(ctx context.Context) ([]string, error) {
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT to_regclass('schema_migrations') IS NOT NULL`).Scan(&exists); err != nil {
		return nil, fmt.Errorf("pgstore: check schema_migrations: %w", err)
	}
	if !exists {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `SELECT name FROM schema_migrations ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("pgstore: read schema_migrations: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("pgstore: scan schema_migrations: %w", err)
	}
	return out, nil
}

func loadAppliedOnlineMigrations(ctx context.Context, conn *pgxpool.Conn) (map[string]bool, error) {
	rows, err := conn.Query(ctx, `SELECT name FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("pgstore: query schema_migrations: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("pgstore: scan schema_migrations: %w", err)
	}
	out := make(map[string]bool, len(names))
	for _, n := range names {
		out[n] = true
	}
	return out, nil
}

func acquireSessionAdvisoryLock(ctx context.Context, conn *pgxpool.Conn, key int64) error {
	for {
		var ok bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&ok); err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// ensureConcurrentIndex builds name via createSQL (which must use CONCURRENTLY).
// If a valid index already exists it is a no-op; if an INVALID index remains
// from a previously interrupted CONCURRENTLY build it is dropped concurrently
// first and recreated.
func ensureConcurrentIndex(ctx context.Context, conn *pgxpool.Conn, name, createSQL string) error {
	var valid bool
	err := conn.QueryRow(ctx, `
		SELECT i.indisvalid
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relname = $1`, name).Scan(&valid)
	switch {
	case err == nil && valid:
		return nil
	case err == nil && !valid:
		if _, derr := conn.Exec(ctx, `DROP INDEX CONCURRENTLY IF EXISTS `+pgx.Identifier{name}.Sanitize()); derr != nil {
			return fmt.Errorf("drop invalid index %s: %w", name, derr)
		}
	case !errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("check index %s: %w", name, err)
	}
	if _, err := conn.Exec(ctx, createSQL); err != nil {
		return fmt.Errorf("create index %s: %w", name, err)
	}
	return nil
}
