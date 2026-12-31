package pgstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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

type constraintDef struct {
	table string
	name  string
	def   string
}

var domainCheckConstraints = []constraintDef{
	{table: "hot_batches", name: "hot_batches_first_seq_check", def: "CHECK (first_seq > 0)"},
	{table: "hot_batches", name: "hot_batches_witnessed_check", def: "CHECK (min_witnessed_us <= max_witnessed_us)"},
	{table: "active_segment_blocks", name: "active_segment_blocks_ordinal_check", def: "CHECK (ordinal >= 0)"},
	{table: "active_segment_blocks", name: "active_segment_blocks_min_seq_check", def: "CHECK (min_seq > 0)"},
	{table: "active_segment_blocks", name: "active_segment_blocks_seq_range_check", def: "CHECK (max_seq >= min_seq)"},
	{table: "active_segment_blocks", name: "active_segment_blocks_event_count_seq_check", def: "CHECK (max_seq - min_seq + 1 = event_count)"},
	{table: "active_segment_blocks", name: "active_segment_blocks_witnessed_check", def: "CHECK (min_witnessed_us <= max_witnessed_us)"},
	{table: "active_segment_blocks", name: "active_segment_blocks_compressed_length_check", def: "CHECK (compressed_length > 0)"},
	{table: "active_segment_blocks", name: "active_segment_blocks_uncompressed_length_check", def: "CHECK (uncompressed_length >= 0)"},
	{table: "generation_blocks", name: "generation_blocks_ordinal_check", def: "CHECK (ordinal >= 0)"},
	{table: "generation_blocks", name: "generation_blocks_compressed_length_check", def: "CHECK (compressed_length > 0)"},
	{table: "segments", name: "segments_segment_index_check", def: "CHECK (segment_index >= 0)"},
	{table: "segments", name: "segments_revision_check", def: "CHECK (revision >= 0)"},
	{table: "objects", name: "objects_uploading_unreferenced_check", def: "CHECK (NOT (state = 'uploading' AND unreferenced_at IS NOT NULL))"},
}

const segmentsCurrentGenFKDef = `FOREIGN KEY (current_generation_id, namespace, segment_index)
	REFERENCES segment_generations (generation_id, namespace, segment_index)
	DEFERRABLE INITIALLY DEFERRED`

const objectsReferencedConstraintName = "objects_referenced_must_be_available"

// Statement-level AFTER UPDATE trigger using a transition table (new_rows)
// enforces C2 in one single SQL query per UPDATE instead of N*4 PL/pgSQL
// per-row SPI calls, eliminating ~100ms of fence-lock overhead on 1000-row
// ClaimObjects batches while preserving identical DB-level protection.
const objectsReferencedTriggerFuncSQL = `
CREATE OR REPLACE FUNCTION objects_forbid_non_available_when_referenced()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
	bad_id    bigint;
	bad_state text;
BEGIN
	SELECT r.object_id, r.state INTO bad_id, bad_state
	FROM new_rows r
	JOIN old_rows o ON o.object_id = r.object_id
	WHERE r.state <> 'available'
	  AND r.state IS DISTINCT FROM o.state
	  AND (
	      EXISTS (SELECT 1 FROM hot_batches h WHERE h.object_id = r.object_id)
	      OR EXISTS (SELECT 1 FROM active_segment_blocks a WHERE a.object_id = r.object_id)
	      OR EXISTS (SELECT 1 FROM generation_blocks g WHERE g.object_id = r.object_id)
	      OR EXISTS (SELECT 1 FROM segment_generations s WHERE s.footer_object_id = r.object_id)
	  )
	LIMIT 1;
	IF FOUND THEN
		RAISE EXCEPTION 'object % is still referenced and cannot transition to state %',
			bad_id, bad_state
			USING ERRCODE = '23503',
			      CONSTRAINT = 'objects_referenced_must_be_available';
	END IF;
	RETURN NULL;
END;
$$`

const objectsReferencedTriggerSQL = `
CREATE TRIGGER objects_forbid_non_available_when_referenced
	AFTER UPDATE ON objects
	REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
	FOR EACH STATEMENT
	EXECUTE FUNCTION objects_forbid_non_available_when_referenced()`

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
			return execBriefStrongLock(ctx, conn, metadataKVAutovacuumSQL)
		},
		ApplyInTx: func(ctx context.Context, tx pgx.Tx) error {
			_, err := tx.Exec(ctx, metadataKVAutovacuumSQL)
			return err
		},
	},
	{
		Name: "0003_segment_generation_integrity",
		ApplyOnline: func(ctx context.Context, conn *pgxpool.Conn) error {
			if err := ensureUniqueConstraintOnline(ctx, conn,
				"segment_generations", "segment_generations_id_seg_key", "segment_generations_id_seg_idx",
				"generation_id, namespace, segment_index", false); err != nil {
				return err
			}
			if err := ensureUniqueConstraintOnline(ctx, conn,
				"segment_generations", "segment_generations_one_per_seg", "segment_generations_seg_idx",
				"namespace, segment_index", true); err != nil {
				return err
			}
			return ensureValidatedConstraint(ctx, conn, "segments", "segments_current_generation_fkey", segmentsCurrentGenFKDef)
		},
		ApplyInTx: func(ctx context.Context, tx pgx.Tx) error {
			for _, q := range []string{
				`ALTER TABLE segment_generations ADD CONSTRAINT segment_generations_id_seg_key UNIQUE (generation_id, namespace, segment_index)`,
				`ALTER TABLE segment_generations ADD CONSTRAINT segment_generations_one_per_seg UNIQUE (namespace, segment_index) DEFERRABLE INITIALLY DEFERRED`,
				`ALTER TABLE segments ADD CONSTRAINT segments_current_generation_fkey ` + segmentsCurrentGenFKDef,
			} {
				if _, err := tx.Exec(ctx, q); err != nil {
					return err
				}
			}
			return nil
		},
	},
	{
		Name: "0004_domain_check_constraints",
		ApplyOnline: func(ctx context.Context, conn *pgxpool.Conn) error {
			for _, c := range domainCheckConstraints {
				if err := ensureValidatedConstraint(ctx, conn, c.table, c.name, c.def); err != nil {
					return err
				}
			}
			return nil
		},
		ApplyInTx: func(ctx context.Context, tx pgx.Tx) error {
			for _, c := range domainCheckConstraints {
				q := fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s %s",
					pgx.Identifier{c.table}.Sanitize(), pgx.Identifier{c.name}.Sanitize(), c.def)
				if _, err := tx.Exec(ctx, q); err != nil {
					return fmt.Errorf("add constraint %s.%s: %w", c.table, c.name, err)
				}
			}
			return nil
		},
	},
	{
		Name: "0005_objects_referenced_state_trigger",
		ApplyOnline: func(ctx context.Context, conn *pgxpool.Conn) error {
			// Replace function and trigger atomically inside one lock-bounded
			// transaction so an interrupted run can never leave a mismatched
			// trigger/function signature.
			return execBriefStrongLock(ctx, conn,
				objectsReferencedTriggerFuncSQL+";\n"+
					`DROP TRIGGER IF EXISTS objects_forbid_non_available_when_referenced ON objects;`+"\n"+
					objectsReferencedTriggerSQL)
		},
		ApplyInTx: func(ctx context.Context, tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, objectsReferencedTriggerFuncSQL); err != nil {
				return fmt.Errorf("create trigger function: %w", err)
			}
			if _, err := tx.Exec(ctx, objectsReferencedTriggerSQL); err != nil {
				return fmt.Errorf("create trigger: %w", err)
			}
			return nil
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

func constraintState(ctx context.Context, conn *pgxpool.Conn, table, name string) (exists, validated bool, err error) {
	err = conn.QueryRow(ctx, `
		SELECT c.convalidated
		FROM pg_constraint c
		JOIN pg_class t ON t.oid = c.conrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = current_schema() AND t.relname = $1 AND c.conname = $2`,
		table, name).Scan(&validated)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("check constraint %s.%s: %w", table, name, err)
	}
	return true, validated, nil
}

// ensureUniqueConstraintOnline builds idxName concurrently and promotes it to a
// UNIQUE constraint (which renames the index to constraintName). Checking the
// constraint first makes retries idempotent after promotion.
func ensureUniqueConstraintOnline(ctx context.Context, conn *pgxpool.Conn, table, constraintName, idxName, cols string, deferrable bool) error {
	exists, _, err := constraintState(ctx, conn, table, constraintName)
	if err != nil || exists {
		return err
	}
	createIdx := fmt.Sprintf("CREATE UNIQUE INDEX CONCURRENTLY %s ON %s (%s)",
		pgx.Identifier{idxName}.Sanitize(), pgx.Identifier{table}.Sanitize(), cols)
	if err := ensureConcurrentIndex(ctx, conn, idxName, createIdx); err != nil {
		return err
	}
	add := fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s UNIQUE USING INDEX %s",
		pgx.Identifier{table}.Sanitize(), pgx.Identifier{constraintName}.Sanitize(), pgx.Identifier{idxName}.Sanitize())
	if deferrable {
		add += " DEFERRABLE INITIALLY DEFERRED"
	}
	if err := execBriefStrongLock(ctx, conn, add); err != nil {
		return fmt.Errorf("add unique constraint %s.%s: %w", table, constraintName, err)
	}
	return nil
}

// ensureValidatedConstraint adds a CHECK or FOREIGN KEY constraint NOT VALID
// (brief metadata lock bounded by lock_timeout) and then validates it with
// SHARE UPDATE EXCLUSIVE.
func ensureValidatedConstraint(ctx context.Context, conn *pgxpool.Conn, table, name, def string) error {
	exists, validated, err := constraintState(ctx, conn, table, name)
	if err != nil {
		return err
	}
	if exists && validated {
		return nil
	}
	tIdent := pgx.Identifier{table}.Sanitize()
	cIdent := pgx.Identifier{name}.Sanitize()
	if !exists {
		if err := execBriefStrongLock(ctx, conn, fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s %s NOT VALID", tIdent, cIdent, def)); err != nil {
			return fmt.Errorf("add constraint %s.%s: %w", table, name, err)
		}
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER TABLE %s VALIDATE CONSTRAINT %s", tIdent, cIdent)); err != nil {
		return fmt.Errorf("validate constraint %s.%s: %w", table, name, err)
	}
	return nil
}

// execBriefStrongLock runs a fast metadata-only DDL statement (ADD CONSTRAINT
// NOT VALID, ADD CONSTRAINT UNIQUE USING INDEX, CREATE TRIGGER, ALTER TABLE
// SET) inside a short transaction with SET LOCAL lock_timeout = '2s' so it
// never queues behind a long-running query and stalls live traffic. On
// lock_timeout (55P03) it backs off briefly and retries a few times.
func execBriefStrongLock(ctx context.Context, conn *pgxpool.Conn, sql string) error {
	const maxAttempts = 5
	for attempt := 1; ; attempt++ {
		err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, sql)
			return err
		})
		if err == nil {
			return nil
		}
		pgErr, isPG := errors.AsType[*pgconn.PgError](err)
		if !isPG || pgErr.Code != "55P03" || attempt == maxAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}
