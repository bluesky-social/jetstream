package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

const txKindReadChanges = "read_changes"

// The ReadChanges statements. Each one that depends on an earlier result
// in catalog.ReadChangesTx computes it as a subquery instead, so all of them
// can go in one pipeline. $1 is the mirror's revision throughout.
const (
	// changedSQL is true when the catalog moved past $1. Guarding every
	// statement with it lets PostgreSQL short-circuit no-op poll ticks via an
	// InitPlan PK lookup on archive without scanning segments_revision or
	// active_segment_blocks_revision.
	changedSQL = `EXISTS (SELECT 1 FROM archive WHERE id = 1 AND catalog_revision > $1)`
	// changedGensSQL is the generations of the sealed segments that changed.
	changedGensSQL = `SELECT current_generation_id FROM segments WHERE ` + changedSQL + ` AND revision > $1 AND state = 'sealed'`
	// changedGenCountSQL counts them, to bound the statements that read
	// them. Overflow there leaves each of them empty.
	changedGenCountSQL = `SELECT count(DISTINCT current_generation_id) FROM segments
	WHERE ` + changedSQL + ` AND revision > $1 AND state = 'sealed'`
	withinLimit = `(` + changedGenCountSQL + `) <= $2`

	changesSegmentsSinceSQL = `SELECT ` + segmentCols + ` FROM segments
	WHERE ` + changedSQL + ` AND revision > $1
	ORDER BY namespace COLLATE "C", segment_index`
	changesGenerationsSQL = `SELECT ` + generationCols + ` FROM segment_generations
	WHERE ` + changedSQL + ` AND ` + withinLimit + ` AND generation_id IN (` + changedGensSQL + `)
	ORDER BY generation_id`
	changesActiveBlocksSinceSQL = `SELECT ` + activeBlockCols + ` FROM active_segment_blocks
	WHERE ` + changedSQL + ` AND revision > $1
	ORDER BY namespace COLLATE "C", segment_index, ordinal`
	changesActiveBlockKeysSQL = `SELECT namespace, segment_index, ordinal FROM active_segment_blocks
	WHERE ` + changedSQL + `
	ORDER BY namespace COLLATE "C", segment_index, ordinal`
	// $1 and $2 are hotBatchArgs; $3 is the mirror's revision.
	changesHotBatchesSQL = `SELECT ` + hotBatchCols + ` FROM hot_batches
	WHERE EXISTS (SELECT 1 FROM archive WHERE id = 1 AND catalog_revision > $3)
	ORDER BY first_seq`
	// Materializing the distinct wanted IDs avoids PostgreSQL's hardcoded
	// rows=200 HashAggregate misestimate for `IN (UNION ALL ...)`, and sealed
	// generation_blocks stay lazy on demand via genBlockCache.
	changesObjectsSQL = `WITH wanted AS MATERIALIZED (
		SELECT DISTINCT object_id FROM (
			SELECT footer_object_id AS object_id FROM segment_generations
			WHERE ` + changedSQL + ` AND ` + withinLimit + ` AND generation_id IN (` + changedGensSQL + `)
			UNION ALL
			SELECT object_id FROM active_segment_blocks
			WHERE ` + changedSQL + ` AND ` + withinLimit + ` AND revision > $1
			UNION ALL
			SELECT object_id FROM hot_batches
			WHERE ` + changedSQL + ` AND ` + withinLimit + ` AND object_id IS NOT NULL
		) u
	)
	SELECT o.object_id, o.key, o.sha256, o.byte_length, o.state, o.created_at, o.unreferenced_at
	FROM wanted w
	JOIN objects o ON o.object_id = w.object_id
	ORDER BY o.object_id`
)

// ReadChanges implements catalog.DB. BEGIN, every statement, and COMMIT go
// in one pipeline: PostgreSQL runs them in order on one connection, so they
// share the snapshot BEGIN takes, and the tick pays one round trip where
// the ReadTx methods pay one per statement plus BEGIN and the rollback.
// Over the WAN link to the catalog that is the difference between about 20
// and 150 milliseconds, and every live event's visibility waits on it.
func (s *Store) ReadChanges(ctx context.Context, q catalog.ChangesQuery) (c catalog.Changes, err error) {
	start := time.Now()
	_, span := tracer.Start(ctx, "pg.read_changes")
	span.SetAttributes(attribute.Int64("since", clampSeq(q.Since)))
	defer func() {
		s.metrics.observe(txKindReadChanges, start, err != nil)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, "read_changes")
		}
		span.End()
	}()

	since, limit := clampSeq(q.Since), catalog.MaxChangedGenerations
	hasReadTimeout := s.readTimeout > 0
	b := &pgx.Batch{}
	b.Queue(`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`)
	if hasReadTimeout {
		b.Queue(`SELECT set_config('statement_timeout', $1, true)`, durationParam(s.readTimeout))
	}
	b.Queue(archiveSQL)
	b.Queue(metaGetSQL, metaKeys(q.MetaKeys))
	b.Queue(changedGenCountSQL, since)
	b.Queue(changesSegmentsSinceSQL, since)
	b.Queue(changesGenerationsSQL, since, limit)
	b.Queue(changesActiveBlocksSinceSQL, since)
	b.Queue(changesActiveBlockKeysSQL, since)
	b.Queue(changesHotBatchesSQL, append(hotBatchArgs(q.FramesFrom), since)...)
	b.Queue(changesObjectsSQL, since, limit)
	b.Queue(`COMMIT`)

	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return catalog.Changes{}, fmt.Errorf("pgstore: read changes: %w", err)
	}
	defer conn.Release()
	br := conn.SendBatch(ctx, b)
	c, err = scanChanges(br, q, hasReadTimeout)
	if cerr := br.Close(); err == nil && cerr != nil {
		err = cerr
	}
	if err != nil {
		// A failure skips the rest of the pipeline, COMMIT included, and
		// leaves the transaction open. Ending it keeps the connection: the
		// pool would destroy one still inside a transaction.
		if !conn.Conn().IsClosed() && conn.Conn().PgConn().TxStatus() != 'I' {
			_, _ = conn.Exec(context.WithoutCancel(ctx), `ROLLBACK`)
		}
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "57014" {
			return catalog.Changes{}, fmt.Errorf("pgstore: read changes: %w: %w", catalog.ErrQueryTimeout, err)
		}
		return catalog.Changes{}, fmt.Errorf("pgstore: read changes: %w", err)
	}
	span.SetAttributes(attribute.Int64("revision", int64(c.Archive.CatalogRevision)),
		attribute.Bool("overflow", c.Overflow))
	return c, nil
}

// scanChanges reads ReadChanges' results in queue order.
func scanChanges(br pgx.BatchResults, q catalog.ChangesQuery, hasReadTimeout bool) (catalog.Changes, error) {
	var c catalog.Changes
	step := func(name string, err error) error {
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		return nil
	}
	if _, err := br.Exec(); err != nil {
		return c, step("begin", err)
	}
	if hasReadTimeout {
		var ignored string
		if err := br.QueryRow().Scan(&ignored); err != nil {
			return c, step("read_timeout", err)
		}
	}
	var err error
	if c.Archive, err = scanArchive(br.QueryRow()); err != nil {
		return c, step("archive", err)
	}
	if c.Meta, err = queryRows(br, collectMeta); err != nil {
		return c, step("meta_get", err)
	}
	var changedGens int64
	if err := br.QueryRow().Scan(&changedGens); err != nil {
		return c, step("changed_generations", err)
	}
	c.Overflow = c.Archive.CatalogRevision > q.Since && changedGens > catalog.MaxChangedGenerations
	if c.Segments, err = queryRows(br, collectSegments); err != nil {
		return c, step("segments", err)
	}
	if c.Generations, err = queryRows(br, collectGenerations); err != nil {
		return c, step("generations", err)
	}
	if c.ActiveBlocks, err = queryRows(br, collectActiveBlocks); err != nil {
		return c, step("active_blocks", err)
	}
	if c.ActiveBlockKeys, err = queryRows(br, collectActiveBlockKeys); err != nil {
		return c, step("active_block_keys", err)
	}
	if c.HotBatches, err = queryRows(br, func(rows pgx.Rows) ([]catalog.HotBatchRow, error) {
		return collectHotBatches(rows, q.FramesFrom)
	}); err != nil {
		return c, step("hot_batches", err)
	}
	if c.Objects, err = queryRows(br, collectObjects); err != nil {
		return c, step("objects", err)
	}
	if _, err := br.Exec(); err != nil {
		return c, step("commit", err)
	}
	switch {
	case c.Archive.CatalogRevision <= q.Since:
		return catalog.Changes{Archive: c.Archive, Meta: c.Meta}, nil
	case c.Overflow:
		return catalog.Changes{Archive: c.Archive, Meta: c.Meta, Overflow: true}, nil
	}
	return c, nil
}

func queryRows[T any](br pgx.BatchResults, collect func(pgx.Rows) (T, error)) (T, error) {
	rows, err := br.Query()
	if err != nil {
		var zero T
		return zero, err
	}
	return collect(rows)
}
