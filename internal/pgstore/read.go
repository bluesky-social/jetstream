package pgstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const txKindRead = "read"

// readTx is a REPEATABLE READ READ ONLY transaction (design §9.1): every
// statement sees the snapshot taken by the first.
type readTx struct {
	tx      pgx.Tx
	metrics *Metrics
	limits  readLimits
	span    trace.Span
	start   time.Time
	failed  bool
	closed  bool
}

var _ catalog.ReadTx = (*readTx)(nil)

// BeginRead implements catalog.DB.
func (s *Store) BeginRead(ctx context.Context) (catalog.ReadTx, error) {
	start := time.Now()
	_, span := tracer.Start(ctx, "pg.read")
	ptx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		s.metrics.observe(txKindRead, start, true)
		span.RecordError(err)
		span.SetStatus(codes.Error, "begin")
		span.End()
		return nil, fmt.Errorf("pgstore: begin read: %w", err)
	}
	if s.readTimeout > 0 {
		var ignored string
		if err := ptx.QueryRow(ctx, `SELECT set_config('statement_timeout', $1, true)`, durationParam(s.readTimeout)).Scan(&ignored); err != nil {
			_ = ptx.Rollback(context.WithoutCancel(ctx))
			s.metrics.observe(txKindRead, start, true)
			span.RecordError(err)
			span.SetStatus(codes.Error, "read_timeout")
			span.End()
			return nil, fmt.Errorf("pgstore: set read statement_timeout: %w", err)
		}
	}
	return &readTx{tx: ptx, metrics: s.metrics, limits: s.readLimits, span: span, start: start}, nil
}

func (r *readTx) fail(stmt string, err error) error {
	r.failed = true
	r.span.RecordError(err)
	return fmt.Errorf("pgstore: read %s: %w", stmt, err)
}

const archiveSQL = `SELECT archive_id, format_version, schema_version, writer_epoch, holder_id,
	lease_expires_at, catalog_revision, created_at FROM archive WHERE id = 1`

func scanArchive(row pgx.Row) (catalog.ArchiveRow, error) {
	var (
		a       catalog.ArchiveRow
		holder  pgtype.UUID
		expires pgtype.Timestamptz
	)
	err := row.Scan(&a.ArchiveID, &a.FormatVersion, &a.SchemaVersion, &a.WriterEpoch, &holder,
		&expires, &a.CatalogRevision, &a.CreatedAt)
	if err != nil {
		return a, err
	}
	if holder.Valid {
		a.HolderID = holder.Bytes
	}
	if expires.Valid {
		a.LeaseExpiresAt = expires.Time
	}
	return a, nil
}

func (r *readTx) Archive(ctx context.Context) (catalog.ArchiveRow, error) {
	a, err := scanArchive(r.tx.QueryRow(ctx, archiveSQL))
	if err != nil {
		return a, r.fail("archive", err)
	}
	r.span.SetAttributes(attribute.Int64("revision", int64(a.CatalogRevision)))
	return a, nil
}

// Namespaces compare with COLLATE "C" so the order is bytewise, as
// storagefake's, whatever the database's collation.

const segmentsSinceSQL = `SELECT ` + segmentCols + ` FROM segments WHERE revision > $1
	ORDER BY namespace COLLATE "C", segment_index`

func collectSegments(rows pgx.Rows) ([]catalog.SegmentRow, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (catalog.SegmentRow, error) {
		return scanSegment(row)
	})
}

func (r *readTx) SegmentsSince(ctx context.Context, rev uint64) ([]catalog.SegmentRow, error) {
	rows, err := r.tx.Query(ctx, segmentsSinceSQL, clampSeq(rev))
	if err != nil {
		return nil, r.fail("segments", err)
	}
	out, err := collectSegments(rows)
	if err != nil {
		return nil, r.fail("segments", err)
	}
	return out, nil
}

func (r *readTx) Generations(ctx context.Context, ids []uint64) ([]catalog.GenerationRow, error) {
	var out []catalog.GenerationRow
	for _, chunk := range readChunks(ids, r.limits.generations) {
		rows, err := r.tx.Query(ctx,
			`SELECT `+generationCols+`
			 FROM segment_generations WHERE generation_id = ANY($1::bigint[]) ORDER BY generation_id`, chunk)
		if err != nil {
			return nil, r.fail("generations", err)
		}
		got, err := pgx.AppendRows(out, rows, func(row pgx.CollectableRow) (catalog.GenerationRow, error) {
			return scanGeneration(row)
		})
		if err != nil {
			return nil, r.fail("generations", err)
		}
		out = got
	}
	return out, nil
}

func collectGenerations(rows pgx.Rows) ([]catalog.GenerationRow, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (catalog.GenerationRow, error) {
		return scanGeneration(row)
	})
}

// readStatementObjects and readStatementGenerations cap the IDs one read
// statement looks up. A follower's first load reads every generation,
// generation_blocks, and object row the catalog references, about 5.7M+
// objects in production, and one statement that size outlasts
// statement_timeout, so no pod could start. Split, the statements still share
// the transaction's snapshot. A generation is about a thousand blocks, so
// readStatementGenerations bounds both Generations and GenerationBlocks.
const (
	readStatementObjects     = 100_000
	readStatementGenerations = 128
)

// readLimits is the per-statement ID caps a read transaction uses; tests
// shrink them to cover the split.
type readLimits struct {
	objects, generations int
}

var defaultReadLimits = readLimits{objects: readStatementObjects, generations: readStatementGenerations}

// readChunks returns ids sorted and deduplicated, in runs of at most n, so
// statements that each order their rows by ID return them in order overall.
func readChunks(ids []uint64, n int) [][]int64 {
	sorted := slices.Compact(slices.Sorted(slices.Values(ids)))
	all := int64s(sorted)
	var out [][]int64
	for len(all) > 0 {
		k := min(n, len(all))
		out = append(out, all[:k])
		all = all[k:]
	}
	return out
}

func (r *readTx) GenerationBlocks(ctx context.Context, ids []uint64) ([]catalog.GenerationBlockRow, error) {
	var out []catalog.GenerationBlockRow
	for _, chunk := range readChunks(ids, r.limits.generations) {
		rows, err := r.tx.Query(ctx,
			`SELECT generation_id, ordinal, object_id, compressed_length FROM generation_blocks
			 WHERE generation_id = ANY($1::bigint[]) ORDER BY generation_id, ordinal`, chunk)
		if err != nil {
			return nil, r.fail("generation_blocks", err)
		}
		got, err := pgx.AppendRows(out, rows, scanGenerationBlock)
		if err != nil {
			return nil, r.fail("generation_blocks", err)
		}
		out = got
	}
	return out, nil
}

const activeBlocksSinceSQL = `SELECT ` + activeBlockCols + ` FROM active_segment_blocks WHERE revision > $1
	ORDER BY namespace COLLATE "C", segment_index, ordinal`

func (r *readTx) ActiveBlocksSince(ctx context.Context, rev uint64) ([]catalog.ActiveBlockRow, error) {
	rows, err := r.tx.Query(ctx, activeBlocksSinceSQL, clampSeq(rev))
	if err != nil {
		return nil, r.fail("active_blocks", err)
	}
	out, err := collectActiveBlocks(rows)
	if err != nil {
		return nil, r.fail("active_blocks", err)
	}
	return out, nil
}

const activeBlockKeysSQL = `SELECT namespace, segment_index, ordinal FROM active_segment_blocks
	ORDER BY namespace COLLATE "C", segment_index, ordinal`

func collectActiveBlockKeys(rows pgx.Rows) ([]catalog.ActiveBlockKey, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (catalog.ActiveBlockKey, error) {
		var (
			k  catalog.ActiveBlockKey
			ns string
		)
		err := row.Scan(&ns, &k.Segment, &k.Ordinal)
		k.Namespace = catalog.Namespace(ns)
		return k, err
	})
}

func (r *readTx) ActiveBlockKeys(ctx context.Context) ([]catalog.ActiveBlockKey, error) {
	rows, err := r.tx.Query(ctx, activeBlockKeysSQL)
	if err != nil {
		return nil, r.fail("active_block_keys", err)
	}
	out, err := collectActiveBlockKeys(rows)
	if err != nil {
		return nil, r.fail("active_block_keys", err)
	}
	return out, nil
}

// hotBatchCols are a hot_batches read's columns. $1 and $2 are framesFrom,
// clamped, and whether it fits a bigint, as hotBatchArgs gives them: a frame
// loads only at or above framesFrom.
const hotBatchCols = `first_seq, last_seq, event_count, min_witnessed_us, max_witnessed_us, epoch, revision,
	committed_at, CASE WHEN $2 AND first_seq >= $1 THEN frame END, object_id, frame IS NOT NULL`

func hotBatchArgs(framesFrom uint64) []any {
	return []any{clampSeq(framesFrom), framesFrom <= math.MaxInt64}
}

func (r *readTx) HotBatches(ctx context.Context, framesFrom uint64) ([]catalog.HotBatchRow, error) {
	rows, err := r.tx.Query(ctx, `SELECT `+hotBatchCols+` FROM hot_batches ORDER BY first_seq`, hotBatchArgs(framesFrom)...)
	if err != nil {
		return nil, r.fail("hot_batches", err)
	}
	out, err := collectHotBatches(rows, framesFrom)
	if err != nil {
		return nil, r.fail("hot_batches", err)
	}
	return out, nil
}

func collectHotBatches(rows pgx.Rows, framesFrom uint64) ([]catalog.HotBatchRow, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (catalog.HotBatchRow, error) {
		var (
			h   catalog.HotBatchRow
			obj pgtype.Int8
		)
		err := row.Scan(&h.FirstSeq, &h.LastSeq, &h.EventCount, &h.MinWitnessedUS, &h.MaxWitnessedUS,
			&h.Epoch, &h.Revision, &h.CommittedAt, &h.Frame, &obj, &h.Inline)
		h.ObjectID = uint64(obj.Int64)
		if h.Inline && h.Frame == nil && framesFrom <= math.MaxInt64 && h.FirstSeq >= framesFrom {
			h.Frame = []byte{} // a loaded empty frame is still a frame
		}
		return h, err
	})
}

func (r *readTx) Objects(ctx context.Context, ids []uint64) ([]catalog.ObjectRow, error) {
	var out []catalog.ObjectRow
	for _, chunk := range readChunks(ids, r.limits.objects) {
		rows, err := r.tx.Query(ctx,
			`SELECT `+objectCols+` FROM objects WHERE object_id = ANY($1::bigint[]) ORDER BY object_id`, chunk)
		if err != nil {
			return nil, r.fail("objects", err)
		}
		got, err := pgx.AppendRows(out, rows, func(row pgx.CollectableRow) (catalog.ObjectRow, error) {
			return scanObject(row)
		})
		if err != nil {
			return nil, r.fail("objects", err)
		}
		out = got
	}
	return out, nil
}

const metaGetSQL = `SELECT key, value FROM metadata_kv WHERE key = ANY($1::bytea[])`

func metaKeys(keys [][]byte) [][]byte {
	ks := make([][]byte, len(keys))
	for i, k := range keys {
		ks[i] = nonNil(k)
	}
	return ks
}

func collectMeta(rows pgx.Rows) (map[string][]byte, error) {
	out := map[string][]byte{}
	var k, v []byte
	_, err := pgx.ForEachRow(rows, []any{&k, &v}, func() error {
		out[string(k)] = nonNil(v)
		return nil
	})
	return out, err
}

func (r *readTx) MetaGet(ctx context.Context, keys [][]byte) (map[string][]byte, error) {
	ks := metaKeys(keys)
	rows, err := r.tx.Query(ctx, metaGetSQL, ks)
	if err != nil {
		return nil, r.fail("meta_get", err)
	}
	out, err := collectMeta(rows)
	if err != nil {
		return nil, r.fail("meta_get", err)
	}
	return out, nil
}

func (r *readTx) ObjectStates(ctx context.Context) (map[catalog.ObjectState]int64, error) {
	// Inside this REPEATABLE READ snapshot, total minus uploading minus
	// deleting equals available (objects.state CHECK permits only those three).
	// Counting via objects_pkey plus the small uploading/deleting partial
	// indexes avoids depending on objects_gc and prevents Seq Scans if
	// objects_gc is dropped after rollover.
	var total, uploading, deleting int64
	err := r.tx.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM objects),
		(SELECT count(*) FROM objects WHERE state = 'uploading'),
		(SELECT count(*) FROM objects WHERE state = 'deleting')`).Scan(&total, &uploading, &deleting)
	if err != nil {
		return nil, r.fail("object_states", err)
	}
	out := map[catalog.ObjectState]int64{}
	if available := total - uploading - deleting; available > 0 {
		out[catalog.ObjectAvailable] = available
	}
	if uploading > 0 {
		out[catalog.ObjectUploading] = uploading
	}
	if deleting > 0 {
		out[catalog.ObjectDeleting] = deleting
	}
	return out, nil
}

func (r *readTx) Close(ctx context.Context) error {
	if r.closed {
		return nil
	}
	r.closed = true
	err := r.tx.Rollback(ctx)
	r.metrics.observe(txKindRead, r.start, r.failed)
	if r.failed {
		r.span.SetStatus(codes.Error, "failed")
	}
	r.span.End()
	if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		return fmt.Errorf("pgstore: close read: %w", err)
	}
	return nil
}
