package pgstore_test

import (
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgtest"
	"github.com/bluesky-social/jetstream/internal/storagefake"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

// TestIntegrity_SegmentGenerationConstraintsAndStoragefakeParity verifies all
// four C1 consistency probes plus the legitimate deferred PublishGeneration
// swap pattern across both PostgreSQL and storagefake.
func TestIntegrity_SegmentGenerationConstraintsAndStoragefakeParity(t *testing.T) {
	t.Parallel()
	type backend struct {
		name string
		open func(t *testing.T) (catalog.DB, uint64)
	}
	backends := []backend{
		{
			name: "storagefake",
			open: func(t *testing.T) (catalog.DB, uint64) {
				db := storagefake.New(storagefake.Config{})
				l := db.NewLease()
				require.NoError(t, l.Acquire(t.Context(), time.Hour))
				return db, l.Epoch()
			},
		},
		{
			name: "pg",
			open: func(t *testing.T) (catalog.DB, uint64) {
				s, _ := pgtest.Open(t, nil)
				l := s.NewLease()
				require.NoError(t, l.Acquire(t.Context(), time.Hour))
				return s, l.Epoch()
			},
		},
	}

	hdr := make([]byte, segment.ReservedHeaderBytes)
	newAvailObj := func(t *testing.T, db catalog.DB, epoch uint64, tag string) uint64 {
		t.Helper()
		ctx := t.Context()
		tx, err := db.Begin(ctx, catalog.TxObjects)
		require.NoError(t, err)
		ok, err := tx.Fence(ctx, epoch)
		require.NoError(t, err)
		require.True(t, ok)
		ids := make([]uint64, 1)
		data := []byte(tag)
		require.NoError(t, tx.InsertObjects(ctx, []catalog.NewObject{{
			Key: objstore.NewUUID(), SHA256: sha256.Sum256(data), Length: int64(len(data)),
		}}, ids))
		require.NoError(t, tx.Commit(ctx))
		tx, err = db.Begin(ctx, catalog.TxObjects)
		require.NoError(t, err)
		ok, err = tx.Fence(ctx, epoch)
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, tx.SetObjectsAvailable(ctx, ids))
		require.NoError(t, tx.Commit(ctx))
		return ids[0]
	}

	for _, be := range backends {
		t.Run(be.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db, epoch := be.open(t)
			f0 := newAvailObj(t, db, epoch, "f0")
			f1 := newAvailObj(t, db, epoch, "f1")
			f2 := newAvailObj(t, db, epoch, "f2")

			// Seed active segment 0.
			tx, err := db.Begin(ctx, catalog.TxNamespace)
			require.NoError(t, err)
			rev, ok, err := tx.FenceBump(ctx, epoch)
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, tx.InsertSegment(ctx, catalog.SegmentRow{Namespace: catalog.Main, Index: 0, State: catalog.Active, Revision: rev}))
			require.NoError(t, tx.Commit(ctx))

			// Probe 1: sealing with non-existent current_generation_id fails at COMMIT.
			tx, err = db.Begin(ctx, catalog.TxSeal)
			require.NoError(t, err)
			rev, ok, err = tx.FenceBump(ctx, epoch)
			require.NoError(t, err)
			require.True(t, ok)
			sealed, err := tx.SealSegment(ctx, catalog.Main, 0, 999999999, rev)
			require.NoError(t, err)
			require.True(t, sealed)
			require.Error(t, tx.Commit(ctx), "probe 1: ghost generation_id must be rejected")
			require.NoError(t, tx.Rollback(ctx))

			// Properly seal segment 0 with gen0 and create active segment 1.
			var gen0 uint64
			tx, err = db.Begin(ctx, catalog.TxSeal)
			require.NoError(t, err)
			rev, ok, err = tx.FenceBump(ctx, epoch)
			require.NoError(t, err)
			require.True(t, ok)
			gen0, err = tx.InsertGeneration(ctx, catalog.GenerationRow{
				Namespace: catalog.Main, Segment: 0, Header: hdr, FooterObjectID: f0, Revision: rev,
			})
			require.NoError(t, err)
			sealed, err = tx.SealSegment(ctx, catalog.Main, 0, gen0, rev)
			require.NoError(t, err)
			require.True(t, sealed)
			require.NoError(t, tx.InsertSegment(ctx, catalog.SegmentRow{Namespace: catalog.Main, Index: 1, State: catalog.Active, Revision: rev}))
			require.NoError(t, tx.Commit(ctx))

			// Probe 2: sealing segment 1 with segment 0's generation fails at COMMIT.
			tx, err = db.Begin(ctx, catalog.TxSeal)
			require.NoError(t, err)
			rev, ok, err = tx.FenceBump(ctx, epoch)
			require.NoError(t, err)
			require.True(t, ok)
			sealed, err = tx.SealSegment(ctx, catalog.Main, 1, gen0, rev)
			require.NoError(t, err)
			require.True(t, sealed)
			require.Error(t, tx.Commit(ctx), "probe 2: cross-segment generation_id must be rejected")
			require.NoError(t, tx.Rollback(ctx))

			// Probe 3: deleting a live referenced generation fails at COMMIT.
			tx, err = db.Begin(ctx, catalog.TxCompaction)
			require.NoError(t, err)
			_, ok, err = tx.FenceBump(ctx, epoch)
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, tx.DeleteGeneration(ctx, gen0))
			require.Error(t, tx.Commit(ctx), "probe 3: deleting live referenced generation must be rejected")
			require.NoError(t, tx.Rollback(ctx))

			// Probe 4: inserting a duplicate/orphan generation for (main, 0) without
			// deleting gen0 fails at COMMIT.
			tx, err = db.Begin(ctx, catalog.TxCompaction)
			require.NoError(t, err)
			rev, ok, err = tx.FenceBump(ctx, epoch)
			require.NoError(t, err)
			require.True(t, ok)
			_, err = tx.InsertGeneration(ctx, catalog.GenerationRow{
				Namespace: catalog.Main, Segment: 0, Header: hdr, FooterObjectID: f1, Revision: rev,
			})
			require.NoError(t, err)
			require.Error(t, tx.Commit(ctx), "probe 4: duplicate generation per segment must be rejected")
			require.NoError(t, tx.Rollback(ctx))

			// Legitimate deferred swap (PublishGeneration pattern): insert new gen,
			// point segment at it, delete old gen — succeeds at COMMIT.
			tx, err = db.Begin(ctx, catalog.TxCompaction)
			require.NoError(t, err)
			rev, ok, err = tx.FenceBump(ctx, epoch)
			require.NoError(t, err)
			require.True(t, ok)
			genNew, err := tx.InsertGeneration(ctx, catalog.GenerationRow{
				Namespace: catalog.Main, Segment: 0, Header: hdr, FooterObjectID: f2, Revision: rev,
			})
			require.NoError(t, err)
			require.NoError(t, tx.SetSegmentGeneration(ctx, catalog.Main, 0, genNew, rev))
			require.NoError(t, tx.DeleteGeneration(ctx, gen0))
			require.NoError(t, tx.Commit(ctx), "deferred PublishGeneration swap must commit cleanly")
		})
	}
}

// TestIntegrity_DomainCheckConstraintsProperty tests every C5 domain CHECK
// constraint in PostgreSQL (rejecting invalid rows and accepting boundary-valid
// rows, including uncompressed_length = 0).
func TestIntegrity_DomainCheckConstraintsProperty(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := pgtest.Open(t, nil)

	// Seed one valid object, segment, and generation for FK parents.
	var objID uint64
	sha := sha256.Sum256([]byte("c5-obj"))
	require.NoError(t, s.Pool().QueryRow(ctx,
		`INSERT INTO objects (key, sha256, byte_length, state) VALUES ($1, $2, 10, 'available') RETURNING object_id`,
		objstore.NewUUID(), sha[:]).Scan(&objID))
	_, err := s.Pool().Exec(ctx,
		`INSERT INTO segments (namespace, segment_index, state, revision) VALUES ('main', 0, 'active', 0)`)
	require.NoError(t, err)
	var genID uint64
	require.NoError(t, s.Pool().QueryRow(ctx,
		`INSERT INTO segment_generations (namespace, segment_index, header, footer_object_id, revision)
		 VALUES ('main', 0, $1, $2, 0) RETURNING generation_id`,
		make([]byte, segment.ReservedHeaderBytes), objID).Scan(&genID))

	// Each invalid probe must fail with SQLSTATE 23514 (check_violation).
	invalidCases := []struct {
		name string
		sql  string
		args []any
	}{
		{"hot_batches_first_seq_check",
			`INSERT INTO hot_batches (first_seq, last_seq, event_count, min_witnessed_us, max_witnessed_us, epoch, revision, frame) VALUES (0, 0, 1, 10, 10, 1, 1, '\x01')`, nil},
		{"hot_batches_witnessed_check",
			`INSERT INTO hot_batches (first_seq, last_seq, event_count, min_witnessed_us, max_witnessed_us, epoch, revision, frame) VALUES (1, 1, 1, 20, 10, 1, 1, '\x01')`, nil},
		{"active_segment_blocks_ordinal_check",
			`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
			 VALUES ('main', 0, -1, $1, 1, 1, 1, 0, 0, 10, 0, 1)`, []any{objID}},
		{"active_segment_blocks_min_seq_check",
			`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
			 VALUES ('main', 0, 0, $1, 1, 0, 0, 0, 0, 10, 0, 1)`, []any{objID}},
		{"active_segment_blocks_seq_range_check",
			`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
			 VALUES ('main', 0, 0, $1, 1, 5, 4, 0, 0, 10, 0, 1)`, []any{objID}},
		{"active_segment_blocks_event_count_seq_check",
			`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
			 VALUES ('main', 0, 0, $1, 5, 1, 2, 0, 0, 10, 0, 1)`, []any{objID}},
		{"active_segment_blocks_witnessed_check",
			`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
			 VALUES ('main', 0, 0, $1, 1, 1, 1, 50, 10, 10, 0, 1)`, []any{objID}},
		{"active_segment_blocks_compressed_length_check",
			`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
			 VALUES ('main', 0, 0, $1, 1, 1, 1, 0, 0, 0, 0, 1)`, []any{objID}},
		{"active_segment_blocks_uncompressed_length_check",
			`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
			 VALUES ('main', 0, 0, $1, 1, 1, 1, 0, 0, 10, -1, 1)`, []any{objID}},
		{"generation_blocks_ordinal_check",
			`INSERT INTO generation_blocks (generation_id, ordinal, object_id, compressed_length) VALUES ($1, -1, $2, 10)`, []any{genID, objID}},
		{"generation_blocks_compressed_length_check",
			`INSERT INTO generation_blocks (generation_id, ordinal, object_id, compressed_length) VALUES ($1, 0, $2, 0)`, []any{genID, objID}},
		{"segments_segment_index_check",
			`INSERT INTO segments (namespace, segment_index, state, revision) VALUES ('bootstrap_live', -1, 'active', 0)`, nil},
		{"segments_revision_check",
			`INSERT INTO segments (namespace, segment_index, state, revision) VALUES ('bootstrap_live', 0, 'active', -1)`, nil},
		{"objects_uploading_unreferenced_check",
			`INSERT INTO objects (key, sha256, byte_length, state, unreferenced_at) VALUES ($1, $2, 10, 'uploading', now())`,
			[]any{objstore.NewUUID(), sha[:]}},
	}

	for _, tc := range invalidCases {
		_, err := s.Pool().Exec(ctx, tc.sql, tc.args...)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr, "case %s must fail", tc.name)
		require.Equal(t, "23514", pgErr.Code, "case %s must raise check_violation", tc.name)
	}

	// Valid boundary rows (including uncompressed_length = 0) must succeed.
	_, err = s.Pool().Exec(ctx,
		`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
		 VALUES ('main', 0, 0, $1, 1, 1, 1, 0, 0, 1, 0, 0)`, objID)
	require.NoError(t, err)
	_, err = s.Pool().Exec(ctx,
		`INSERT INTO generation_blocks (generation_id, ordinal, object_id, compressed_length) VALUES ($1, 0, $2, 1)`, genID, objID)
	require.NoError(t, err)
}

// TestIntegrity_ObjectsReferencedTriggerProperty verifies C2's DB trigger
// across all 4 child reference tables: referenced objects cannot transition to
// 'deleting' or 'uploading', non-state updates remain allowed, and transitions
// succeed once references are removed.
func TestIntegrity_ObjectsReferencedTriggerProperty(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := pgtest.Open(t, nil)

	_, err := s.Pool().Exec(ctx, `INSERT INTO segments (namespace, segment_index, state, revision) VALUES ('main', 0, 'active', 0)`)
	require.NoError(t, err)

	mkObj := func(tag string) uint64 {
		var id uint64
		sha := sha256.Sum256([]byte(tag))
		require.NoError(t, s.Pool().QueryRow(ctx,
			`INSERT INTO objects (key, sha256, byte_length, state) VALUES ($1, $2, 10, 'available') RETURNING object_id`,
			objstore.NewUUID(), sha[:]).Scan(&id))
		return id
	}

	rng := rand.New(rand.NewPCG(0xc2db, 0x2026))
	refKinds := []string{"hot_batches", "active_segment_blocks", "generation_blocks", "segment_generations_footer"}
	hdr := make([]byte, segment.ReservedHeaderBytes)

	for i, kind := range refKinds {
		target := mkObj(fmt.Sprintf("trig-%s-%d", kind, i))
		var cleanupSQL string
		var cleanupArgs []any
		switch kind {
		case "hot_batches":
			_, err = s.Pool().Exec(ctx,
				`INSERT INTO hot_batches (first_seq, last_seq, event_count, min_witnessed_us, max_witnessed_us, epoch, revision, object_id)
				 VALUES (1, 1, 1, 0, 0, 1, 1, $1)`, target)
			require.NoError(t, err)
			cleanupSQL, cleanupArgs = `DELETE FROM hot_batches WHERE first_seq = 1`, nil
		case "active_segment_blocks":
			_, err = s.Pool().Exec(ctx,
				`INSERT INTO active_segment_blocks (namespace, segment_index, ordinal, object_id, event_count, min_seq, max_seq, min_witnessed_us, max_witnessed_us, compressed_length, uncompressed_length, revision)
				 VALUES ('main', 0, 0, $1, 1, 1, 1, 0, 0, 10, 10, 1)`, target)
			require.NoError(t, err)
			cleanupSQL, cleanupArgs = `DELETE FROM active_segment_blocks WHERE namespace = 'main' AND segment_index = 0 AND ordinal = 0`, nil
		case "generation_blocks":
			footer := mkObj(fmt.Sprintf("trig-footer-%d", i))
			var genID uint64
			require.NoError(t, s.Pool().QueryRow(ctx,
				`INSERT INTO segment_generations (namespace, segment_index, header, footer_object_id, revision)
				 VALUES ('main', 0, $1, $2, 1) RETURNING generation_id`, hdr, footer).Scan(&genID))
			_, err = s.Pool().Exec(ctx,
				`INSERT INTO generation_blocks (generation_id, ordinal, object_id, compressed_length) VALUES ($1, 0, $2, 10)`, genID, target)
			require.NoError(t, err)
			cleanupSQL, cleanupArgs = `DELETE FROM segment_generations WHERE generation_id = $1`, []any{genID}
		case "segment_generations_footer":
			var genID uint64
			require.NoError(t, s.Pool().QueryRow(ctx,
				`INSERT INTO segment_generations (namespace, segment_index, header, footer_object_id, revision)
				 VALUES ('main', 0, $1, $2, 1) RETURNING generation_id`, hdr, target).Scan(&genID))
			cleanupSQL, cleanupArgs = `DELETE FROM segment_generations WHERE generation_id = $1`, []any{genID}
		}

		// Transitioning a referenced object to 'deleting' or 'uploading' must fail,
		// both individually and as part of a multi-row UPDATE batch.
		unreferenced := mkObj(fmt.Sprintf("trig-unref-%s-%d", kind, i))
		for _, badState := range []string{"deleting", "uploading"} {
			_, err = s.Pool().Exec(ctx, `UPDATE objects SET state = $1 WHERE object_id = $2`, badState, target)
			var pgErr *pgconn.PgError
			require.ErrorAs(t, err, &pgErr, "kind=%s state=%s must be rejected by trigger", kind, badState)
			require.Equal(t, "23503", pgErr.Code)
			require.Equal(t, "objects_referenced_must_be_available", pgErr.ConstraintName)

			_, err = s.Pool().Exec(ctx, `UPDATE objects SET state = $1 WHERE object_id IN ($2, $3)`, badState, unreferenced, target)
			var batchErr *pgconn.PgError
			require.ErrorAs(t, err, &batchErr, "kind=%s batch state=%s must be rejected atomically", kind, badState)
			require.Equal(t, "23503", batchErr.Code)
			require.Equal(t, "objects_referenced_must_be_available", batchErr.ConstraintName)
		}

		// Non-state updates (e.g. unreferenced_at) stay allowed while available.
		_, err = s.Pool().Exec(ctx, `UPDATE objects SET unreferenced_at = now() WHERE object_id = $1`, target)
		require.NoError(t, err)
		_, err = s.Pool().Exec(ctx, `UPDATE objects SET unreferenced_at = NULL WHERE object_id = $1`, target)
		require.NoError(t, err)

		// Remove the reference; transitioning to 'deleting' must now succeed.
		_, err = s.Pool().Exec(ctx, cleanupSQL, cleanupArgs...)
		require.NoError(t, err)
		nextState := "deleting"
		if rng.IntN(2) == 0 {
			nextState = "uploading"
		}
		_, err = s.Pool().Exec(ctx, `UPDATE objects SET state = $1 WHERE object_id = $2`, nextState, target)
		require.NoError(t, err, "kind=%s: unreferenced object must transition to %s", kind, nextState)
	}
}

// TestMigrateOnline_RecoversUnvalidatedConstraints simulates an interrupted
// online migration that left a NOT VALID constraint and an un-promoted unique
// index behind, verifying MigrateOnline finishes and validates both cleanly.
func TestMigrateOnline_RecoversUnvalidatedConstraints(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	v1URL := pgtest.NewDatabase(t)
	s := pgtest.OpenURL(t, v1URL, nil)
	require.NoError(t, pgstore.InitializeBaseV1(ctx, s, objstore.NewUUID()))

	// Leave a pre-existing unpromoted unique index AND an unvalidated CHECK
	// constraint (as if a previous run died mid-migration).
	_, err := s.Pool().Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY segment_generations_id_seg_idx ON segment_generations (generation_id, namespace, segment_index)`)
	require.NoError(t, err)
	_, err = s.Pool().Exec(ctx, `ALTER TABLE hot_batches ADD CONSTRAINT hot_batches_first_seq_check CHECK (first_seq > 0) NOT VALID`)
	require.NoError(t, err)

	applied, err := s.MigrateOnline(ctx)
	require.NoError(t, err)
	require.Equal(t, pgstore.OnlineMigrationNames(), applied)

	// Verify every constraint is validated and every index is valid.
	fresh, _ := pgtest.Open(t, nil)
	require.Equal(t, captureSchemaSnapshot(t, ctx, fresh), captureSchemaSnapshot(t, ctx, s))
}
