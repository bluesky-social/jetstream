package pgstore_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgtest"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

type schemaSnapshot struct {
	indexes     map[string]string
	constraints map[string]string
	triggers    map[string]string
	reloptions  map[string][]string
	migrations  []string
}

func captureSchemaSnapshot(t *testing.T, ctx context.Context, s *pgstore.Store) schemaSnapshot {
	t.Helper()
	snap := schemaSnapshot{
		indexes:     map[string]string{},
		constraints: map[string]string{},
		triggers:    map[string]string{},
		reloptions:  map[string][]string{},
	}

	// All indexes in public schema must be valid.
	rows, err := s.Pool().Query(ctx, `
		SELECT c.relname, pg_get_indexdef(c.oid), i.indisvalid
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema()
		ORDER BY c.relname`)
	require.NoError(t, err)
	for rows.Next() {
		var name, def string
		var valid bool
		require.NoError(t, rows.Scan(&name, &def, &valid))
		require.True(t, valid, "index %s must be valid", name)
		snap.indexes[name] = def
	}
	require.NoError(t, rows.Err())
	rows.Close()

	// All constraints in public schema must be validated.
	rows, err = s.Pool().Query(ctx, `
		SELECT t.relname || '.' || c.conname, pg_get_constraintdef(c.oid), c.convalidated
		FROM pg_constraint c
		JOIN pg_class t ON t.oid = c.conrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = current_schema()
		ORDER BY 1`)
	require.NoError(t, err)
	for rows.Next() {
		var name, def string
		var validated bool
		require.NoError(t, rows.Scan(&name, &def, &validated))
		require.True(t, validated, "constraint %s must be validated", name)
		snap.constraints[name] = def
	}
	require.NoError(t, rows.Err())
	rows.Close()

	// Non-internal triggers in public schema.
	rows, err = s.Pool().Query(ctx, `
		SELECT t.relname || '.' || tg.tgname, pg_get_triggerdef(tg.oid)
		FROM pg_trigger tg
		JOIN pg_class t ON t.oid = tg.tgrelid
		JOIN pg_namespace n ON n.oid = t.relnamespace
		WHERE n.nspname = current_schema() AND NOT tg.tgisinternal
		ORDER BY 1`)
	require.NoError(t, err)
	for rows.Next() {
		var name, def string
		require.NoError(t, rows.Scan(&name, &def))
		snap.triggers[name] = def
	}
	require.NoError(t, rows.Err())
	rows.Close()

	// Table reloptions.
	rows, err = s.Pool().Query(ctx, `
		SELECT c.relname, c.reloptions
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema() AND c.relkind = 'r' AND c.reloptions IS NOT NULL
		ORDER BY c.relname`)
	require.NoError(t, err)
	for rows.Next() {
		var name string
		var opts []string
		require.NoError(t, rows.Scan(&name, &opts))
		slices.Sort(opts)
		snap.reloptions[name] = opts
	}
	require.NoError(t, rows.Err())
	rows.Close()

	migs, err := s.AppliedOnlineMigrations(ctx)
	require.NoError(t, err)
	snap.migrations = migs
	return snap
}

// TestMigrateOnline_FreshVsUpgradedSchemaParity proves that upgrading an
// authentic populated v1 (0001_init.sql-only) database via MigrateOnline
// produces the exact same indexes, constraints, triggers, reloptions, and
// schema_migrations rows as a fresh Store.Initialize, while keeping
// SchemaVersion=1 and preserving jetstream_reader access.
func TestMigrateOnline_FreshVsUpgradedSchemaParity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	// DB A: fresh Initialize (atomic in-tx path).
	freshStore, _ := pgtest.Open(t, nil)

	// DB B: authentic pre-migration v1 schema populated with real data.
	v1URL := pgtest.NewDatabase(t)
	v1Store := pgtest.OpenURL(t, v1URL, nil)
	require.NoError(t, pgstore.InitializeBaseV1(ctx, v1Store, objstore.NewUUID()))

	appliedBefore, err := v1Store.AppliedOnlineMigrations(ctx)
	require.NoError(t, err)
	require.Empty(t, appliedBefore)

	// Seed realistic data across every table before running online migration.
	lease := v1Store.NewLease()
	require.NoError(t, lease.Acquire(ctx, time.Minute))
	sess := catalog.NewSession(catalog.SessionConfig{DB: v1Store, Epoch: lease.Epoch()})
	_, err = sess.InitNamespace(ctx, catalog.Main, []metastore.Op{
		{Kind: metastore.OpSet, Key: []byte("repo/did:plc:1"), Value: []byte("ok")},
	})
	require.NoError(t, err)

	uploadObj := func(tag string, makeAvail bool) catalog.ObjectRef {
		data := []byte(tag)
		req := catalog.UploadRequest{Key: objstore.NewUUID(), SHA256: sha256.Sum256(data), Length: int64(len(data))}
		slots, _, uerr := sess.BeginUploads(ctx, []catalog.UploadRequest{req}, time.Hour)
		require.NoError(t, uerr)
		ref := catalog.ObjectRef{ID: slots[0].ObjectID, SHA256: req.SHA256, Pending: true}
		if makeAvail {
			id, merr := sess.MarkAvailable(ctx, ref)
			require.NoError(t, merr)
			ref.ID, ref.Pending = id, false
		}
		return ref
	}
	blk := uploadObj("blk-1", true)
	footer := uploadObj("footer-1", true)
	_ = uploadObj("orphan-uploading", false)
	_ = uploadObj("loose-available", true)
	_, err = sess.CommitHotBatches(ctx, []catalog.HotBatch{{FirstSeq: 1, LastSeq: 2, Frame: []byte("hot")}})
	require.NoError(t, err)
	_, err = sess.Fold(ctx, catalog.Block{
		Namespace: catalog.Main,
		Info:      segment.BlockInfo{MinSeq: 1, MaxSeq: 2, EventCount: 2, CompressedSize: 10, UncompressedSize: 20},
		Object:    blk,
	})
	require.NoError(t, err)
	hdr := make([]byte, segment.ReservedHeaderBytes)
	tx, err := v1Store.Begin(ctx, catalog.TxSeal)
	require.NoError(t, err)
	rev, ok, err := tx.FenceBump(ctx, lease.Epoch())
	require.NoError(t, err)
	require.True(t, ok)
	genID, err := tx.InsertGeneration(ctx, catalog.GenerationRow{
		Namespace: catalog.Main, Segment: 0, Header: hdr, FooterObjectID: footer.ID, Revision: rev,
	})
	require.NoError(t, err)
	require.NoError(t, tx.InsertGenerationBlocks(ctx, []catalog.GenerationBlockRow{{
		GenerationID: genID, Ordinal: 0, ObjectID: blk.ID, CompressedLength: 10,
	}}))
	_, err = tx.DeleteActiveBlocks(ctx, catalog.Main, 0)
	require.NoError(t, err)
	sealed, err := tx.SealSegment(ctx, catalog.Main, 0, genID, rev)
	require.NoError(t, err)
	require.True(t, sealed)
	require.NoError(t, tx.InsertSegment(ctx, catalog.SegmentRow{
		Namespace: catalog.Main, Index: 1, State: catalog.Active, Revision: rev,
	}))
	require.NoError(t, tx.Commit(ctx))

	// Run online migration on populated v1 DB.
	applied, err := v1Store.MigrateOnline(ctx)
	require.NoError(t, err)
	require.Equal(t, pgstore.OnlineMigrationNames(), applied)

	// Re-running MigrateOnline is an exact no-op.
	again, err := v1Store.MigrateOnline(ctx)
	require.NoError(t, err)
	require.Empty(t, again)

	// Archive stays at SchemaVersion = 1.
	arch, err := v1Store.CheckVersions(ctx)
	require.NoError(t, err)
	require.Equal(t, pgstore.SchemaVersion, arch.SchemaVersion)

	// Schema parity between fresh Initialize and migrated v1 DB.
	freshSnap := captureSchemaSnapshot(t, ctx, freshStore)
	v1Snap := captureSchemaSnapshot(t, ctx, v1Store)
	require.Equal(t, freshSnap, v1Snap, "migrated v1 DB must match fresh Initialize schema identically")
	require.Contains(t, v1Snap.indexes, "objects_gc_available_age")
	require.Contains(t, v1Snap.indexes, "objects_gc_uploading_age")
	require.Contains(t, v1Snap.indexes, "objects_gc_deleting")
	require.Equal(t, []string{
		"autovacuum_analyze_scale_factor=0.01",
		"autovacuum_vacuum_scale_factor=0.01",
		"fillfactor=80",
	}, v1Snap.reloptions["metadata_kv"])

	// Read-only role can inspect schema_migrations and cannot run MigrateOnline.
	reader := pgtest.OpenURL(t, pgtest.ReaderURL(t, v1URL), nil)
	readerMigs, err := reader.AppliedOnlineMigrations(ctx)
	require.NoError(t, err)
	require.Equal(t, pgstore.OnlineMigrationNames(), readerMigs)
	// Running MigrateOnline as reader on a fresh v1 DB without schema_migrations must fail with 42501.
	v1URL2 := pgtest.NewDatabase(t)
	v1Store2 := pgtest.OpenURL(t, v1URL2, nil)
	require.NoError(t, pgstore.InitializeBaseV1(ctx, v1Store2, objstore.NewUUID()))
	reader2 := pgtest.OpenURL(t, pgtest.ReaderURL(t, v1URL2), nil)
	_, err = reader2.MigrateOnline(ctx)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "42501", pgErr.Code)
}

// TestMigrateOnline_ConcurrentAndPartialRecoveryProperty verifies that
// concurrent MigrateOnline runners serialize cleanly under the session advisory
// lock, partial pre-existing DDL converges cleanly, and uninitialized DBs are
// rejected.
func TestMigrateOnline_ConcurrentAndPartialRecoveryProperty(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	// Uninitialized DB returns ErrNotInitialized.
	emptyURL := pgtest.NewDatabase(t)
	emptyStore := pgtest.OpenURL(t, emptyURL, nil)
	_, err := emptyStore.MigrateOnline(ctx)
	require.ErrorIs(t, err, pgstore.ErrNotInitialized)

	// Concurrent migration storm on a v1 DB with one index already built
	// out-of-band (simulating a previously interrupted run).
	v1URL := pgtest.NewDatabase(t)
	seed := pgtest.OpenURL(t, v1URL, nil)
	require.NoError(t, pgstore.InitializeBaseV1(ctx, seed, objstore.NewUUID()))
	_, err = seed.Pool().Exec(ctx, `CREATE INDEX CONCURRENTLY objects_gc_deleting ON objects (object_id) WHERE state = 'deleting'`)
	require.NoError(t, err)

	const workers = 6
	stores := make([]*pgstore.Store, workers)
	for i := range workers {
		stores[i] = pgtest.OpenURL(t, v1URL, nil)
	}
	start := make(chan struct{})
	appliedBy := make([][]string, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			<-start
			appliedBy[i], errs[i] = stores[i].MigrateOnline(ctx)
		})
	}
	close(start)
	wg.Wait()

	var totalApplied []string
	for i := range workers {
		require.NoError(t, errs[i], "worker %d", i)
		totalApplied = append(totalApplied, appliedBy[i]...)
	}
	require.Equal(t, pgstore.OnlineMigrationNames(), totalApplied, "each migration applies exactly once across concurrent runners")
}

// TestGCPartialIndexes_ClaimAndObjectStatesProperty verifies ClaimObjects
// (UNION ALL split) and ObjectStates (total - uploading - deleting) against a
// naive reference model across randomized object populations, both with
// objects_gc present and after dropping legacy objects_gc.
func TestGCPartialIndexes_ClaimAndObjectStatesProperty(t *testing.T) {
	t.Parallel()
	for _, dropLegacy := range []bool{false, true} {
		name := "with_legacy_objects_gc"
		if dropLegacy {
			name = "without_legacy_objects_gc"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			s, _ := pgtest.Open(t, nil)
			if dropLegacy {
				_, err := s.Pool().Exec(ctx, `DROP INDEX CONCURRENTLY objects_gc`)
				require.NoError(t, err)
			}
			lease := s.NewLease()
			require.NoError(t, lease.Acquire(ctx, time.Minute))

			rng := rand.New(rand.NewPCG(0x9c01, 0x2026))
			type objModel struct {
				id       uint64
				state    catalog.ObjectState
				eligible bool
			}
			model := map[uint64]*objModel{}

			// Seed 120 objects across all 5 buckets:
			//   0: available, unreferenced_at IS NULL
			//   1: available, young unreferenced_at (now - 10m)
			//   2: available, old unreferenced_at (now - 12h) -> eligible
			//   3: uploading, young created_at (now - 5m)
			//   4: uploading, old created_at (now - 4h) -> eligible
			//   5: deleting
			for i := range 120 {
				bucket := rng.IntN(6)
				sha := sha256.Sum256(fmt.Appendf(nil, "gc-prop-%d", i))
				var (
					state    catalog.ObjectState
					created  string
					unref    any
					eligible bool
				)
				switch bucket {
				case 0:
					state, created, unref = catalog.ObjectAvailable, "-1 hour", nil
				case 1:
					state, created, unref = catalog.ObjectAvailable, "-1 hour", time.Now().Add(-10*time.Minute)
				case 2:
					state, created, unref, eligible = catalog.ObjectAvailable, "-24 hours", time.Now().Add(-12*time.Hour), true
				case 3:
					state, created, unref = catalog.ObjectUploading, "-5 minutes", nil
				case 4:
					state, created, unref, eligible = catalog.ObjectUploading, "-4 hours", nil, true
				case 5:
					state, created, unref = catalog.ObjectDeleting, "-24 hours", nil
				}
				var id uint64
				err := s.Pool().QueryRow(ctx,
					`INSERT INTO objects (key, sha256, byte_length, state, created_at, unreferenced_at)
					 VALUES ($1, $2, 100, $3, now() + $4::interval, $5)
					 RETURNING object_id`,
					objstore.NewUUID(), sha[:], string(state), created, unref).Scan(&id)
				require.NoError(t, err)
				model[id] = &objModel{id: id, state: state, eligible: eligible}
			}

			checkStates := func(step int) {
				t.Helper()
				want := map[catalog.ObjectState]int64{}
				for _, m := range model {
					want[m.state]++
				}
				rtx, err := s.BeginRead(ctx)
				require.NoError(t, err)
				got, err := rtx.ObjectStates(ctx)
				require.NoError(t, err)
				require.NoError(t, rtx.Close(ctx))
				require.Equal(t, want, got, "step %d: ObjectStates mismatch", step)
			}

			checkStates(0)

			// Drain all eligible claims in randomized small limits and verify
			// exact global object_id ordering, pre-claim state, and DeletingObjects.
			for step := 1; ; step++ {
				limit := 1 + rng.IntN(7)
				wantIDs := []uint64{}
				for _, m := range model {
					if m.eligible {
						wantIDs = append(wantIDs, m.id)
					}
				}
				slices.Sort(wantIDs)
				if len(wantIDs) > limit {
					wantIDs = wantIDs[:limit]
				}

				tx, err := s.Begin(ctx, catalog.TxGC)
				require.NoError(t, err)
				ok, err := tx.Fence(ctx, lease.Epoch())
				require.NoError(t, err)
				require.True(t, ok)
				claimed, err := tx.ClaimObjects(ctx, 6*time.Hour, time.Hour, limit)
				require.NoError(t, err)
				require.NoError(t, tx.Commit(ctx))

				gotIDs := make([]uint64, len(claimed))
				for i, r := range claimed {
					gotIDs[i] = r.ID
					require.Equal(t, model[r.ID].state, r.State, "step %d: pre-claim state mismatch", step)
					model[r.ID].state = catalog.ObjectDeleting
					model[r.ID].eligible = false
				}
				require.Equal(t, wantIDs, gotIDs, "step %d: ClaimObjects IDs/order mismatch", step)
				checkStates(step)
				if len(wantIDs) == 0 {
					break
				}
			}

			// Verify DeletingObjects returns exact deleting IDs in object_id order.
			var wantDel []uint64
			for _, m := range model {
				if m.state == catalog.ObjectDeleting {
					wantDel = append(wantDel, m.id)
				}
			}
			slices.Sort(wantDel)

			tx, err := s.Begin(ctx, catalog.TxGC)
			require.NoError(t, err)
			ok, err := tx.Fence(ctx, lease.Epoch())
			require.NoError(t, err)
			require.True(t, ok)
			delRows, err := tx.DeletingObjects(ctx, len(wantDel)+10)
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
			gotDel := make([]uint64, len(delRows))
			for i, r := range delRows {
				gotDel[i] = r.ID
			}
			require.Equal(t, wantDel, gotDel)
		})
	}
}
