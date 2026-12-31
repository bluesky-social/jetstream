package pgstore_test

import (
	"crypto/sha256"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgtest"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

// TestReadChanges_DifferentialAndNoOpZeroScanProperty verifies against real
// PostgreSQL that:
//  1. pgstore.ReadChanges matches catalog.ReadChangesTx across randomized
//     hot-batch, active-block, seal, and metadata mutations;
//  2. no-op ticks (Since >= catalog_revision) perform zero index scans on
//     segments_revision and active_segment_blocks_revision;
//  3. ReadChanges honors ReadStatementTimeout and wraps PG 57014 as
//     catalog.ErrQueryTimeout.
func TestReadChanges_DifferentialAndNoOpZeroScanProperty(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, u := pgtest.Open(t, nil)
	lease := s.NewLease()
	require.NoError(t, lease.Acquire(ctx, time.Minute))
	sess := catalog.NewSession(catalog.SessionConfig{DB: s, Epoch: lease.Epoch()})
	_, err := sess.InitNamespace(ctx, catalog.Main, nil)
	require.NoError(t, err)

	rng := rand.New(rand.NewPCG(0x2ea0, 0x2026))
	var (
		nextSeq   uint64 = 1
		objSerial int
		revs      = []uint64{0}
		activeSeq []uint64 // start seq of each hot batch for fold boundaries
	)
	newAvailable := func() catalog.ObjectRef {
		objSerial++
		payload := fmt.Appendf(nil, "rc-payload-%d", objSerial)
		req := catalog.UploadRequest{
			Key:    objstore.NewUUID(),
			SHA256: sha256.Sum256(payload),
			Length: int64(len(payload)),
		}
		slots, _, err := sess.BeginUploads(ctx, []catalog.UploadRequest{req}, time.Hour)
		require.NoError(t, err)
		return catalog.ObjectRef{ID: slots[0].ObjectID, SHA256: req.SHA256, Pending: true}
	}

	keys := [][]byte{[]byte("k0"), []byte("k1"), []byte("absent")}

	checkDiff := func(since, framesFrom uint64) {
		t.Helper()
		q := catalog.ChangesQuery{Since: since, FramesFrom: framesFrom, MetaKeys: keys}
		got, err := s.ReadChanges(ctx, q)
		require.NoError(t, err)
		rtx, err := s.BeginRead(ctx)
		require.NoError(t, err)
		want, err := catalog.ReadChangesTx(ctx, rtx, q)
		require.NoError(t, err)
		require.NoError(t, rtx.Close(ctx))

		norm := func(c catalog.Changes) catalog.Changes {
			if len(c.Meta) == 0 {
				c.Meta = nil
			}
			if len(c.Segments) == 0 {
				c.Segments = nil
			}
			if len(c.Generations) == 0 {
				c.Generations = nil
			}
			if len(c.ActiveBlocks) == 0 {
				c.ActiveBlocks = nil
			}
			if len(c.ActiveBlockKeys) == 0 {
				c.ActiveBlockKeys = nil
			}
			if len(c.HotBatches) == 0 {
				c.HotBatches = nil
			}
			if len(c.Objects) == 0 {
				c.Objects = nil
			}
			return c
		}
		require.Equal(t, norm(want), norm(got), "since=%d framesFrom=%d", since, framesFrom)
	}

	for step := range 25 {
		switch rng.IntN(4) {
		case 0: // inline hot batch
			res, err := sess.CommitHotBatches(ctx, []catalog.HotBatch{{
				FirstSeq: nextSeq, LastSeq: nextSeq + 1, Frame: fmt.Appendf(nil, "f-%d", step),
			}})
			require.NoError(t, err)
			activeSeq = append(activeSeq, nextSeq)
			nextSeq += 2
			revs = append(revs, res[0].Revision)
		case 1: // pointer hot batch
			ref := newAvailable()
			res, err := sess.CommitHotBatches(ctx, []catalog.HotBatch{{
				FirstSeq: nextSeq, LastSeq: nextSeq + 1, Object: ref,
			}})
			require.NoError(t, err)
			activeSeq = append(activeSeq, nextSeq)
			nextSeq += 2
			revs = append(revs, res[0].Revision)
		case 2: // fold oldest hot batch into an active block
			if len(activeSeq) == 0 {
				continue
			}
			lo := activeSeq[0]
			activeSeq = activeSeq[1:]
			ref := newAvailable()
			c, err := sess.Fold(ctx, catalog.Block{
				Namespace: catalog.Main,
				Info:      segment.BlockInfo{MinSeq: lo, MaxSeq: lo + 1, EventCount: 2, CompressedSize: 10, UncompressedSize: 20},
				Object:    ref,
			})
			require.NoError(t, err)
			revs = append(revs, c.Revision)
		case 3: // metadata write
			rev, err := sess.CommitMeta(ctx, []metastore.Op{{
				Kind:  metastore.OpSet,
				Key:   fmt.Appendf(nil, "k%d", step%2),
				Value: fmt.Appendf(nil, "v-%d", step),
			}})
			require.NoError(t, err)
			revs = append(revs, rev)
		}

		// Differential check at random historical, current, and future Since.
		since := revs[rng.IntN(len(revs))]
		framesFrom := []uint64{0, 1, nextSeq / 2, nextSeq, math.MaxUint64}[rng.IntN(5)]
		checkDiff(since, framesFrom)
		checkDiff(revs[len(revs)-1], framesFrom)
		checkDiff(revs[len(revs)-1]+10, framesFrom)
	}

	// No-op scan property: 20 no-op ticks at current revision must cause 0
	// scans on segments_revision and active_segment_blocks_revision.
	curRev := revs[len(revs)-1]
	// Warm prepared plans on a single-connection pool and reset stats.
	single, err := pgstore.Open(ctx, pgstore.Config{URL: u, MaxConns: 1})
	require.NoError(t, err)
	defer single.Close()
	_, err = single.ReadChanges(ctx, catalog.ChangesQuery{Since: curRev, MetaKeys: keys})
	require.NoError(t, err)

	idxScans := func(idx string) int64 {
		var n int64
		require.NoError(t, s.Pool().QueryRow(ctx,
			`SELECT pg_stat_get_numscans($1::regclass)`, idx).Scan(&n))
		return n
	}
	segBefore := idxScans("segments_revision")
	abBefore := idxScans("active_segment_blocks_revision")
	for range 20 {
		c, err := single.ReadChanges(ctx, catalog.ChangesQuery{Since: curRev, MetaKeys: keys})
		require.NoError(t, err)
		require.Equal(t, curRev, c.Archive.CatalogRevision)
		require.Empty(t, c.Segments)
	}
	require.Equal(t, segBefore, idxScans("segments_revision"), "no-op ReadChanges ticks must not scan segments_revision")
	require.Equal(t, abBefore, idxScans("active_segment_blocks_revision"), "no-op ReadChanges ticks must not scan active_segment_blocks_revision")

	// Server-side statement_timeout (57014) in ReadChanges wraps ErrQueryTimeout.
	// Hold an ACCESS EXCLUSIVE lock on segments? No — use a 1ms readTimeout on
	// a Store and verify ErrQueryTimeout is returned if statement_timeout fires,
	// or verify ReadStatementTimeout is applied inside ReadChanges.
	shortStore, err := pgstore.Open(ctx, pgstore.Config{
		URL:                  u,
		MaxConns:             1,
		ReadStatementTimeout: 25 * time.Millisecond,
	})
	require.NoError(t, err)
	defer shortStore.Close()
	// Warm prepared statements on the single connection before taking the lock
	// so the batch enters BEGIN + set_config('statement_timeout', '1ms', true)
	// rather than failing during pgx statement prepare on lock_timeout.
	_, err = shortStore.ReadChanges(ctx, catalog.ChangesQuery{Since: curRev, MetaKeys: keys})
	require.NoError(t, err)
	// Hold ACCESS EXCLUSIVE on hot_batches in another tx so ReadChanges blocks
	// until its 1ms statement_timeout fires with SQLSTATE 57014.
	lockTx, err := s.Pool().Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = lockTx.Rollback(ctx) }()
	_, err = lockTx.Exec(ctx, `LOCK TABLE hot_batches IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)

	_, err = shortStore.ReadChanges(ctx, catalog.ChangesQuery{Since: 0, MetaKeys: keys})
	require.ErrorIs(t, err, catalog.ErrQueryTimeout, "PG 57014 inside ReadChanges must wrap catalog.ErrQueryTimeout")
}
