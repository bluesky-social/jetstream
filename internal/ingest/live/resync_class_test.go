package live

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/storagefake"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// A resync replaces a whole repo, so its rows go through bulk admission
// (design §10.5); ordinary firehose events stay live.
func TestProcessBatch_ResyncAppendsAreBulk(t *testing.T) {
	t.Parallel()
	db := storagefake.New(storagefake.Config{})
	lease := db.NewLease()
	require.NoError(t, lease.Acquire(t.Context(), time.Hour))
	s := catalog.NewSession(catalog.SessionConfig{DB: db, Epoch: lease.Epoch()})
	_, err := s.InitNamespace(t.Context(), catalog.Main, nil)
	require.NoError(t, err)
	m := ingest.NewMetrics(prometheus.NewRegistry())
	c, err := Open(Config{
		Store:         db.MetaStore(nil),
		SeqKey:        catalog.MainSeqKey,
		CursorKey:     catalog.RelayCursorKey,
		RelayURL:      "https://example.invalid",
		Logger:        slog.New(slog.NewTextHandler(io.Discard, nil)),
		Verifier:      newTestVerifier(t),
		WriterMetrics: m,
		Hot:           &ingest.HotConfig{Session: s, BatchMaxAge: time.Hour, BlockMaxAge: time.Hour},
	})
	require.NoError(t, err)

	require.NoError(t, c.processBatch(t.Context(), []streaming.Event{
		{Seq: 5, Identity: &comatproto.SyncSubscribeRepos_Identity{DID: "did:plc:aaa", Time: "2026-05-21T00:00:00Z"}},
		{Resync: streaming.ResyncAsync, Sync: &comatproto.SyncSubscribeRepos_Sync{DID: "did:plc:bbb", Rev: "3l3qo2vutsw2c"}},
		{
			Seq: 7, Resync: streaming.ResyncSyncEvent,
			Sync: &comatproto.SyncSubscribeRepos_Sync{DID: "did:plc:ccc", Rev: "3mmoojp7vgo2g", Time: "2026-05-21T00:00:00Z"},
		},
	}))
	require.NoError(t, c.Close())
	require.Equal(t, 1.0, testutil.ToFloat64(m.HotBatches.WithLabelValues("live", "inline")))
	require.Equal(t, 1.0, testutil.ToFloat64(m.HotBatches.WithLabelValues("bulk", "inline")), "both resyncs' rows share one bulk batch")
}

func TestAsyncResyncOnlyStaleAfterNewerCommitAppends(t *testing.T) {
	t.Parallel()
	const (
		did       = "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa"
		repairRev = "3l3qo2vutsw2b"
		commitRev = "3l3qo2vutsw2c"
	)

	t.Run("direct", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		st := newTestStore(t)
		ss := syncstate.New(st)
		dir := filepath.Join(t.TempDir(), "segments")
		lm := NewMetrics(prometheus.NewRegistry())

		c, err := Open(Config{
			SegmentsDir:    dir,
			Store:          st,
			SyncStateStore: ss,
			Metrics:        lm,
			SeqKey:         "seq/next",
			CursorKey:      "relay/cursor",
			RelayURL:       "https://example.invalid",
			Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
			Verifier:       newTestVerifier(t),
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })

		// The verifier can pipeline the next commit into pendingChain before
		// the consumer processes the preceding async resync.
		for _, rev := range []string{repairRev, commitRev} {
			require.NoError(t, ss.SaveChain(ctx, atmos.DID(did), atmossync.ChainState{
				Rev:  rev,
				Data: fixedCIDForPromote(t),
			}))
		}
		resyncEvt := streaming.Event{
			Resync: streaming.ResyncAsync,
			Sync:   &comatproto.SyncSubscribeRepos_Sync{DID: did, Rev: repairRev},
		}
		commitEvt, _ := buildCommit(t, did, commitRev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "later"})

		require.NoError(t, c.processBatch(ctx, []streaming.Event{resyncEvt, commitEvt}))
		require.Zero(t, testutil.ToFloat64(lm.StaleResyncsDropped), "pending newer commit must not suppress async resync")

		// Re-delivering the resync after the newer commit has appended must be
		// dropped even before flush (promoted applied state).
		require.NoError(t, c.processBatch(ctx, []streaming.Event{resyncEvt}))
		require.Equal(t, 1.0, testutil.ToFloat64(lm.StaleResyncsDropped))

		require.NoError(t, c.Close())
		rows := readAllSegmentEvents(t, dir)
		require.Len(t, rows, 2)
		require.Equal(t, segment.KindSync, rows[0].Kind)
		require.Equal(t, repairRev, rows[0].Rev)
		require.Equal(t, segment.KindCreate, rows[1].Kind)
		require.Equal(t, commitRev, rows[1].Rev)
	})

	t.Run("repair_coordinator", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		st := newTestStore(t)
		ss := syncstate.New(st)
		dir := filepath.Join(t.TempDir(), "segments")
		lm := NewMetrics(prometheus.NewRegistry())

		rep, err := repair.New(repair.Config{
			Store:             st,
			Stage:             repair.NewMemStageStore(),
			SyncStateStore:    ss,
			Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
			MetaFlushInterval: 10 * time.Millisecond,
		})
		require.NoError(t, err)

		c, err := Open(Config{
			SegmentsDir:    dir,
			Store:          st,
			SyncStateStore: ss,
			Repair:         rep,
			Metrics:        lm,
			SeqKey:         "seq/next",
			CursorKey:      "relay/cursor",
			RelayURL:       "https://example.invalid",
			Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
			Verifier:       newTestVerifier(t),
		})
		require.NoError(t, err)

		repCtx, cancelRep := context.WithCancel(ctx)
		repDone := make(chan error, 1)
		go func() { repDone <- rep.Run(repCtx) }()
		repStopped := false
		t.Cleanup(func() {
			if !repStopped {
				cancelRep()
				if rerr := <-repDone; rerr != nil && !errors.Is(rerr, context.Canceled) {
					t.Errorf("repair run cleanup: %v", rerr)
				}
			}
			_ = c.Close()
		})

		for _, rev := range []string{repairRev, commitRev} {
			require.NoError(t, ss.SaveChain(ctx, atmos.DID(did), atmossync.ChainState{
				Rev:  rev,
				Data: fixedCIDForPromote(t),
			}))
		}
		resyncEvt := streaming.Event{
			Resync: streaming.ResyncAsync,
			Sync:   &comatproto.SyncSubscribeRepos_Sync{DID: did, Rev: repairRev},
		}
		commitEvt, _ := buildCommit(t, did, commitRev, struct{ Coll, Rkey string }{"app.bsky.feed.post", "later"})
		commitEvt.Seq = 2

		require.NoError(t, c.processBatch(ctx, []streaming.Event{resyncEvt, commitEvt}))
		require.Zero(t, testutil.ToFloat64(lm.StaleResyncsDropped), "pending newer commit must not suppress async resync on repair path")
		require.NoError(t, rep.WaitIdle(ctx))

		// Once repair + inbox drain have appended commitRev, repeating the
		// older resync must be dropped by dropStaleOrderedAsyncResyncHeader.
		require.NoError(t, c.processBatch(ctx, []streaming.Event{resyncEvt}))
		require.Equal(t, 1.0, testutil.ToFloat64(lm.StaleResyncsDropped))
		require.Zero(t, rep.ActiveCount())

		cancelRep()
		require.ErrorIs(t, <-repDone, context.Canceled)
		repStopped = true
		require.NoError(t, c.Close())

		rows := readAllSegmentEvents(t, dir)
		require.Len(t, rows, 2)
		require.Equal(t, segment.KindSync, rows[0].Kind)
		require.Equal(t, repairRev, rows[0].Rev)
		require.Equal(t, segment.KindCreate, rows[1].Kind)
		require.Equal(t, commitRev, rows[1].Rev)
	})
}
