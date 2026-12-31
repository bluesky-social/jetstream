package follower_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/catalog/follower"
	"github.com/bluesky-social/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/storagefake"
	"github.com/bluesky-social/jetstream/segment"
)

// Seqs folded, and even sealed, between two ticks reach the log through
// RefsFrom before any later hot batch, exactly once (design §11.1).
func TestFollower_FoldBetweenTicks(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.setPhase(lifecycle.PhaseSteadyState)
	f, _, m := r.follower(followerOpts{manifest: true})
	ctx := t.Context()
	require.NoError(t, f.Refresh(ctx))
	require.NoError(t, f.Ready(ctx))
	require.Equal(t, uint64(1), f.Log().FloorSeq(), "an empty archive's log starts at seq 1")

	r.commitHot(3, false) // 1-3
	require.NoError(t, f.Refresh(ctx))

	r.commitHot(3, true)  // 4-6
	r.commitHot(3, false) // 7-9
	r.fold(2)             // block 1-6
	r.commitHot(3, false) // 10-12
	require.NoError(t, f.Refresh(ctx))
	r.requireStream(logEvents(t, f, 1), 1)

	r.fold(2)            // block 7-12
	r.seal()             // segment 0
	r.commitHot(3, true) // 13-15
	require.NoError(t, f.Refresh(ctx))
	r.requireStream(logEvents(t, f, 1), 1)

	r.commitHot(3, false) // 16-18
	require.NoError(t, f.Refresh(ctx))
	r.commitHot(3, false) // 19-21
	r.fold(3)             // block 13-21
	r.seal()              // segment 1
	require.NoError(t, f.Refresh(ctx))
	r.requireStream(logEvents(t, f, 1), 1)
	r.requireStream(coldEvents(t, f, 1), 1)

	require.Len(t, m.SegmentChecksums(), 2, "both seals reached the manifest")
	require.Equal(t, uint64(22), f.Snapshot().TipSeq(catalog.Main))
}

// A follower that falls behind across a seal and a compaction pass finds
// sealed blocks that lack seqs inside their envelopes. Those seqs stay
// vacant in its log, which readers skip; they are not corruption.
func TestFollower_CompactedBetweenTicks(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.setPhase(lifecycle.PhaseSteadyState)
	f, _, _ := r.follower(followerOpts{manifest: true})
	ctx := t.Context()
	require.NoError(t, f.Refresh(ctx))

	r.commitHot(3, false) // 1-3
	r.commitHot(3, true)  // 4-6
	r.fold(2)             // block 1-6
	r.commitHot(3, false) // 7-9
	r.fold(1)             // block 7-9
	r.seal()              // segment 0
	// A block edge, an interior row, and a whole block.
	r.compact(0, 2, 6, 7, 8, 9)
	r.commitHot(3, false) // 10-12
	require.NoError(t, f.Refresh(ctx))
	require.NoError(t, f.Ready(ctx))

	require.Equal(t, uint64(13), f.Log().TipSeq())
	r.requireStream(logEvents(t, f, 1), 1)
	r.requireStream(coldEvents(t, f, 1), 1)
	entries, _, ok, _ := f.Log().ReadFrom(6, 10)
	require.True(t, ok)
	require.Equal(t, uint64(10), entries[0].Event().Seq, "a cursor on a vacancy resumes at the next resident seq")

	r.commitHot(2, false) // 13-14
	require.NoError(t, f.Refresh(ctx))
	r.requireStream(logEvents(t, f, 1), 1)
}

// Property: over a random mix of inline and pointer batches, folds, seals,
// and skipped ticks, with the follower starting against a non-empty archive,
// the readable log is exactly the committed stream from the start tip on,
// and the cold path reads back the whole archive.
func TestFollower_LogMatchesCommittedStream(t *testing.T) {
	t.Parallel()
	for seed := range uint64(12) {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 0x5eed))
			r := newRig(t)
			r.setPhase(lifecycle.PhaseSteadyState)
			step := func() {
				switch n := rng.IntN(10); {
				case n < 5 || len(r.hot) == 0:
					r.commitHot(1+rng.IntN(4), rng.IntN(3) == 0)
				case n < 8:
					r.fold(1 + rng.IntN(len(r.hot)))
				case len(r.active) > 0:
					r.seal()
				}
			}
			for range rng.IntN(30) {
				step()
			}
			f, _, m := r.follower(followerOpts{manifest: true})
			ctx := t.Context()
			require.NoError(t, f.Refresh(ctx))
			start := uint64(len(r.events)) + 1
			require.Equal(t, start, f.Log().FloorSeq(), "the log starts at the tip")
			for range 60 {
				step()
				if rng.IntN(3) == 0 {
					require.NoError(t, f.Refresh(ctx))
				}
			}
			require.NoError(t, f.Refresh(ctx))
			r.requireStream(logEvents(t, f, start), start)
			if len(r.events) > 0 {
				r.requireStream(coldEvents(t, f, 1), 1)
			}
			require.Len(t, m.SegmentChecksums(), int(r.seg))
		})
	}
}

// A lost NOTIFY delays the follower by at most one poll interval.
func TestFollower_LostNotifyCoveredByPoll(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.setPhase(lifecycle.PhaseSteadyState)
		f, metrics, _ := r.follower(followerOpts{listen: true})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		synctest.Wait()
		require.NoError(t, f.Ready(ctx))

		r.commitHot(2, false)
		synctest.Wait()
		require.Equal(t, uint64(3), f.Log().TipSeq(), "NOTIFY wakes the follower")
		notified := testutil.ToFloat64(metrics.NotifyReceived)
		require.Positive(t, notified)

		fault := &storagefake.Fault{Kind: storagefake.FaultNotifyLost, TxKind: catalog.TxHotBatch, Ordinal: 1}
		r.db.InjectFaults(fault)
		r.commitHot(2, false)
		synctest.Wait()
		require.True(t, fault.Fired())
		require.Equal(t, uint64(3), f.Log().TipSeq(), "no NOTIFY, no tick yet")
		require.Equal(t, notified, testutil.ToFloat64(metrics.NotifyReceived))

		time.Sleep(follower.DefaultPollInterval)
		synctest.Wait()
		require.Equal(t, uint64(5), f.Log().TipSeq(), "the poll picked the batch up")
		r.requireStream(logEvents(t, f, 1), 1)

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

// A ReadChanges that hangs is cut off at readChangesTimeout and recovers in
// the same tick via the chunked readTx fallback; one hung ReadChanges costs
// neither an error nor readiness.
func TestFollower_HungReadTimesOut(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.setPhase(lifecycle.PhaseSteadyState)
		f, metrics, _ := r.follower(followerOpts{})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		synctest.Wait()

		r.db.InjectFaults(&storagefake.Fault{Kind: storagefake.FaultSlowRead, Ordinal: 1, Delay: time.Hour})
		time.Sleep(10 * time.Second)
		require.Greater(t, testutil.ToFloat64(metrics.RefreshRunning), 9.0, "the hung tick shows as running")
		require.NoError(t, f.Ready(ctx))

		r.commitHot(2, false)
		time.Sleep(10 * time.Second)
		synctest.Wait()
		require.Empty(t, r.db.Unfired())
		require.Zero(t, testutil.ToFloat64(metrics.RefreshErrors))
		require.Zero(t, testutil.ToFloat64(metrics.RefreshRunning))
		require.Less(t, testutil.ToFloat64(metrics.Lag), 1.0)
		require.Equal(t, uint64(3), f.Log().TipSeq())
		require.NoError(t, f.Ready(ctx))

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

// A follower whose catalog reads keep hanging reports not ready once its
// mirror outlives MaxViewAge; open streams may still read it (Loaded), and
// readiness returns with the next good tick.
func TestFollower_StuckRefreshLosesReadiness(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.setPhase(lifecycle.PhaseSteadyState)
		f, metrics, _ := r.follower(followerOpts{})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		synctest.Wait()
		require.NoError(t, f.Ready(ctx))

		for i := 1; i <= 3; i++ {
			r.db.InjectFaults(&storagefake.Fault{Kind: storagefake.FaultSlowRead, Ordinal: i, Delay: time.Hour})
		}
		time.Sleep(follower.DefaultMaxViewAge + time.Second)
		require.ErrorIs(t, f.Ready(ctx), follower.ErrStale)
		require.NoError(t, f.Loaded(ctx), "open streams keep reading the stale mirror")
		require.Greater(t, testutil.ToFloat64(metrics.Lag), follower.DefaultMaxViewAge.Seconds())

		time.Sleep(follower.DefaultMaxViewAge)
		synctest.Wait()
		require.Empty(t, r.db.Unfired())
		require.NoError(t, f.Ready(ctx))

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

// The mirror does not wait for the readable log: while the log's object
// reads fail, ticks keep the mirror fresh and the pod stays ready until the
// feed has made no progress for MaxViewAge. The feed then catches up.
func TestFollower_FeedStallLosesReadiness(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.setPhase(lifecycle.PhaseSteadyState)
		f, metrics, _ := r.follower(followerOpts{listen: true})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		synctest.Wait()

		r.blobDown.on.Store(true)
		r.commitHot(3, true) // 1-3
		r.commitHot(2, true) // 4-5
		synctest.Wait()
		require.Equal(t, uint64(6), f.Snapshot().TipSeq(catalog.Main), "the mirror moved on")
		require.Equal(t, uint64(1), f.Log().TipSeq(), "the log did not")
		require.Equal(t, float64(5), testutil.ToFloat64(metrics.FeedLag))
		require.Positive(t, testutil.ToFloat64(metrics.FeedErrors))
		require.NoError(t, f.Ready(ctx), "a feed may trail for a while")

		time.Sleep(follower.DefaultMaxViewAge + time.Second)
		synctest.Wait()
		require.Less(t, testutil.ToFloat64(metrics.Lag), 1.0, "ticks kept the mirror fresh")
		err := f.Ready(ctx)
		require.ErrorIs(t, err, follower.ErrStale)
		require.ErrorContains(t, err, "readable log")

		r.blobDown.on.Store(false)
		time.Sleep(follower.DefaultPollInterval)
		synctest.Wait()
		require.NoError(t, f.Ready(ctx))
		require.Zero(t, testutil.ToFloat64(metrics.FeedLag))
		require.Equal(t, float64(5), testutil.ToFloat64(metrics.FeedEvents))
		r.requireStream(logEvents(t, f, 1), 1)

		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

// A revision that brings many blocks is fed in several windows, in order,
// and the log is durable through all of them.
func TestFollower_FeedWindows(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.setPhase(lifecycle.PhaseSteadyState)
	f, metrics, _ := r.follower(followerOpts{})
	ctx := t.Context()
	require.NoError(t, f.Refresh(ctx))

	// ReadConcurrency 4 feeds 8 blocks a window; 30 spans four.
	for i := range 30 {
		r.commitHot(1+i%3, i%2 == 0)
		if i%7 == 6 {
			r.fold(2)
		}
	}
	require.NoError(t, f.Refresh(ctx))
	r.requireStream(logEvents(t, f, 1), 1)
	require.Equal(t, f.Log().TipSeq(), f.Log().DurableSeq())
	require.Equal(t, float64(len(r.events)), testutil.ToFloat64(metrics.FeedEvents))
	require.Zero(t, testutil.ToFloat64(metrics.FeedLag))
}

// Readiness needs steady state; the log and the manifest start there.
func TestFollower_BootstrapThenSteadyState(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	f, _, m := r.follower(followerOpts{manifest: true})
	ctx := t.Context()
	require.ErrorIs(t, f.Ready(ctx), follower.ErrLoading)

	r.setPhase(lifecycle.PhaseBootstrap)
	r.commitHot(2, false)
	r.fold(1)
	r.seal()
	require.NoError(t, f.Refresh(ctx))
	require.ErrorIs(t, f.Ready(ctx), lifecycle.ErrBootstrapInProgress)
	require.Nil(t, f.Log(), "no readable log before steady state")

	r.commitHot(2, true)
	r.setPhase(lifecycle.PhaseSteadyState)
	require.NoError(t, f.Refresh(ctx))
	require.NoError(t, f.Ready(ctx))
	require.Equal(t, uint64(5), f.Log().FloorSeq())
	require.Len(t, m.SegmentChecksums(), 1)
	r.requireStream(coldEvents(t, f, 1), 1)

	r.commitHot(1, false)
	require.NoError(t, f.Refresh(ctx))
	r.requireStream(logEvents(t, f, 5), 5)
}

// Another archive's catalog stops the follower instead of serving it.
func TestFollower_ForeignArchiveIsFatal(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	f, err := follower.New(follower.Config{DB: r.db, Blob: r.blob, ArchiveID: [16]byte{1}})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = f.Run(ctx)
	require.Error(t, err)
	require.False(t, errors.Is(err, context.DeadlineExceeded), "Run returned %v", err)
	require.ErrorContains(t, err, "archive_id")
}

// A sealed ref from a replaced generation is stale; the block cache keys a
// sealed block by its object's SHA-256 and does not cache active blocks.
func TestFollower_FetcherStaleAndCacheKeys(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.setPhase(lifecycle.PhaseSteadyState)
	r.commitHot(2, false)
	r.fold(1)
	r.seal()
	r.commitHot(2, false)
	r.fold(1)
	r.commitHot(2, false)
	f, _, _ := r.follower(followerOpts{})
	require.NoError(t, f.Refresh(t.Context()))

	var kinds []string
	for ref := range f.Snapshot().RefsFrom(catalog.Main, 1) {
		key, ok := f.BlockCacheKey(ref)
		switch ref.Loc.(type) {
		case catalog.InlineBlock:
			kinds = append(kinds, "inline")
			require.True(t, ok)
		case catalog.ObjectBlock:
			if ref.Generation != 0 {
				kinds = append(kinds, "sealed")
				require.True(t, ok)
				require.NotNil(t, key)
				// Key stays stable before and after Fetch populates genBlocks.
				_, err := f.Fetch(t.Context(), ref)
				require.NoError(t, err)
				keyAfter, okAfter := f.BlockCacheKey(ref)
				require.True(t, okAfter)
				require.Equal(t, key, keyAfter)
				stale := ref
				stale.Generation++
				_, err = f.Fetch(t.Context(), stale)
				require.ErrorIs(t, err, catalog.ErrStaleRef)
			} else {
				kinds = append(kinds, "active")
				require.False(t, ok)
			}
		}
	}
	require.Equal(t, []string{"sealed", "active", "inline"}, kinds)
}

// The compaction deadline rides along with every tick; a malformed value
// only loses the hint.
func TestFollower_CompactionDeadline(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.setPhase(lifecycle.PhaseSteadyState)
	f, _, _ := r.follower(followerOpts{})
	ctx := t.Context()
	require.NoError(t, f.Refresh(ctx))
	_, ok := f.NextCompactionAt()
	require.False(t, ok)

	at := time.Date(2026, 9, 25, 12, 0, 0, 0, time.UTC)
	setDeadline := func(v []byte) {
		_, err := r.s.CommitMeta(ctx, []metastore.Op{{Kind: metastore.OpSet, Key: []byte(catalog.CompactionDeadlineKey), Value: v}})
		require.NoError(t, err)
		require.NoError(t, f.Refresh(ctx))
	}
	setDeadline(catalog.EncodeCompactionDeadline(at))
	got, ok := f.NextCompactionAt()
	require.True(t, ok)
	require.True(t, at.Equal(got))

	setDeadline(catalog.EncodeCompactionDeadline(time.Time{}))
	_, ok = f.NextCompactionAt()
	require.False(t, ok)

	setDeadline([]byte("junk"))
	_, ok = f.NextCompactionAt()
	require.False(t, ok)
	require.NoError(t, f.Ready(ctx))
}

// Event visibility latency splits bulk resync/retry replacement rows
// (KindCreateResync) from live firehose events so large resyncs do not skew
// live-tail latency percentiles.
func TestFollower_VisibilityLatencyLabelsLiveAndBulk(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.setPhase(lifecycle.PhaseSteadyState)

	now := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	reg := prometheus.NewRegistry()
	metrics := follower.NewMetrics(reg)

	readHist := func() map[string]*dto.Histogram {
		mfs, err := reg.Gather()
		require.NoError(t, err)
		for _, mf := range mfs {
			if mf.GetName() != "jetstream_event_visibility_latency_seconds" {
				continue
			}
			got := make(map[string]*dto.Histogram, len(mf.GetMetric()))
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "class" {
						got[lp.GetValue()] = m.GetHistogram()
					}
				}
			}
			return got
		}
		t.Fatal("missing jetstream_event_visibility_latency_seconds metric family")
		return nil
	}

	// Both classes are pre-initialized at startup with zero observations.
	initial := readHist()
	require.Len(t, initial, 2)
	require.Zero(t, initial["live"].GetSampleCount())
	require.Zero(t, initial["bulk"].GetSampleCount())

	f, err := follower.New(follower.Config{
		DB: r.db, Blob: r.blob, ArchiveID: testArchiveID,
		Metrics: metrics, ReadConcurrency: 4,
		Now: func() time.Time { return now },
	})
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, f.Refresh(ctx))

	liveAt := now.Add(-50 * time.Millisecond).UnixMicro()
	bulkAt := now.Add(-5 * time.Second).UnixMicro()
	events := []segment.Event{
		{Seq: 1, WitnessedAt: liveAt, Kind: segment.KindCreate, DID: "did:plc:a", Collection: "app.bsky.feed.post", Rkey: "1", Rev: "r1", Payload: []byte{0xa0}},
		{Seq: 2, WitnessedAt: liveAt, Kind: segment.KindIdentity, DID: "did:plc:a", Payload: []byte{0xa0}},
		{Seq: 3, WitnessedAt: liveAt, Kind: segment.KindAccount, DID: "did:plc:a", Payload: []byte{0xa0}},
		{Seq: 4, WitnessedAt: liveAt, Kind: segment.KindSync, DID: "did:plc:b", Rev: "r2"},
		{Seq: 5, WitnessedAt: bulkAt, Kind: segment.KindCreateResync, DID: "did:plc:b", Collection: "app.bsky.feed.post", Rkey: "1", Rev: "r2", Payload: []byte{0xa0}},
		{Seq: 6, WitnessedAt: bulkAt, Kind: segment.KindCreateResync, DID: "did:plc:b", Collection: "app.bsky.feed.post", Rkey: "2", Rev: "r2", Payload: []byte{0xa0}},
	}
	b, err := segment.NewBlockBuilder(len(events))
	require.NoError(t, err)
	for _, ev := range events {
		_, err := b.Append(ev)
		require.NoError(t, err)
	}
	frame, _ := b.Encode()
	_, err = r.s.CommitHotBatch(ctx, catalog.HotBatch{
		FirstSeq: 1, LastSeq: uint64(len(events)),
		MinWitnessedUS: bulkAt, MaxWitnessedUS: liveAt,
		Frame: frame,
	})
	require.NoError(t, err)

	require.NoError(t, f.Refresh(ctx))
	after := readHist()
	require.Equal(t, uint64(4), after["live"].GetSampleCount())
	require.InDelta(t, 4*0.05, after["live"].GetSampleSum(), 1e-6)
	require.Equal(t, uint64(2), after["bulk"].GetSampleCount())
	require.InDelta(t, 2*5.0, after["bulk"].GetSampleSum(), 1e-6)
}

type countingReadDB struct {
	catalog.DB
	genBlockCalls atomic.Int64
	objLookups    atomic.Int64
}

func (d *countingReadDB) BeginRead(ctx context.Context) (catalog.ReadTx, error) {
	rtx, err := d.DB.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	return &countingReadTx{ReadTx: rtx, db: d}, nil
}

type countingReadTx struct {
	catalog.ReadTx
	db *countingReadDB
}

func (r *countingReadTx) GenerationBlocks(ctx context.Context, ids []uint64) ([]catalog.GenerationBlockRow, error) {
	r.db.genBlockCalls.Add(1)
	return r.ReadTx.GenerationBlocks(ctx, ids)
}

func (r *countingReadTx) Objects(ctx context.Context, ids []uint64) ([]catalog.ObjectRow, error) {
	r.db.objLookups.Add(int64(len(ids)))
	return r.ReadTx.Objects(ctx, ids)
}

// Cold-start first catalog load must not transfer sealed generation_blocks or
// sealed block objects; they load on demand per generation when actually read.
func TestFollower_ColdStartSkipsSealedBlockCatalogReads(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.setPhase(lifecycle.PhaseSteadyState)
	for range 3 {
		r.commitHot(2, false)
		r.fold(1)
		r.commitHot(2, false)
		r.fold(1)
		r.seal()
	}

	counted := &countingReadDB{DB: r.db}
	f, err := follower.New(follower.Config{
		DB:              counted,
		Blob:            r.blob,
		ArchiveID:       testArchiveID,
		ReadConcurrency: 4,
	})
	require.NoError(t, err)
	ctx := t.Context()
	require.NoError(t, f.Refresh(ctx))

	// 3 sealed segments x 2 blocks = 6 sealed block objects, plus 3 footers.
	// Cold start must read 0 generation_blocks and only the 3 footer objects.
	require.Zero(t, counted.genBlockCalls.Load(), "cold start must not query generation_blocks")
	require.Equal(t, int64(3), counted.objLookups.Load(), "cold start must look up only footer objects, not sealed block objects")

	// Reading both blocks of segment 0 triggers exactly 1 GenerationBlocks read
	// and caches all block objects of segment 0.
	var seg0Refs []catalog.BlockRef
	for ref := range f.Snapshot().RefsFrom(catalog.Main, 1) {
		if ref.Segment == 0 {
			seg0Refs = append(seg0Refs, ref)
		}
	}
	require.Len(t, seg0Refs, 2)
	for _, ref := range seg0Refs {
		evs, err := catalog.DecodeRef(ctx, f, ref)
		require.NoError(t, err)
		require.Len(t, evs, 2)
	}
	require.Equal(t, int64(1), counted.genBlockCalls.Load(), "segment 0 blocks load once on demand")

	// GenerationParts on segment 0 hits the same cache without another DB read.
	parts, ok, err := f.GenerationParts(ctx, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Len(t, parts.Blocks, 2)
	require.Equal(t, int64(1), counted.genBlockCalls.Load())
}
