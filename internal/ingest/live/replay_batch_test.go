package live

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/metastore/memstore"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

type replayReadStore struct {
	metastore.Store
	gets, bulk, keys atomic.Int64
}

type replayReadRequest struct {
	keys    [][]byte
	release chan error
}

type gatedReplayReadStore struct {
	*replayReadStore
	requests chan replayReadRequest
}

func (s *gatedReplayReadStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	r := replayReadRequest{keys: keys, release: make(chan error, 1)}
	select {
	case s.requests <- r:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case err := <-r.release:
		if err != nil {
			return nil, err
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.replayReadStore.GetMany(ctx, keys)
}

func nextReplayRead(t *testing.T, requests <-chan replayReadRequest) replayReadRequest {
	t.Helper()
	select {
	case r := <-requests:
		return r
	case <-time.After(3 * time.Second):
		t.Fatal("replay read did not start")
		return replayReadRequest{}
	}
}

func isReplayKey(key []byte) bool {
	k := string(key)
	return strings.HasPrefix(k, "sync/ident/") ||
		strings.HasPrefix(k, "sync/acct/") ||
		strings.HasPrefix(k, "sync/host/")
}

func (s *replayReadStore) Get(ctx context.Context, key []byte) ([]byte, error) {
	if isReplayKey(key) {
		s.gets.Add(1)
	}
	return s.Store.Get(ctx, key)
}

func (s *replayReadStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	for _, key := range keys {
		if isReplayKey(key) {
			s.keys.Add(1)
		}
	}
	s.bulk.Add(1)
	return s.Store.GetMany(ctx, keys)
}

func TestProcessBatch_ReplayBaselinesBulk(t *testing.T) {
	t.Parallel()
	st := &replayReadStore{Store: newTestStore(t)}

	// Seed a legacy hosting-only baseline (no sync/acct/ key) for did:plc:legacy
	// at seq 2 so seq 2 drops and seq 6 archives.
	seedSS := syncstate.New(st)
	require.NoError(t, seedSS.SaveHosting(t.Context(), atmos.DID("did:plc:legacy"), atmossync.HostingState{Seq: 2, Active: true}))
	seedSS.PromoteHosting(atmos.DID("did:plc:legacy"), 2)
	b := st.NewBatch()
	seedSS.StageFlush(b)
	require.NoError(t, b.Commit(t.Context()))
	seedSS.CommitStaged()

	dir := t.TempDir()
	var got []int64
	var c *Consumer
	open := func() {
		var err error
		c, err = Open(Config{
			SegmentsDir: dir, Store: st, SeqKey: "seq/next", CursorKey: "relay/cursor",
			RelayURL: "https://example.invalid", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Verifier: newTestVerifier(t), SyncStateStore: syncstate.New(st), MaxEventsPerBlock: 1,
			OnEvent: func(ev *segment.Event) {
				got = append(got, ev.UpstreamRelayCursor)
				// Force commit to clear promotedIdent/promotedAccount/promotedHosting
				// before the next event, including duplicates of DIDs absent when the
				// batch was read.
				require.NoError(t, c.writer.Flush(t.Context()))
			},
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	open()

	batch := []streaming.Event{
		identityEvent("did:plc:a", 1),
		identityEvent("did:plc:b", 2),
		identityEvent("did:plc:a", 1),            // intra-batch identity duplicate
		accountEvent("did:plc:c", 3, true),       // fresh account
		accountEvent("did:plc:c", 3, false),      // intra-batch account duplicate
		accountEvent("did:plc:legacy", 2, true),  // dropped via legacy hostKey=2
		identityEvent("did:plc:a", 4),            // higher identity seq
		accountEvent("did:plc:a", 4, true),       // same DID as identity, distinct kind
		identityEvent("did:plc:b", 2),            // intra-batch identity duplicate
		identityEvent("did:plc:b", 5),            // higher identity seq
		accountEvent("did:plc:legacy", 6, false), // above legacy hostKey=2
		accountEvent("did:plc:c", 7, false),      // higher account seq
	}
	require.NoError(t, c.processBatch(t.Context(), batch))
	require.Equal(t, []int64{1, 2, 3, 4, 4, 5, 6, 7}, got)
	require.Zero(t, st.gets.Load(), "replay guards must not issue serial Get calls")
	require.Equal(t, int64(1), st.bulk.Load(), "mixed identity and account batch must share one GetMany")
	// Keys: 2 unique identity DIDs (a, b) + 3 unique account DIDs * 2 keys (c, legacy, a) = 8.
	require.Equal(t, int64(8), st.keys.Load(), "deduplicate absent DIDs across identity and account")

	// Re-running the same batch drops every event.
	require.NoError(t, c.processBatch(t.Context(), batch))
	require.Equal(t, []int64{1, 2, 3, 4, 4, 5, 6, 7}, got)
	require.NoError(t, c.Close())

	// Restart retains both identity and account replay guards durably.
	open()
	require.NoError(t, c.processBatch(t.Context(), batch))
	require.Equal(t, []int64{1, 2, 3, 4, 4, 5, 6, 7}, got, "restart must retain all replay guards")
}

type clockAdvancingStore struct {
	metastore.Store
	onGetMany func()
}

func (s *clockAdvancingStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	if s.onGetMany != nil {
		s.onGetMany()
	}
	return s.Store.GetMany(ctx, keys)
}

func TestProcessBatch_WitnessedAtPostLookup(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	cur := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	preLookup := cur
	st := &clockAdvancingStore{
		Store: newTestStore(t),
		onGetMany: func() {
			mu.Lock()
			cur = cur.Add(60 * time.Millisecond)
			mu.Unlock()
		},
	}
	var seen []time.Time
	var stamped []int64
	c, err := Open(Config{
		SegmentsDir: t.TempDir(), Store: st, SeqKey: "seq/next", CursorKey: "relay/cursor",
		RelayURL: "https://example.invalid", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Verifier: newTestVerifier(t), SyncStateStore: syncstate.New(st),
		now: func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			t := cur
			cur = cur.Add(time.Millisecond)
			return t
		},
		OnUpstreamEventSeen: func(ts time.Time) { seen = append(seen, ts) },
		OnEvent:             func(ev *segment.Event) { stamped = append(stamped, ev.WitnessedAt) },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })

	batch := []streaming.Event{
		identityEvent("did:plc:a", 1),
		accountEvent("did:plc:b", 2, true),
	}
	require.NoError(t, c.processBatch(t.Context(), batch))
	require.Len(t, stamped, 2)
	require.Len(t, seen, 2)
	require.Equal(t, preLookup.Add(60*time.Millisecond).UnixMicro(), stamped[0], "first event must be stamped after GetMany")
	require.Equal(t, preLookup.Add(61*time.Millisecond).UnixMicro(), stamped[1], "distinct events must not share a flat timestamp plateau")
	require.Equal(t, preLookup.Add(60*time.Millisecond), seen[0])
	require.Equal(t, preLookup.Add(61*time.Millisecond), seen[1])
}

func TestConsumer_Run_BulkReplayReads(t *testing.T) {
	t.Parallel()
	segment.WarmEncoder()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		st := &gatedReplayReadStore{
			replayReadStore: &replayReadStore{Store: memstore.New()},
			requests:        make(chan replayReadRequest, 1),
		}
		conn := newMemConn()
		conn.frames = make(chan []byte, 8)
		var count atomic.Int64
		c, err := Open(Config{
			SegmentsDir: "segments", FS: vfs.NewMem(), Store: st, SeqKey: "seq/next", CursorKey: "relay/cursor",
			RelayURL: "https://example.invalid", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Verifier: newTestVerifier(t), SyncStateStore: syncstate.New(st),
			Dial: func(context.Context, string, streaming.DialConfig) (streaming.Conn, *http.Response, error) {
				return conn, nil, nil
			},
			OnEvent: func(*segment.Event) {
				if count.Add(1) == 3 {
					cancel()
				}
			},
		})
		require.NoError(t, err)
		defer func() { require.NoError(t, c.Close()) }()

		done := make(chan error, 1)
		go func() { done <- c.Run(ctx) }()

		// Send first frame; BatchTimeout (10ms) flushes it as batch 1.
		conn.frames <- encodeIdentityFrame(t, "did:plc:a", 1)
		first := nextReplayRead(t, st.requests)
		require.Len(t, first.keys, 1, "first batch reads only the initial identity")
		require.Zero(t, c.cursorValue(), "cursor must not advance while batch 1 is in progress")

		// While batch 1's GetMany is blocked, two more frames arrive (one
		// identity and one account) and buffer inside atmos.
		conn.frames <- encodeIdentityFrame(t, "did:plc:b", 2)
		conn.frames <- encodeAccountFrame(t, "did:plc:c", 3)
		synctest.Wait()
		require.Zero(t, c.cursorValue(), "buffered frames cannot advance atmos watermark")

		// Release batch 1; atmos advances cursor to 1 and delivers frames 2 and 3
		// together in batch 2.
		first.release <- nil
		second := nextReplayRead(t, st.requests)
		// 1 identity key (did:plc:b) + 2 account keys (acct + host for did:plc:c) = 3.
		require.Len(t, second.keys, 3, "queued identity and account frames coalesce into one GetMany")
		require.EqualValues(t, 1, c.cursorValue())
		require.NoError(t, c.writer.Flush(t.Context()))
		cur, err := LoadUpstreamCursor(st, "relay/cursor")
		require.NoError(t, err)
		require.EqualValues(t, 1, cur, "a durable cursor excludes the in-progress batch")

		second.release <- nil
		require.ErrorIs(t, <-done, context.Canceled)
		require.EqualValues(t, 3, count.Load())
		require.Zero(t, st.gets.Load())
		require.EqualValues(t, 2, st.bulk.Load())
		require.EqualValues(t, 4, st.keys.Load())
	})
}
