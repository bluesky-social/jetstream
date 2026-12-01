package live

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/streaming"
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

func (s *replayReadStore) Get(ctx context.Context, key []byte) ([]byte, error) {
	if strings.HasPrefix(string(key), "sync/ident/") {
		s.gets.Add(1)
	}
	return s.Store.Get(ctx, key)
}

func (s *replayReadStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	for _, key := range keys {
		if strings.HasPrefix(string(key), "sync/ident/") {
			s.keys.Add(1)
		}
	}
	s.bulk.Add(1)
	return s.Store.GetMany(ctx, keys)
}

func TestProcessBatch_IdentityBulkReplay(t *testing.T) {
	t.Parallel()
	st := &replayReadStore{Store: newTestStore(t)}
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
				// Force commit to clear promotedIdent before the next event, including
				// duplicates of an identity that was absent when the batch was read.
				require.NoError(t, c.writer.Flush(t.Context()))
			},
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	open()
	batch := []streaming.Event{
		identityEvent("did:plc:a", 1), identityEvent("did:plc:b", 2),
		identityEvent("did:plc:a", 1), accountEvent("did:plc:c", 3, true),
		identityEvent("did:plc:a", 4), identityEvent("did:plc:b", 2),
		identityEvent("did:plc:b", 5),
	}
	require.NoError(t, c.processBatch(t.Context(), batch))
	require.Equal(t, []int64{1, 2, 3, 4, 5}, got)
	require.Zero(t, st.gets.Load())
	require.Equal(t, int64(1), st.bulk.Load())
	require.Equal(t, int64(2), st.keys.Load(), "deduplicate absent DIDs too")
	require.NoError(t, c.processBatch(t.Context(), batch))
	require.Equal(t, []int64{1, 2, 3, 4, 5}, got)
	require.NoError(t, c.Close())
	open()
	require.NoError(t, c.processBatch(t.Context(), batch))
	require.Equal(t, []int64{1, 2, 3, 4, 5}, got, "restart must retain all replay guards")
}

func TestConsumeEvents_BulkIdentityReads(t *testing.T) {
	t.Parallel()
	segment.WarmEncoder()
	synctest.Test(t, func(t *testing.T) {
		st := &gatedReplayReadStore{replayReadStore: &replayReadStore{Store: newTestStore(t)}, requests: make(chan replayReadRequest, 1)}
		c := openStreamConsumer(t, st)
		more := make(chan struct{})
		source := &testEventSource{}
		source.events = func(yield func([]streaming.Event, error) bool) {
			for i, did := range []string{"did:plc:a", "did:plc:b", "did:plc:c"} {
				if i == 1 {
					<-more
				}
				seq := int64(i + 1)
				if !yield([]streaming.Event{identityEvent(did, seq)}, nil) {
					return
				}
				source.watermark.Store(seq)
			}
		}
		stream := newEventStream(source)
		c.stream.Store(stream)
		var count atomic.Int64
		c.cfg.OnEvent = func(*segment.Event) { count.Add(1) }
		done := make(chan error, 1)
		go func() { _, err := c.consumeEvents(t.Context(), stream); done <- err }()
		first := nextReplayRead(t, st.requests)
		require.Len(t, first.keys, 1, "a caught-up delivery starts its read immediately")
		close(more)
		synctest.Wait()
		require.EqualValues(t, 3, source.Cursor())
		require.Zero(t, c.cursorValue(), "read-ahead cannot cover unappended rows")
		first.release <- nil
		second := nextReplayRead(t, st.requests)
		require.Len(t, second.keys, 2, "identities queued during the first read share the next query")
		require.EqualValues(t, 1, c.cursorValue())
		require.NoError(t, c.writer.Flush(t.Context()))
		cur, err := LoadUpstreamCursor(st, "relay/cursor")
		require.NoError(t, err)
		require.EqualValues(t, 1, cur, "a durable cursor excludes queued deliveries")
		second.release <- nil
		require.NoError(t, <-done)
		require.EqualValues(t, 3, count.Load())
		require.Zero(t, st.gets.Load())
		require.EqualValues(t, 2, st.bulk.Load())
		require.EqualValues(t, 3, st.keys.Load())
		require.EqualValues(t, 3, c.cursorValue())
	})
}
