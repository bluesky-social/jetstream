package live

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/metastore/memstore"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos/streaming"
	"github.com/stretchr/testify/require"
)

type testEventSource struct {
	events    iter.Seq2[[]streaming.Event, error]
	watermark atomic.Int64
}

func (s *testEventSource) Cursor() int64 { return s.watermark.Load() }
func (s *testEventSource) Events(context.Context) iter.Seq2[[]streaming.Event, error] {
	return s.events
}

func TestEventStream_CursorFencesEveryPendingDelivery(t *testing.T) {
	t.Parallel()
	source := &testEventSource{}
	stream := newEventStream(source)
	first := &delivery{events: []streaming.Event{identityEvent("did:plc:a", 1)}}
	high := &delivery{events: []streaming.Event{identityEvent("did:plc:b", 3)}}
	low := &delivery{events: []streaming.Event{identityEvent("did:plc:c", 2)}}
	for _, d := range []*delivery{first, high, low} {
		stream.add(d)
	}
	source.watermark.Store(3)
	require.Zero(t, stream.cursor())
	stream.acknowledge([]*delivery{first})
	require.EqualValues(t, 1, stream.cursor())
	stream.acknowledge([]*delivery{high})
	require.EqualValues(t, 1, stream.cursor(), "an earlier seq can arrive after a higher one")
	stream.acknowledge([]*delivery{low})
	require.EqualValues(t, 3, stream.cursor())
	stream.add(first)
	require.EqualValues(t, 3, stream.cursor(), "relay replay must not regress the cursor")
}

func openStreamConsumer(t *testing.T, store metastore.Store) *Consumer {
	t.Helper()
	c, err := Open(Config{
		SegmentsDir: "segments", FS: vfs.NewMem(), Store: store, SeqKey: "seq/next", CursorKey: "relay/cursor",
		RelayURL: "https://example.invalid", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Verifier: newTestVerifier(t), SyncStateStore: syncstate.New(store),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return c
}

func TestConsumeEvents_SparseDeliveriesHaveNoCollectionDelay(t *testing.T) {
	t.Parallel()
	segment.WarmEncoder()
	commit, _ := buildCommit(t, "did:plc:aaaaaaaaaaaaaaaaaaaaaaaa", "3l3qo2vutsw2b", struct{ Coll, Rkey string }{"app.bsky.feed.post", "a"})
	commit.Seq = 2
	synctest.Test(t, func(t *testing.T) {
		c := openStreamConsumer(t, memstore.New())
		source := &testEventSource{}
		source.events = func(yield func([]streaming.Event, error) bool) {
			for _, event := range []streaming.Event{identityEvent("did:plc:a", 1), commit} {
				time.Sleep(time.Second)
				if !yield([]streaming.Event{event}, nil) {
					return
				}
				source.watermark.Store(event.Seq)
			}
		}
		start := time.Now()
		var count int
		c.cfg.OnEvent = func(event *segment.Event) {
			count++
			require.Equal(t, time.Duration(event.UpstreamRelayCursor)*time.Second, time.Since(start))
		}
		stream := newEventStream(source)
		c.stream.Store(stream)
		_, err := c.consumeEvents(t.Context(), stream)
		require.NoError(t, err)
		require.Equal(t, 2, count)
		require.EqualValues(t, 2, c.cursorValue())
	})
}

func TestConsumeEvents_FailureCancelsFullReadAhead(t *testing.T) {
	t.Parallel()
	segment.WarmEncoder()
	synctest.Test(t, func(t *testing.T) {
		st := &gatedReplayReadStore{replayReadStore: &replayReadStore{Store: memstore.New()}, requests: make(chan replayReadRequest, 1)}
		c := openStreamConsumer(t, st)
		source := &testEventSource{}
		source.events = func(yield func([]streaming.Event, error) bool) {
			for i := int64(1); i <= 4*replayBatchSize; i++ {
				if !yield([]streaming.Event{identityEvent(fmt.Sprintf("did:plc:%d", i), i)}, nil) {
					return
				}
				source.watermark.Store(i)
			}
		}
		stream := newEventStream(source)
		c.stream.Store(stream)
		done := make(chan error, 1)
		go func() {
			_, err := c.consumeEvents(t.Context(), stream)
			done <- err
		}()
		request := <-st.requests
		synctest.Wait()
		stream.mu.Lock()
		pending := len(stream.pending)
		stream.mu.Unlock()
		require.Greater(t, pending, replayBatchSize)
		require.LessOrEqual(t, pending, 2*replayBatchSize+1, "processing group, queue, and one blocked sender stay bounded")
		boom := errors.New("metadata read failed")
		request.release <- boom
		require.ErrorIs(t, <-done, boom)
		require.Zero(t, c.cursorValue(), "failed deliveries remain fenced through Close")
		require.NoError(t, c.Close())
		cur, err := LoadUpstreamCursor(st, "relay/cursor")
		require.NoError(t, err)
		require.Zero(t, cur)
	})
}

func TestConsumeEvents_CancellationLeavesQueuedDeliveriesForReplay(t *testing.T) {
	t.Parallel()
	segment.WarmEncoder()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		st := &gatedReplayReadStore{replayReadStore: &replayReadStore{Store: memstore.New()}, requests: make(chan replayReadRequest, 1)}
		c := openStreamConsumer(t, st)
		more := make(chan struct{})
		source := &testEventSource{}
		source.events = func(yield func([]streaming.Event, error) bool) {
			for i := int64(1); i <= 4*replayBatchSize; i++ {
				if i == 2 {
					<-more
				}
				if !yield([]streaming.Event{identityEvent(fmt.Sprintf("did:plc:%d", i), i)}, nil) {
					return
				}
				source.watermark.Store(i)
			}
		}
		stream := newEventStream(source)
		c.stream.Store(stream)
		count := 0
		c.cfg.OnEvent = func(*segment.Event) { count++; cancel() }
		done := make(chan error, 1)
		go func() { _, err := c.consumeEvents(ctx, stream); done <- err }()
		first := <-st.requests
		close(more)
		synctest.Wait()
		first.release <- nil
		require.NoError(t, <-done)
		require.Equal(t, 1, count, "cancellation must not start processing the buffered queue")
		require.EqualValues(t, 1, st.bulk.Load())
		require.EqualValues(t, 1, c.cursorValue())
		require.NoError(t, c.Close())
		cur, err := LoadUpstreamCursor(st, "relay/cursor")
		require.NoError(t, err)
		require.EqualValues(t, 1, cur, "queued rows must be replayable after shutdown")
	})
}
