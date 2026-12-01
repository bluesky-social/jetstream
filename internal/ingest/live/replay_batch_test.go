package live

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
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

func TestConsumer_Run_BulkIdentityReads(t *testing.T) {
	t.Parallel()
	st := &replayReadStore{Store: newTestStore(t)}
	conn := newMemConn(encodeIdentityFrame(t, "did:plc:a", 1), encodeIdentityFrame(t, "did:plc:b", 2), encodeIdentityFrame(t, "did:plc:c", 3))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var count atomic.Int64
	c, err := Open(Config{
		SegmentsDir: t.TempDir(), Store: st, SeqKey: "seq/next", CursorKey: "relay/cursor",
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
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("partial batch did not flush")
	}
	require.Equal(t, int64(3), count.Load())
	require.Zero(t, st.gets.Load())
	require.Equal(t, int64(1), st.bulk.Load(), "Run must collect identities before prefetching")
	require.Equal(t, int64(3), st.keys.Load())
}
