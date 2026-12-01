package live

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/streaming"
	"github.com/stretchr/testify/require"
)

type identityReadRejectingStore struct {
	metastore.Store
	reject atomic.Bool
	reads  atomic.Int64
}

func (s *identityReadRejectingStore) check(keys ...[]byte) error {
	for _, key := range keys {
		if strings.HasPrefix(string(key), "sync/ident/") {
			s.reads.Add(1)
			if s.reject.Load() {
				return errors.New("identity replay read disabled by test")
			}
		}
	}
	return nil
}

func (s *identityReadRejectingStore) Get(ctx context.Context, key []byte) ([]byte, error) {
	if err := s.check(key); err != nil {
		return nil, err
	}
	return s.Store.Get(ctx, key)
}

func (s *identityReadRejectingStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	if err := s.check(keys...); err != nil {
		return nil, err
	}
	return s.Store.GetMany(ctx, keys)
}

func TestIdentityReplayDetection_DisableRestartAndReenable(t *testing.T) {
	t.Parallel()
	st := &identityReadRejectingStore{Store: newTestStore(t)}
	dir := t.TempDir()
	const did = "did:plc:replayconfig"
	const fresh = "did:plc:replayconfigfresh"
	open := func(disabled bool) (*Consumer, *tombstone.Set) {
		ts := tombstone.New()
		c, err := Open(Config{
			SegmentsDir: dir, Store: st, SeqKey: "seq/next", CursorKey: "relay/cursor",
			RelayURL: "https://example.invalid", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Verifier: newTestVerifier(t), SyncStateStore: syncstate.New(st), Tombstones: ts,
			DisableIdentityReplayDetection: disabled, MaxEventsPerBlock: 1,
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, c.Close()) })
		return c, ts
	}
	c, _ := open(false)
	require.NoError(t, c.processBatch(t.Context(), []streaming.Event{identityEvent(did, 5), accountEvent(did, 10, false)}))
	require.NoError(t, c.Close())

	st.reads.Store(0)
	st.reject.Store(true)
	c, ts := open(true)
	require.NoError(t, c.processBatch(t.Context(), []streaming.Event{
		identityEvent(did, 6), identityEvent(did, 6), identityEvent(did, 4), identityEvent(fresh, 7),
		accountEvent(did, 10, false),
	}))
	require.Zero(t, ts.Len(), "identity duplicates do not create tombstones; account replays still drop")
	require.NoError(t, c.Close())

	c, _ = open(true)
	require.NoError(t, c.processBatch(t.Context(), []streaming.Event{identityEvent(did, 6), identityEvent(did, 4)}))
	require.NoError(t, c.Close())
	require.Zero(t, st.reads.Load(), "disabled consumers must not read identity replay state")

	ss := syncstate.New(st.Store)
	applied, err := ss.LoadAppliedIdentitySeq(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.EqualValues(t, 5, applied, "disabling must retain the existing checkpoint without updating or regressing it")
	applied, err = ss.LoadAppliedIdentitySeq(t.Context(), atmos.DID(fresh))
	require.NoError(t, err)
	require.Zero(t, applied, "disabled consumers must not create identity replay state")

	st.reject.Store(false)
	c, _ = open(false)
	require.NoError(t, c.processBatch(t.Context(), []streaming.Event{
		identityEvent(did, 5), identityEvent(did, 6), identityEvent(did, 6), identityEvent(did, 8),
	}))
	require.NoError(t, c.Close())
	got := readAllSegmentEvents(t, dir)
	require.Len(t, got, 10)
	want := []int64{5, 10, 6, 6, 4, 7, 6, 4, 6, 8}
	for i, row := range got {
		require.EqualValues(t, i+1, row.Seq, "duplicates must receive fresh, monotonic Jetstream cursors")
		if row.Kind == segment.KindIdentity {
			require.Equal(t, want[i], archivedIdentitySeq(t, row.Payload))
		} else {
			require.Equal(t, segment.KindAccount, row.Kind)
			require.Equal(t, want[i], archivedAccountSeq(t, row.Payload))
		}
	}
	applied, err = syncstate.New(st.Store).LoadAppliedIdentitySeq(t.Context(), atmos.DID(did))
	require.NoError(t, err)
	require.EqualValues(t, 8, applied, "re-enabling must resume durable replay tracking")
}
