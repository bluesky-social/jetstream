package syncstate

import (
	"context"
	"errors"
	"testing"

	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/jcalabro/atmos"
	"github.com/stretchr/testify/require"
)

type identityBatchStore struct {
	*countingStore
	keys       [][]byte
	beforeRead func()
	err        error
}

func (s *identityBatchStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	s.keys = keys
	if s.beforeRead != nil {
		s.beforeRead()
	}
	if s.err != nil {
		return nil, s.err
	}
	return s.Store.GetMany(ctx, keys)
}

func TestStateStore_IdentityBatch(t *testing.T) {
	t.Parallel()
	raw := &identityBatchStore{countingStore: &countingStore{Store: newTestStore(t)}}
	s := New(raw)
	const durable, promoted, absent atmos.DID = "did:plc:durable", "did:plc:promoted", "did:plc:absent"
	s.RecordIdentitySeq(durable, 5)
	require.NoError(t, flush(t, s))
	s.RecordIdentitySeq(promoted, 7)
	// Commit can remove a promoted entry while the bulk read is in flight.
	raw.beforeRead = func() { require.NoError(t, flush(t, s)) }
	seqs, err := s.LoadAppliedIdentitySeqs(t.Context(), []atmos.DID{durable, promoted, absent, durable, absent})
	require.NoError(t, err)
	require.Equal(t, map[atmos.DID]int64{durable: 5, promoted: 7, absent: 0}, seqs)
	require.Equal(t, [][]byte{identKey(durable), identKey(absent)}, raw.keys)
	require.Zero(t, raw.takeGets())

	raw.keys, raw.beforeRead = nil, nil
	s.RecordIdentitySeq(promoted, 8)
	seqs, err = s.LoadAppliedIdentitySeqs(t.Context(), []atmos.DID{promoted, promoted})
	require.NoError(t, err)
	require.Equal(t, int64(8), seqs[promoted])
	require.Empty(t, raw.keys, "all-promoted batches need no metadata call")

	require.NoError(t, s.Delete(t.Context(), durable))
	seqs, err = s.LoadAppliedIdentitySeqs(t.Context(), []atmos.DID{durable})
	require.NoError(t, err)
	require.Zero(t, seqs[durable], "batch baselines do not survive state deletion")
}

func TestStateStore_IdentityBatchErrors(t *testing.T) {
	t.Parallel()
	raw := &identityBatchStore{countingStore: &countingStore{Store: newTestStore(t)}}
	s := New(raw)
	const did atmos.DID = "did:plc:corrupt"
	raw.err = errors.New("read failed")
	_, err := s.LoadAppliedIdentitySeqs(t.Context(), []atmos.DID{did})
	require.ErrorIs(t, err, raw.err)
	raw.err = nil
	b := raw.NewBatch()
	b.Set(identKey(did), []byte{255})
	require.NoError(t, b.Commit(t.Context()))
	_, err = s.LoadAppliedIdentitySeqs(t.Context(), []atmos.DID{did})
	require.ErrorContains(t, err, string(did))
	require.NotErrorIs(t, err, metastore.ErrNotFound)
}
