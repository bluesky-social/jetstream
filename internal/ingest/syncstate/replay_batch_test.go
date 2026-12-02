package syncstate

import (
	"context"
	"errors"
	"testing"

	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/jcalabro/atmos"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/stretchr/testify/require"
)

type replayBatchStore struct {
	*countingStore
	keys       [][]byte
	getManyCnt int
	beforeRead func()
	err        error
	shortReply bool
}

func (s *replayBatchStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	s.getManyCnt++
	s.keys = keys
	if s.beforeRead != nil {
		s.beforeRead()
	}
	if s.err != nil {
		return nil, s.err
	}
	if s.shortReply {
		return nil, nil
	}
	return s.Store.GetMany(ctx, keys)
}

func TestStateStore_LoadReplayBaselines(t *testing.T) {
	t.Parallel()
	raw := &replayBatchStore{countingStore: &countingStore{Store: newTestStore(t)}}
	s := New(raw)

	const (
		identDurable  atmos.DID = "did:plc:ident-durable"
		identPromoted atmos.DID = "did:plc:ident-promoted"
		identAbsent   atmos.DID = "did:plc:ident-absent"

		acctDurable       atmos.DID = "did:plc:acct-durable"
		acctLegacyHost    atmos.DID = "did:plc:acct-legacy-host"
		acctBothPromoted  atmos.DID = "did:plc:acct-both-promoted"
		acctPromotedOnly  atmos.DID = "did:plc:acct-promoted-only"
		acctAbsent        atmos.DID = "did:plc:acct-absent"
		sharedIdentAndAcc atmos.DID = "did:plc:shared"
	)

	// Durable identity + account + legacy hosting-only + shared DID state.
	s.RecordIdentitySeq(identDurable, 5)
	s.RecordAccountSeq(acctDurable, 10)
	require.NoError(t, s.SaveHosting(t.Context(), acctLegacyHost, atmossync.HostingState{Seq: 12, Active: true}))
	s.PromoteHosting(acctLegacyHost, 12)
	// Legacy hosting seq exceeds durable account ratchet: max must win.
	s.RecordAccountSeq(acctPromotedOnly, 4)
	require.NoError(t, s.SaveHosting(t.Context(), acctPromotedOnly, atmossync.HostingState{Seq: 15, Active: true}))
	s.PromoteHosting(acctPromotedOnly, 15)
	s.RecordIdentitySeq(sharedIdentAndAcc, 20)
	s.RecordAccountSeq(sharedIdentAndAcc, 30)
	require.NoError(t, flush(t, s))

	// Promoted (unflushed) state.
	s.RecordIdentitySeq(identPromoted, 7)
	s.RecordAccountSeq(acctBothPromoted, 18)
	require.NoError(t, s.SaveHosting(t.Context(), acctBothPromoted, atmossync.HostingState{Seq: 22, Active: true}))
	s.PromoteHosting(acctBothPromoted, 22)
	// RecordAccountSeq without PromoteHosting must still consult durable hostKey
	// so a higher durable legacy hosting seq (15) beats promotedAccount (9).
	s.RecordAccountSeq(acctPromotedOnly, 9)

	// Commit can remove promoted entries while the bulk read is in flight.
	raw.beforeRead = func() { require.NoError(t, flush(t, s)) }
	baselines, err := s.LoadReplayBaselines(
		t.Context(),
		[]atmos.DID{identDurable, identPromoted, identAbsent, identDurable, identAbsent, sharedIdentAndAcc},
		[]atmos.DID{acctDurable, acctLegacyHost, acctBothPromoted, acctPromotedOnly, acctAbsent, acctDurable, sharedIdentAndAcc},
	)
	require.NoError(t, err)
	require.Equal(t, map[atmos.DID]int64{
		identDurable:      5,
		identPromoted:     7,
		identAbsent:       0,
		sharedIdentAndAcc: 20,
	}, baselines.Identity)
	require.Equal(t, map[atmos.DID]int64{
		acctDurable:       10,
		acctLegacyHost:    12,
		acctBothPromoted:  22,
		acctPromotedOnly:  15,
		acctAbsent:        0,
		sharedIdentAndAcc: 30,
	}, baselines.Account)
	require.Equal(t, 1, raw.getManyCnt, "all missing identity, account, and hosting keys share one GetMany")
	require.Equal(t, [][]byte{
		identKey(identDurable),
		identKey(identAbsent),
		identKey(sharedIdentAndAcc),
		acctKey(acctDurable), hostKey(acctDurable),
		acctKey(acctLegacyHost), hostKey(acctLegacyHost),
		hostKey(acctPromotedOnly),
		acctKey(acctAbsent), hostKey(acctAbsent),
		acctKey(sharedIdentAndAcc), hostKey(sharedIdentAndAcc),
	}, raw.keys)
	require.Zero(t, raw.takeGets())

	// All-promoted batches need no metadata call.
	raw.keys, raw.getManyCnt, raw.beforeRead = nil, 0, nil
	s.RecordIdentitySeq(identPromoted, 8)
	s.RecordAccountSeq(acctBothPromoted, 25)
	require.NoError(t, s.SaveHosting(t.Context(), acctBothPromoted, atmossync.HostingState{Seq: 24, Active: true}))
	s.PromoteHosting(acctBothPromoted, 24)
	baselines, err = s.LoadReplayBaselines(
		t.Context(),
		[]atmos.DID{identPromoted, identPromoted},
		[]atmos.DID{acctBothPromoted, acctBothPromoted},
	)
	require.NoError(t, err)
	require.Equal(t, int64(8), baselines.Identity[identPromoted])
	require.Equal(t, int64(25), baselines.Account[acctBothPromoted])
	require.Zero(t, raw.getManyCnt, "all-promoted batches need no metadata call")

	// Empty inputs need no metadata call.
	baselines, err = s.LoadReplayBaselines(t.Context(), nil, nil)
	require.NoError(t, err)
	require.Empty(t, baselines.Identity)
	require.Empty(t, baselines.Account)
	require.Zero(t, raw.getManyCnt)

	// Delete clears both durable and in-memory baselines.
	require.NoError(t, s.Delete(t.Context(), identDurable))
	require.NoError(t, s.Delete(t.Context(), acctLegacyHost))
	baselines, err = s.LoadReplayBaselines(t.Context(), []atmos.DID{identDurable}, []atmos.DID{acctLegacyHost})
	require.NoError(t, err)
	require.Zero(t, baselines.Identity[identDurable], "batch baselines do not survive state deletion")
	require.Zero(t, baselines.Account[acctLegacyHost], "account/hosting baselines do not survive state deletion")
}

func TestStateStore_LoadReplayBaselinesErrors(t *testing.T) {
	t.Parallel()
	raw := &replayBatchStore{countingStore: &countingStore{Store: newTestStore(t)}}
	s := New(raw)

	const (
		didErr      atmos.DID = "did:plc:err"
		didIdentBad atmos.DID = "did:plc:corrupt-ident"
		didAcctBad  atmos.DID = "did:plc:corrupt-acct"
		didHostBad  atmos.DID = "did:plc:corrupt-host"
	)

	raw.err = errors.New("read failed")
	_, err := s.LoadReplayBaselines(t.Context(), []atmos.DID{didErr}, nil)
	require.ErrorIs(t, err, raw.err)
	raw.err = nil

	raw.shortReply = true
	_, err = s.LoadReplayBaselines(t.Context(), []atmos.DID{didErr}, nil)
	require.ErrorContains(t, err, "got 0 values for 1 keys")
	raw.shortReply = false

	b := raw.NewBatch()
	b.Set(identKey(didIdentBad), []byte{255})
	b.Set(acctKey(didAcctBad), []byte{255})
	b.Set(hostKey(didHostBad), []byte{255})
	require.NoError(t, b.Commit(t.Context()))

	_, err = s.LoadReplayBaselines(t.Context(), []atmos.DID{didIdentBad}, nil)
	require.ErrorContains(t, err, string(didIdentBad))
	require.NotErrorIs(t, err, metastore.ErrNotFound)

	_, err = s.LoadReplayBaselines(t.Context(), nil, []atmos.DID{didAcctBad})
	require.ErrorContains(t, err, string(didAcctBad))
	require.NotErrorIs(t, err, metastore.ErrNotFound)

	_, err = s.LoadReplayBaselines(t.Context(), nil, []atmos.DID{didHostBad})
	require.ErrorContains(t, err, string(didHostBad))
	require.NotErrorIs(t, err, metastore.ErrNotFound)
}
