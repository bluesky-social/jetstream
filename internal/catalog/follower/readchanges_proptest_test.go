package follower_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"testing"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/catalog/follower"
	"github.com/bluesky-social/jetstream/internal/lifecycle"
	"github.com/stretchr/testify/require"
)

type faultReadChangesDB struct {
	catalog.DB
	mode           atomic.Int32 // 0=ok, 1=DeadlineExceeded, 2=ErrQueryTimeout, 3=other error
	beginReadCalls atomic.Int64
	readTxHasBound atomic.Bool
	genBlockCalls  atomic.Int64
}

func (d *faultReadChangesDB) ReadChanges(ctx context.Context, q catalog.ChangesQuery) (catalog.Changes, error) {
	switch d.mode.Load() {
	case 1:
		return catalog.Changes{}, context.DeadlineExceeded
	case 2:
		return catalog.Changes{}, catalog.ErrQueryTimeout
	case 3:
		return catalog.Changes{}, errors.New("connection refused")
	default:
		return d.DB.ReadChanges(ctx, q)
	}
}

func (d *faultReadChangesDB) BeginRead(ctx context.Context) (catalog.ReadTx, error) {
	d.beginReadCalls.Add(1)
	if _, ok := ctx.Deadline(); ok {
		d.readTxHasBound.Store(true)
	}
	rtx, err := d.DB.BeginRead(ctx)
	if err != nil {
		return nil, err
	}
	return &lazyCountReadTx{ReadTx: rtx, genBlockCalls: &d.genBlockCalls}, nil
}

type lazyCountReadTx struct {
	catalog.ReadTx
	genBlockCalls *atomic.Int64
}

func (r *lazyCountReadTx) GenerationBlocks(ctx context.Context, ids []uint64) ([]catalog.GenerationBlockRow, error) {
	r.genBlockCalls.Add(1)
	return r.ReadTx.GenerationBlocks(ctx, ids)
}

// TestFollower_ReadChangesTimeoutFallbackAndLazyBlocksProperty verifies that:
//   - client-side DeadlineExceeded and server-side ErrQueryTimeout (57014)
//     fall back to a client-bounded chunked readTx instead of livelocking;
//   - non-timeout errors and canceled caller contexts do NOT fall back;
//   - incremental seals never eagerly query generation_blocks, and every
//     sealed block still decodes faithfully on demand via genBlockCache.
func TestFollower_ReadChangesTimeoutFallbackAndLazyBlocksProperty(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.setPhase(lifecycle.PhaseSteadyState)
	r.commitHot(2, false)

	fdb := &faultReadChangesDB{DB: r.db}
	f, err := follower.New(follower.Config{
		DB:              fdb,
		Blob:            r.blob,
		ArchiveID:       testArchiveID,
		ReadConcurrency: 4,
	})
	require.NoError(t, err)
	ctx := t.Context()

	// Cold start establishes mirror.
	require.NoError(t, f.Refresh(ctx))
	require.Equal(t, int64(1), fdb.beginReadCalls.Load())
	require.Zero(t, fdb.genBlockCalls.Load())

	rng := rand.New(rand.NewPCG(0x02f2, 0x2026))
	var totalEvents uint64 = 2

	for step := range 25 {
		// Mutate the catalog: hot batch, fold, or seal.
		switch rng.IntN(3) {
		case 0:
			r.commitHot(2, rng.IntN(2) == 0)
			totalEvents += 2
		case 1:
			r.commitHot(2, false)
			totalEvents += 2
			r.fold(1)
		case 2:
			// Refresh after commit+fold so the readable log already holds the
			// events before seal (steady-state behavior); the seal tick itself
			// then exercises lazy sealed-generation handling with 0 eager
			// generation_blocks reads.
			r.commitHot(2, false)
			totalEvents += 2
			r.fold(1)
			fdb.mode.Store(0)
			require.NoError(t, f.Refresh(ctx), "step %d pre-seal refresh", step)
			r.seal()
		}

		mode := int32(rng.IntN(4))
		fdb.mode.Store(mode)
		fdb.readTxHasBound.Store(false)
		beforeReads := fdb.beginReadCalls.Load()
		wantTip := totalEvents + 1

		err := f.Refresh(ctx)
		switch mode {
		case 0: // Normal ReadChanges succeeds without readTx
			require.NoError(t, err, "step %d", step)
			require.Equal(t, beforeReads, fdb.beginReadCalls.Load(), "step %d: normal tick must not use readTx", step)
			require.Equal(t, wantTip, f.Snapshot().TipSeq(catalog.Main), "step %d", step)
		case 1, 2: // Timeout falls back to bounded readTx and advances mirror
			require.NoError(t, err, "step %d mode %d: timeout must fall back to readTx", step, mode)
			require.Equal(t, beforeReads+1, fdb.beginReadCalls.Load(), "step %d", step)
			require.True(t, fdb.readTxHasBound.Load(), "step %d: fallback readTx must have a client deadline", step)
			require.Equal(t, wantTip, f.Snapshot().TipSeq(catalog.Main), "step %d", step)
		case 3: // Non-timeout error does NOT fall back
			require.Error(t, err, "step %d", step)
			require.Equal(t, beforeReads, fdb.beginReadCalls.Load(), "step %d: non-timeout error must not fall back", step)
		}
		require.Zero(t, fdb.genBlockCalls.Load(), "step %d: incremental ticks must never eagerly query generation_blocks", step)
	}

	// Caller-canceled context must NOT fall back even when ReadChanges returns
	// DeadlineExceeded.
	r.commitHot(2, false)
	totalEvents += 2
	fdb.mode.Store(1)
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	beforeReads := fdb.beginReadCalls.Load()
	require.Error(t, f.Refresh(canceledCtx))
	require.Equal(t, beforeReads, fdb.beginReadCalls.Load(), "canceled caller ctx must not fall back")

	// Final normal refresh + verify every single committed seq decodes on demand.
	fdb.mode.Store(0)
	require.NoError(t, f.Refresh(ctx))
	require.Equal(t, totalEvents+1, f.Snapshot().TipSeq(catalog.Main))

	var decoded uint64
	for ref := range f.Snapshot().RefsFrom(catalog.Main, 1) {
		evs, err := catalog.DecodeRef(ctx, f, ref)
		require.NoError(t, err)
		for _, ev := range evs {
			decoded++
			require.Equal(t, decoded, ev.Seq)
		}
	}
	require.Equal(t, totalEvents, decoded)
}
