package pgstore_test

import (
	"context"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgtest"
	"github.com/jcalabro/atmos/streaming"
	"github.com/stretchr/testify/require"
)

// TestLease_DecoupledStateMachineProperty exercises randomized sequences of
// Acquire, Renew (with and without an open fenced transaction holding the
// archive row lock), Release, older-binary archive renewals/takeovers, and
// FenceBump checks against real PostgreSQL, verifying strict epoch
// monotonicity, single-holder exclusivity, and zero Renew blocking on archive.
func TestLease_DecoupledStateMachineProperty(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := pgtest.Open(t, nil)

	leases := []*pgstore.Lease{s.NewLease(), s.NewLease(), s.NewLease()}
	rng := rand.New(rand.NewPCG(0x1ea5, 0x2026))

	var (
		holderIdx    = -1 // -1 means none, -2 means simulated legacy binary on archive
		modelEpoch   uint64
		openArchiveT catalog.Tx
	)
	closeArchiveTx := func() {
		if openArchiveT != nil {
			_ = openArchiveT.Rollback(context.Background())
			openArchiveT = nil
		}
	}
	defer closeArchiveTx()

	for step := range 45 {
		switch rng.IntN(6) {
		case 0: // Acquire by a random contender
			idx := rng.IntN(len(leases))
			// Never hold our own archive tx while expecting Acquire to succeed,
			// since Acquire drains in-flight archive writers when taking over.
			if holderIdx == -1 {
				closeArchiveTx()
			}
			acqCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
			err := leases[idx].Acquire(acqCtx, 5*time.Second)
			cancel()
			if holderIdx != -1 {
				require.ErrorIs(t, err, streaming.ErrLockHeld, "step %d: live lease must not be stolen", step)
			} else {
				require.NoError(t, err, "step %d", step)
				require.Greater(t, leases[idx].Epoch(), modelEpoch, "step %d: epoch must strictly increase", step)
				modelEpoch = leases[idx].Epoch()
				holderIdx = idx
			}

		case 1: // Renew by current or non-holder (must NEVER block on openArchiveT)
			idx := rng.IntN(len(leases))
			renewCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
			err := leases[idx].Renew(renewCtx, 5*time.Second)
			cancel()
			if idx == holderIdx {
				require.NoError(t, err, "step %d: active holder Renew must succeed even with archive locked=%t", step, openArchiveT != nil)
			} else {
				require.ErrorIs(t, err, streaming.ErrNotHolder, "step %d", step)
			}

		case 2: // Hold or release an open fenced transaction locking archive (id=1)
			if openArchiveT != nil {
				closeArchiveTx()
			} else if holderIdx >= 0 {
				openArchiveT = setMeta(t, s, leases[holderIdx].Epoch(), "k", "v")
			}

		case 3: // Release by current or non-holder (must NEVER block on openArchiveT)
			idx := rng.IntN(len(leases))
			relCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
			err := leases[idx].Release(relCtx)
			cancel()
			if idx == holderIdx {
				require.NoError(t, err, "step %d", step)
				holderIdx = -1
			} else {
				require.ErrorIs(t, err, streaming.ErrNotHolder, "step %d", step)
			}

		case 4: // Simulate older binary taking archive directly when free
			if holderIdx != -1 {
				continue
			}
			closeArchiveTx()
			modelEpoch++
			oldHolder := s.NewLease().Holder()
			_, err := s.Pool().Exec(ctx,
				`UPDATE archive SET writer_epoch = $1, holder_id = $2, lease_expires_at = now() + interval '1 minute' WHERE id = 1`,
				modelEpoch, oldHolder)
			require.NoError(t, err)
			holderIdx = -2

		case 5: // Expire simulated legacy holder on archive
			if holderIdx != -2 {
				continue
			}
			_, err := s.Pool().Exec(ctx, `UPDATE archive SET lease_expires_at = now() - interval '1 second' WHERE id = 1`)
			require.NoError(t, err)
			holderIdx = -1
		}
	}
}
