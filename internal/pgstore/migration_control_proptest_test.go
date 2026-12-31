package pgstore_test

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgtest"
	"github.com/stretchr/testify/require"
)

// TestEnsureMigrationControl_ConcurrentStormProperty races many independent
// Store pools against fresh databases to prove advisory-lock serialization
// prevents PostgreSQL's pg_type unique-violation (23505) on concurrent
// CREATE TABLE IF NOT EXISTS.
func TestEnsureMigrationControl_ConcurrentStormProperty(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	for trial := range 3 {
		t.Run(fmt.Sprintf("trial=%d", trial), func(t *testing.T) {
			t.Parallel()
			_, u := pgtest.Open(t, nil)
			const workers = 12
			stores := make([]*pgstore.Store, workers)
			for i := range workers {
				stores[i] = pgtest.OpenURL(t, u, nil)
			}

			start := make(chan struct{})
			errs := make([]error, workers)
			var wg sync.WaitGroup
			for i := range workers {
				wg.Go(func() {
					<-start
					errs[i] = stores[i].EnsureMigrationControl(ctx)
				})
			}
			close(start)
			wg.Wait()

			for i, err := range errs {
				require.NoError(t, err, "worker %d failed concurrent EnsureMigrationControl", i)
			}
			// Second call hits atomic fast path cleanly.
			for i, st := range stores {
				require.NoError(t, st.EnsureMigrationControl(ctx), "worker %d fast-path call", i)
			}
		})
	}
}

// TestMigrationControl_ReadOnlyStatusAndStateMachineProperty checks that a
// read-only role can call MigrationStatus before and after DDL without ever
// running DDL, and verifies randomized request/status operations against a
// reference state-machine model.
func TestMigrationControl_ReadOnlyStatusAndStateMachineProperty(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	leaderDB, u := pgtest.Open(t, nil)
	reader := pgtest.OpenURL(t, pgtest.ReaderURL(t, u), nil)

	// Before migration control tables exist, reader sees absent without DDL.
	doc, at, ok, err := reader.MigrationStatus(ctx)
	require.NoError(t, err)
	require.False(t, ok)
	require.Nil(t, doc)
	require.True(t, at.IsZero())

	var exists bool
	require.NoError(t, leaderDB.Pool().QueryRow(ctx,
		`SELECT to_regclass('migration_status') IS NOT NULL OR to_regclass('migration_requests') IS NOT NULL`).Scan(&exists))
	require.False(t, exists, "MigrationStatus must not create control tables")

	// Now create control tables as leader and run a randomized state machine.
	require.NoError(t, leaderDB.EnsureMigrationControl(ctx))

	type reqModel struct {
		id      int64
		action  string
		claimed bool
		acked   bool
		result  string
	}
	var (
		reqs      []*reqModel
		wantDoc   []byte
		wantHasSt bool
	)
	rng := rand.New(rand.NewPCG(0xc3c3, 0x2026))
	actions := []string{"handoff", "abort"}

	for step := range 50 {
		switch rng.IntN(6) {
		case 0: // Request
			act := actions[rng.IntN(len(actions))]
			id, err := leaderDB.RequestMigration(ctx, act)
			require.NoError(t, err, "step %d", step)
			reqs = append(reqs, &reqModel{id: id, action: act})

		case 1: // Claim oldest unclaimed+unacked
			got, ok, err := leaderDB.ClaimMigrationRequest(ctx)
			require.NoError(t, err, "step %d", step)
			var want *reqModel
			for _, r := range reqs {
				if !r.claimed && !r.acked {
					want = r
					break
				}
			}
			if want == nil {
				require.False(t, ok, "step %d", step)
			} else {
				require.True(t, ok, "step %d", step)
				require.Equal(t, want.id, got.ID, "step %d", step)
				require.Equal(t, want.action, got.Action, "step %d", step)
				want.claimed = true
			}

		case 2: // Withdraw random existing request
			if len(reqs) == 0 {
				continue
			}
			r := reqs[rng.IntN(len(reqs))]
			res := fmt.Sprintf("withdrawn-%d", step)
			did, err := leaderDB.WithdrawMigrationRequest(ctx, r.id, res)
			require.NoError(t, err, "step %d", step)
			if !r.claimed && !r.acked {
				require.True(t, did, "step %d", step)
				r.acked, r.result = true, res
			} else {
				require.False(t, did, "step %d", step)
			}

		case 3: // Ack random existing request
			if len(reqs) == 0 {
				continue
			}
			r := reqs[rng.IntN(len(reqs))]
			res := fmt.Sprintf("ack-%d", step)
			require.NoError(t, leaderDB.AckMigrationRequest(ctx, r.id, res), "step %d", step)
			if !r.acked {
				r.acked, r.result = true, res
			}
			got, err := leaderDB.MigrationRequestByID(ctx, r.id)
			require.NoError(t, err, "step %d", step)
			require.Equal(t, r.result, got.Result, "step %d", step)
			require.Equal(t, r.acked, !got.AckedAt.IsZero(), "step %d", step)

		case 4: // Abandon all unacked
			res := fmt.Sprintf("abandoned-%d", step)
			require.NoError(t, leaderDB.AbandonMigrationRequests(ctx, res), "step %d", step)
			for _, r := range reqs {
				if !r.acked {
					r.acked, r.result = true, res
				}
			}

		case 5: // Publish status and read back as read-only role
			wantDoc = fmt.Appendf(nil, `{"step":%d}`, step)
			wantHasSt = true
			require.NoError(t, leaderDB.SetMigrationStatus(ctx, wantDoc), "step %d", step)
		}

		// Read-only role always observes the exact latest status document.
		gotDoc, gotAt, gotOK, err := reader.MigrationStatus(ctx)
		require.NoError(t, err, "step %d", step)
		require.Equal(t, wantHasSt, gotOK, "step %d", step)
		if wantHasSt {
			require.Equal(t, wantDoc, gotDoc, "step %d", step)
			require.False(t, gotAt.IsZero(), "step %d", step)
		}
	}
}
