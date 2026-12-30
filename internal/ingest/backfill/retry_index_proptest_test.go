package backfill

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/jcalabro/atmos"
	atmosrepo "github.com/jcalabro/atmos/repo"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/stretchr/testify/require"
)

// TestFailedRetryIndex_StateMachineRefinement drives randomized lifecycle
// operations (discover, discoverForRetry, complete, batcher-complete, fail,
// unavailable, retry failure, defer, active flip, stale-key injection, legacy
// marker drop, and scanDue) and asserts exact index conservation and scan
// equivalence against an independent brute-force map model at every step.
func TestFailedRetryIndex_StateMachineRefinement(t *testing.T) {
	t.Parallel()
	type modelRow struct {
		status        Status
		active        bool
		nextAttemptAt time.Time
	}

	dids := make([]atmos.DID, 12)
	for i := range dids {
		dids[i] = atmos.DID(fmt.Sprintf("did:plc:prop%02d", i))
	}
	hosts := []string{"pds-a.example", "pds-b.example"}

	readIndexKeys := func(t *testing.T, db metastore.Store) []atmos.DID {
		t.Helper()
		prefix := []byte(failedRetryKeyPrefix)
		it, err := db.NewIter(t.Context(), prefix, metastore.PrefixUpperBound(prefix))
		require.NoError(t, err)
		defer func() { _ = it.Close() }()
		var out []atmos.DID
		for it.Next() {
			out = append(out, atmos.DID(strings.TrimPrefix(string(it.Key()), failedRetryKeyPrefix)))
		}
		require.NoError(t, it.Err())
		return out
	}

	for seed := range uint64(30) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			rng := rand.New(rand.NewPCG(seed, 0x1ade))
			st := newTestStore(t)
			model := map[atmos.DID]modelRow{}
			baseNow := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
			stalePlanted := false
			indexReady := true

			var trace []string
			checkIndexInvariant := func(step int) {
				t.Helper()
				if !indexReady || stalePlanted {
					return
				}
				var want []atmos.DID
				for did, r := range model {
					if r.status == StatusFailed {
						want = append(want, did)
					}
				}
				slices.SortFunc(want, func(a, b atmos.DID) int { return cmp.Compare(string(a), string(b)) })
				got := readIndexKeys(t, st.db)
				require.Equal(t, want, got, "step %d: retry/failed/* must equal failed DIDs\ntrace:\n%s", step, strings.Join(trace, "\n"))
			}

			for step := range 35 {
				did := dids[rng.IntN(len(dids))]
				host := hosts[rng.IntN(len(hosts))]
				cur, exists := model[did]
				op := rng.IntN(11)
				trace = append(trace, fmt.Sprintf("step %d: op=%d did=%s exists=%t cur=%+v", step, op, did, exists, cur))

				switch op {
				case 0: // OnDiscover (bootstrap: only when unseen)
					if exists {
						continue
					}
					active := rng.IntN(4) != 0
					require.NoError(t, st.onDiscover(ctx, host, atmossync.ListReposEntry{DID: did, Active: active}))
					model[did] = modelRow{status: StatusNotStarted, active: active}

				case 1: // OnDiscoverForRetry (merge discovery: only when unseen)
					if exists {
						continue
					}
					active := rng.IntN(4) != 0
					require.NoError(t, st.OnDiscoverForRetry(ctx, host, []atmossync.ListReposEntry{{DID: did, Active: active}}))
					model[did] = modelRow{status: StatusFailed, active: active}

				case 2: // OnFail (transient)
					if !exists {
						continue
					}
					require.NoError(t, st.OnFail(ctx, did, host, errors.New("502"), 1))
					cur.status = StatusFailed
					cur.nextAttemptAt = time.Time{}
					model[did] = cur

				case 3: // OnFail (unavailable)
					if !exists {
						continue
					}
					require.NoError(t, st.OnFail(ctx, did, host, &xrpc.Error{StatusCode: 400, Name: "RepoDeactivated"}, 1))
					cur.status = StatusUnavailable
					cur.nextAttemptAt = time.Time{}
					model[did] = cur

				case 4: // OnComplete
					if !exists {
						continue
					}
					require.NoError(t, st.OnComplete(ctx, did, host, &atmosrepo.Commit{Rev: fmt.Sprintf("rev%d", step)}))
					cur.status = StatusComplete
					cur.nextAttemptAt = time.Time{}
					model[did] = cur

				case 5: // RecordRetryFailure with future or past NextAttemptAt
					if !exists || cur.status != StatusFailed {
						continue
					}
					nextAt := baseNow.Add(time.Duration(rng.IntN(5)-2) * time.Hour)
					require.NoError(t, st.RecordRetryFailure(ctx, did, host, errors.New("retry err"), nextAt))
					cur.status = StatusFailed
					cur.nextAttemptAt = nextAt
					model[did] = cur

				case 6: // deferRetryAttempts
					if !exists || cur.status != StatusFailed {
						continue
					}
					nextAt := baseNow.Add(time.Duration(rng.IntN(4)) * time.Hour)
					require.NoError(t, st.deferRetryAttempts(ctx, []retryDeferral{{did: did, next: nextAt}}))
					if cur.nextAttemptAt.IsZero() || !cur.nextAttemptAt.After(nextAt) {
						cur.nextAttemptAt = nextAt
					}
					model[did] = cur

				case 7: // Active flip
					if !exists {
						continue
					}
					active := !cur.active
					require.NoError(t, st.updateRepoActive(did, active))
					cur.active = active
					model[did] = cur

				case 8: // Plant a stale retry/failed/<did> for a non-failed or absent DID
					if exists && cur.status == StatusFailed {
						continue
					}
					require.NoError(t, st.db.Set(ctx, failedRetryKey(did), failedRetryIndexValue))
					stalePlanted = true

				case 9: // Simulate legacy archive (drop marker and index)
					require.NoError(t, st.db.Delete(ctx, []byte(failedRetryIndexReadyKey)))
					for _, k := range readIndexKeys(t, st.db) {
						require.NoError(t, st.db.Delete(ctx, failedRetryKey(k)))
					}
					indexReady = false
					stalePlanted = false

				case 10: // scanDue at a random timestamp and check exact equivalence with model
					scanNow := baseNow.Add(time.Duration(rng.IntN(5)-1) * time.Hour)
					rec := &recordingIterStore{Store: st.db}
					r := &retryRunner{cfg: RetryConfig{Store: st.db, ScanStore: rec}, store: st}
					var got []atmos.DID
					require.NoError(t, r.scanDue(ctx, scanNow, func(c retryCandidate) error {
						got = append(got, c.DID)
						return nil
					}))
					slices.SortFunc(got, func(a, b atmos.DID) int { return cmp.Compare(string(a), string(b)) })

					if indexReady {
						require.Equal(t, []string{failedRetryKeyPrefix}, rec.prefixes, "step %d", step)
					} else {
						require.Equal(t, []string{repoKeyPrefix}, rec.prefixes, "step %d", step)
					}

					var want []atmos.DID
					for d, row := range model {
						if row.status == StatusFailed && row.active &&
							(row.nextAttemptAt.IsZero() || !row.nextAttemptAt.After(scanNow)) {
							want = append(want, d)
						}
					}
					slices.SortFunc(want, func(a, b atmos.DID) int { return cmp.Compare(string(a), string(b)) })
					require.Equal(t, want, got, "step %d: scanDue mismatch at %s", step, scanNow)

					// scanDueIndexed prunes stale keys; scanDueFull is strictly additive
					// (never DeleteRange) so concurrent OnFail writes cannot be lost,
					// and any pre-existing stale key is pruned on the next indexed pass.
					if indexReady {
						stalePlanted = false
					}
					indexReady = true
				}

				checkIndexInvariant(step)
			}
		})
	}
}
