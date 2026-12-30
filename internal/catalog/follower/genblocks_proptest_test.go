package follower

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/stretchr/testify/require"
)

// TestGenBlockCache_LRUAndRefCountConservation verifies that genBlockCache's
// bounded LRU eviction and reference-counted ObjectRow index match a naive
// reference model across randomized puts, overwrites, shared objects across
// generations (compaction reuse), hits, and capacity cliffs.
func TestGenBlockCache_LRUAndRefCountConservation(t *testing.T) {
	t.Parallel()
	for _, capSize := range []int{1, 2, 4, 8} {
		t.Run(fmt.Sprintf("cap=%d", capSize), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(uint64(capSize), 0x9e1b))
			c := newGenBlockCache(capSize)

			// Reference model: ordered slice from MRU (0) to LRU (len-1).
			type modelEntry struct {
				genID uint64
				data  *genBlockData
			}
			var model []modelEntry

			checkInvariants := func(step int) {
				t.Helper()
				require.LessOrEqual(t, c.ll.Len(), capSize, "step %d", step)
				require.Equal(t, len(model), c.ll.Len(), "step %d", step)
				require.Equal(t, len(model), len(c.entries), "step %d", step)

				wantObjs := map[uint64]catalog.ObjectRow{}
				for _, e := range model {
					el, ok := c.entries[e.genID]
					require.True(t, ok, "step %d: missing gen %d", step, e.genID)
					require.Equal(t, e.data, genEntryOf(el).data)
					maps.Copy(wantObjs, e.data.objects)
				}
				require.Equal(t, wantObjs, c.objects, "step %d: ref-counted object index drifted", step)
				for id := range uint64(20) {
					want, wantOK := wantObjs[id]
					got, gotOK := c.object(id)
					require.Equal(t, wantOK, gotOK, "step %d obj %d", step, id)
					if wantOK {
						require.Equal(t, want, got, "step %d obj %d", step, id)
					}
				}
			}

			for step := range 150 {
				genID := uint64(1 + rng.IntN(capSize*2+2))
				switch rng.IntN(3) {
				case 0: // put (including overwrites and shared object IDs)
					nBlocks := 1 + rng.IntN(4)
					bd := &genBlockData{
						blockIDs:  make([]uint64, nBlocks),
						blockLens: make([]int64, nBlocks),
						objects:   make(map[uint64]catalog.ObjectRow, nBlocks),
					}
					for i := range nBlocks {
						// Small ID space forces cross-generation object sharing.
						oid := uint64(1 + rng.IntN(12))
						bd.blockIDs[i] = oid
						bd.blockLens[i] = int64(100 + oid)
						bd.objects[oid] = catalog.ObjectRow{ID: oid, Length: int64(100 + oid), SHA256: [32]byte{byte(oid)}}
					}
					c.put(genID, bd)

					// Update reference LRU.
					idx := -1
					for i, e := range model {
						if e.genID == genID {
							idx = i
							break
						}
					}
					if idx >= 0 {
						model = append(model[:idx], model[idx+1:]...)
					}
					model = append([]modelEntry{{genID: genID, data: bd}}, model...)
					if len(model) > capSize {
						model = model[:capSize]
					}

				case 1: // get (touches MRU on hit)
					got, ok := c.get(genID)
					idx := -1
					for i, e := range model {
						if e.genID == genID {
							idx = i
							break
						}
					}
					if idx < 0 {
						require.False(t, ok)
					} else {
						require.True(t, ok)
						require.Equal(t, model[idx].data, got)
						hit := model[idx]
						model = append(model[:idx], model[idx+1:]...)
						model = append([]modelEntry{hit}, model...)
					}

				case 2: // getOrLoad with transient error must not pollute cache
					_, _ = c.getOrLoad(t.Context(), uint64(1000+step), func(context.Context) (*genBlockData, error) {
						return nil, errors.New("transient timeout")
					})
				}
				checkInvariants(step)
			}
		})
	}
}

// TestGenBlockCache_SingleFlightAndLeaderCancelRetry verifies that concurrent
// callers share one DB load, and that if the leader caller's context cancels,
// a surviving waiter retries and succeeds cleanly.
func TestGenBlockCache_SingleFlightAndLeaderCancelRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c := newGenBlockCache(4)

		// 1. Concurrent callers for the same generation execute load exactly once.
		const callers = 12
		var calls atomic.Int64
		gate := make(chan struct{})
		want := &genBlockData{
			blockIDs:  []uint64{42},
			blockLens: []int64{10},
			objects:   map[uint64]catalog.ObjectRow{42: {ID: 42, Length: 10}},
		}
		type result struct {
			data *genBlockData
			err  error
		}
		results := make([]result, callers)
		var wg sync.WaitGroup
		for i := range callers {
			wg.Go(func() {
				got, err := c.getOrLoad(t.Context(), 7, func(context.Context) (*genBlockData, error) {
					calls.Add(1)
					<-gate
					return want, nil
				})
				results[i] = result{data: got, err: err}
			})
		}
		// Block until 1 caller is parked on <-gate and all 11 others are parked
		// on the in-flight call's <-done channel.
		synctest.Wait()
		require.Equal(t, int64(1), calls.Load())
		close(gate)
		wg.Wait()
		require.Equal(t, int64(1), calls.Load())
		for i, r := range results {
			require.NoError(t, r.err, "caller %d", i)
			require.Equal(t, want, r.data, "caller %d", i)
		}

		// 2. Leader caller cancels while a waiter is parked on c.inflight[8];
		//    the surviving waiter must loop around and retry cleanly.
		leaderCtx, cancelLeader := context.WithCancel(t.Context())
		var attempt atomic.Int64
		var waiterWG sync.WaitGroup
		var leaderErr, waiterErr error
		var waiterGot *genBlockData

		waiterWG.Go(func() {
			_, leaderErr = c.getOrLoad(leaderCtx, 8, func(ctx context.Context) (*genBlockData, error) {
				attempt.Add(1)
				<-ctx.Done()
				return nil, fmt.Errorf("wrapped: %w", ctx.Err())
			})
		})
		// Ensure leader has installed c.inflight[8] and parked on <-ctx.Done().
		synctest.Wait()
		require.Equal(t, int64(1), attempt.Load())

		waiterWG.Go(func() {
			waiterGot, waiterErr = c.getOrLoad(t.Context(), 8, func(context.Context) (*genBlockData, error) {
				attempt.Add(1)
				return want, nil
			})
		})
		// Ensure waiter is durably parked on <-call.done BEFORE cancelling leader.
		synctest.Wait()
		require.Equal(t, int64(1), attempt.Load())

		cancelLeader()
		waiterWG.Wait()
		require.ErrorIs(t, leaderErr, context.Canceled)
		require.NoError(t, waiterErr)
		require.Equal(t, want, waiterGot)
		require.Equal(t, int64(2), attempt.Load())
	})
}
