package catalog_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/stretchr/testify/require"
)

// TestLoadActiveSnapshot_RefinesLoadSnapshotFrames verifies over randomized
// multi-segment archives (sealed segments, active blocks, inline and pointer
// hot batches, and varying framesFrom cutoffs) that LoadActiveSnapshot matches
// LoadSnapshotFrames on all active/hot state while omitting sealed generations,
// generation_blocks, and sealed-only objects, and that CheckInvariants with
// ActiveOnly agrees with full CheckInvariants on active/hot mutations.
func TestLoadActiveSnapshot_RefinesLoadSnapshotFrames(t *testing.T) {
	t.Parallel()
	for seed := range uint64(30) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 0xac71))
			h := newHarness(t, fakeBackend)

			var nextSeq uint64 = 1
			var segIdx uint64
			sealedSegs := rng.IntN(4)
			for range sealedSegs {
				blocks := 1 + rng.IntN(3)
				var built []builtBlock
				for range blocks {
					n := uint64(1 + rng.IntN(4))
					lo, hi := nextSeq, nextSeq+n-1
					h.hot(lo, hi)
					built = append(built, h.fold(lo, hi))
					nextSeq += n
				}
				_, err := h.s.Seal(t.Context(), h.sealOf(segIdx, built))
				require.NoError(t, err)
				segIdx++
			}

			// Active blocks on the current segment.
			for range rng.IntN(4) {
				n := uint64(1 + rng.IntN(4))
				lo, hi := nextSeq, nextSeq+n-1
				h.hot(lo, hi)
				h.fold(lo, hi)
				nextSeq += n
			}

			// Trailing hot batches (mix of inline and pointer).
			for range rng.IntN(5) {
				n := uint64(1 + rng.IntN(4))
				lo, hi := nextSeq, nextSeq+n-1
				if rng.IntN(2) == 0 {
					h.hot(lo, hi)
				} else {
					ref := h.object(fmt.Appendf(nil, "ptr-%d-%d", lo, hi))
					_, err := h.s.CommitHotBatch(t.Context(), catalog.HotBatch{FirstSeq: lo, LastSeq: hi, Object: ref})
					require.NoError(t, err)
				}
				nextSeq += n
			}

			framesFromCutoffs := []uint64{0, 1, nextSeq / 2, nextSeq, ^uint64(0)}
			for _, framesFrom := range framesFromCutoffs {
				rtx, err := h.db.BeginRead(t.Context())
				require.NoError(t, err)
				full, err := catalog.LoadSnapshotFrames(t.Context(), rtx, framesFrom)
				require.NoError(t, err)
				active, err := catalog.LoadActiveSnapshot(t.Context(), rtx, framesFrom)
				require.NoError(t, err)
				require.NoError(t, rtx.Close(t.Context()))

				require.Equal(t, full.Archive, active.Archive)
				require.Equal(t, full.Segments, active.Segments)
				require.Equal(t, full.ActiveBlocks, active.ActiveBlocks)
				require.Equal(t, full.HotBatches, active.HotBatches)
				require.Equal(t, full.Meta, active.Meta)
				require.Empty(t, active.Generations)
				require.Empty(t, active.GenerationBlocks)

				// Active snapshot loads strictly the objects referenced by active blocks
				// and pointer hot batches.
				wantObjs := map[uint64]catalog.ObjectRow{}
				for _, b := range full.ActiveBlocks {
					wantObjs[b.ObjectID] = full.Objects[b.ObjectID]
				}
				for _, hb := range full.HotBatches {
					if hb.ObjectID != 0 {
						wantObjs[hb.ObjectID] = full.Objects[hb.ObjectID]
					}
				}
				require.Equal(t, wantObjs, active.Objects)

				// Both snapshots satisfy their respective invariant checks.
				require.NoError(t, catalog.CheckInvariants(full, catalog.InvariantOptions{}))
				require.NoError(t, catalog.CheckInvariants(active, catalog.InvariantOptions{ActiveOnly: true}))

				// Active-side mutations are caught identically by both.
				if len(active.HotBatches) > 0 {
					badFull := clone(full)
					badActive := clone(active)
					badFull.Meta[catalog.MainSeqKey] = catalog.EncodeSeq(nextSeq + 1)
					badActive.Meta[catalog.MainSeqKey] = catalog.EncodeSeq(nextSeq + 1)
					require.Error(t, catalog.CheckInvariants(badFull, catalog.InvariantOptions{}))
					require.Error(t, catalog.CheckInvariants(badActive, catalog.InvariantOptions{ActiveOnly: true}))
				}
				if len(active.ActiveBlocks) > 0 {
					badFull := clone(full)
					badActive := clone(active)
					badFull.ActiveBlocks[0].Ordinal++
					badActive.ActiveBlocks[0].Ordinal++
					require.Error(t, catalog.CheckInvariants(badFull, catalog.InvariantOptions{}))
					require.Error(t, catalog.CheckInvariants(badActive, catalog.InvariantOptions{ActiveOnly: true}))
				}
				if len(active.Segments) > 1 {
					// Sealed segment with zero GenerationID is rejected in both modes.
					badFull := clone(full)
					badActive := clone(active)
					badFull.Segments[0].GenerationID = 0
					badActive.Segments[0].GenerationID = 0
					require.Error(t, catalog.CheckInvariants(badFull, catalog.InvariantOptions{}))
					require.Error(t, catalog.CheckInvariants(badActive, catalog.InvariantOptions{ActiveOnly: true}))
				}
				// Sanity: slices stay deterministic in ID order.
				require.True(t, slices.IsSorted(active.ReferencedObjects()))
			}
		})
	}
}
