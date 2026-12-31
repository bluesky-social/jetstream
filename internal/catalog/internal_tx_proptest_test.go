package catalog_test

import (
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/stretchr/testify/require"
)

// TestSession_InternalTxNoRevBumpOrNotifyProperty interleaves follower-visible
// transactions (CommitMeta, inline CommitHotBatches, CommitBlock) with
// internal TxObjects/TxGC transactions (BeginUploads, MarkAvailable, GCMark,
// GCClaim, GCForget) and stale-epoch attempts across both storagefake and
// PostgreSQL, proving that:
//   - only follower-visible writes advance catalog_revision and emit NOTIFY;
//   - TxGC and TxObjects hold the fence lock, reject stale epochs, and never
//     bump catalog_revision or wake followers;
//   - interleaved internal writes never invalidate FenceBumpAt's s.rev.
func TestSession_InternalTxNoRevBumpOrNotifyProperty(t *testing.T) {
	t.Parallel()
	eachBackend(t, func(t *testing.T, be backend) {
		h := newHarness(t, be)
		ctx := t.Context()

		listener, ok := h.db.DB.(catalog.Listener)
		require.True(t, ok, "backend must implement catalog.Listener")
		notes, err := listener.Listen(ctx)
		require.NoError(t, err)

		curRev := func() uint64 {
			t.Helper()
			snap, err := h.snapshot()
			require.NoError(t, err)
			return snap.Archive.CatalogRevision
		}

		drainNotify := func(wantRev uint64) {
			t.Helper()
			require.Eventually(t, func() bool {
				for {
					select {
					case rev := <-notes:
						if rev == wantRev {
							return true
						}
					default:
						return false
					}
				}
			}, 3*time.Second, 5*time.Millisecond, "expected NOTIFY for rev %d", wantRev)
		}
		assertNoNotify := func(step int) {
			t.Helper()
			select {
			case rev := <-notes:
				t.Fatalf("step %d: unexpected NOTIFY %d after internal tx", step, rev)
			case <-time.After(15 * time.Millisecond):
			}
		}

		// Seed rev via one visible write so inline FenceBumpAt is armed.
		wantRev, err := h.s.CommitMeta(ctx, []metastore.Op{{Kind: metastore.OpSet, Key: []byte("seed"), Value: []byte("1")}})
		require.NoError(t, err)
		drainNotify(wantRev)

		rng := rand.New(rand.NewPCG(0x03c2, 0x2026))
		var (
			nextSeq   uint64 = 1
			pending   []catalog.ObjectRef
			objSerial int
		)
		newReq := func() catalog.UploadRequest {
			objSerial++
			payload := fmt.Appendf(nil, "payload-%d", objSerial)
			return catalog.UploadRequest{
				Key:    objstore.NewUUID(),
				SHA256: sha256.Sum256(payload),
				Length: int64(len(payload)),
			}
		}

		for step := range 35 {
			op := rng.IntN(8)
			switch op {
			case 0: // BeginUploads (TxObjects — internal)
				req := newReq()
				slots, _, err := h.s.BeginUploads(ctx, []catalog.UploadRequest{req}, time.Hour)
				require.NoError(t, err, "step %d", step)
				pending = append(pending, catalog.ObjectRef{ID: slots[0].ObjectID, SHA256: req.SHA256, Pending: true})
				require.Equal(t, wantRev, curRev(), "step %d: BeginUploads must not bump catalog_revision", step)
				assertNoNotify(step)

			case 1: // MarkAvailable (TxObjects — internal)
				if len(pending) == 0 {
					continue
				}
				ref := pending[0]
				pending = pending[1:]
				_, err := h.s.MarkAvailable(ctx, ref)
				require.NoError(t, err, "step %d", step)
				require.Equal(t, wantRev, curRev(), "step %d: MarkAvailable must not bump catalog_revision", step)
				assertNoNotify(step)

			case 2: // GCMark (TxGC — internal)
				_, err := h.s.GCMark(ctx, 0, 100)
				require.NoError(t, err, "step %d", step)
				require.Equal(t, wantRev, curRev(), "step %d: GCMark must not bump catalog_revision", step)
				assertNoNotify(step)

			case 3: // GCClaim + GCForget (TxGC — internal)
				claimed, err := h.s.GCClaim(ctx, claimNow, time.Hour, 100)
				require.NoError(t, err, "step %d", step)
				require.Equal(t, wantRev, curRev(), "step %d: GCClaim must not bump catalog_revision", step)
				if len(claimed) > 0 {
					ids := make([]uint64, len(claimed))
					for i, r := range claimed {
						ids[i] = r.ID
					}
					_, err = h.s.GCForget(ctx, ids)
					require.NoError(t, err, "step %d", step)
					require.Equal(t, wantRev, curRev(), "step %d: GCForget must not bump catalog_revision", step)
				}
				assertNoNotify(step)

			case 4: // Inline CommitHotBatches (visible)
				res, err := h.s.CommitHotBatches(ctx, []catalog.HotBatch{{
					FirstSeq: nextSeq, LastSeq: nextSeq, Frame: []byte("inline"),
				}})
				require.NoError(t, err, "step %d", step)
				nextSeq++
				wantRev++
				require.Equal(t, wantRev, res[0].Revision, "step %d", step)
				drainNotify(wantRev)

			case 5: // CommitMeta (visible)
				rev, err := h.s.CommitMeta(ctx, []metastore.Op{{
					Kind:  metastore.OpSet,
					Key:   fmt.Appendf(nil, "k/%d", step%5),
					Value: fmt.Appendf(nil, "v-%d", step),
				}})
				require.NoError(t, err, "step %d", step)
				wantRev++
				require.Equal(t, wantRev, rev, "step %d", step)
				drainNotify(wantRev)

			case 6: // Stale-epoch internal tx (TxGC / TxObjects) must fence without side effects
				stale := catalog.NewSession(catalog.SessionConfig{DB: h.db, Epoch: h.lock.Epoch() - 1})
				if rng.IntN(2) == 0 {
					_, err := stale.GCMark(ctx, 0, 10)
					require.ErrorIs(t, err, catalog.ErrFenced, "step %d", step)
				} else {
					_, _, err := stale.BeginUploads(ctx, []catalog.UploadRequest{newReq()}, time.Hour)
					require.ErrorIs(t, err, catalog.ErrFenced, "step %d", step)
				}
				require.Equal(t, wantRev, curRev(), "step %d", step)
				assertNoNotify(step)

			case 7: // CommitBlock when no hot batches exist yet, else CommitMeta
				if nextSeq == 1 && len(pending) > 0 {
					ref := pending[0]
					pending = pending[1:]
					c, err := h.s.CommitBlock(ctx, catalog.Block{
						Namespace: catalog.Main,
						Info:      segment.BlockInfo{MinSeq: nextSeq, MaxSeq: nextSeq, EventCount: 1, CompressedSize: 10, UncompressedSize: 20},
						Object:    ref,
					})
					require.NoError(t, err, "step %d", step)
					nextSeq++
					wantRev++
					require.Equal(t, wantRev, c.Revision, "step %d", step)
					drainNotify(wantRev)
				}
			}
		}
	})
}

// TestScripts_GCClaimResumedDeletingReferenced verifies C2: when GCClaim
// resumes objects already in state='deleting' (e.g. after a crash or rogue
// SQL), it re-runs ReferencedObjects across all 4 reference tables and aborts
// with SourceGC corruption before returning keys for S3 deletion.
func TestScripts_GCClaimResumedDeletingReferenced(t *testing.T) {
	t.Parallel()
	refKinds := []string{"hot_batches", "active_segment_blocks", "generation_blocks", "segment_generations_footer"}
	for _, kind := range refKinds {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			eachBackend(t, func(t *testing.T, be backend) {
				h := newHarness(t, be)
				ctx := t.Context()

				// Create an available object, mark it unreferenced, and claim
				// it so it is durably in state='deleting'.
				target := h.object([]byte("resumed-" + kind))
				_, err := h.s.MarkAvailable(ctx, target)
				require.NoError(t, err)
				require.Equal(t, 1, h.gcMark(1000))
				claimed, err := h.s.GCClaim(ctx, claimNow, claimNow, 100)
				require.NoError(t, err)
				require.Len(t, claimed, 1)
				require.Equal(t, target.ID, claimed[0].ID)

				var footerID uint64
				if kind == "generation_blocks" {
					footer := h.object([]byte("footer-for-genblock"))
					footerID, err = h.s.MarkAvailable(ctx, footer)
					require.NoError(t, err)
				}

				// Inject a reference to the already-deleting row directly on
				// the underlying DB (simulating rogue SQL or prior bug outside
				// checkedDB's post-commit invariant hook).
				tx, err := h.db.DB.Begin(ctx, catalog.TxMetadata)
				require.NoError(t, err)
				rev, ok, err := tx.FenceBump(ctx, h.lock.Epoch())
				require.NoError(t, err)
				require.True(t, ok)
				switch kind {
				case "hot_batches":
					require.NoError(t, tx.InsertHotBatch(ctx, catalog.HotBatchRow{
						FirstSeq: 1, LastSeq: 1, EventCount: 1, Epoch: h.lock.Epoch(), Revision: rev, ObjectID: target.ID,
					}))
				case "active_segment_blocks":
					require.NoError(t, tx.InsertActiveBlock(ctx, catalog.ActiveBlockRow{
						Namespace: catalog.Main, Segment: 0, Ordinal: 0, ObjectID: target.ID,
						EventCount: 1, MinSeq: 1, MaxSeq: 1, CompressedLength: 10, UncompressedLength: 20, Revision: rev,
					}))
				case "generation_blocks":
					hdr := make([]byte, segment.ReservedHeaderBytes)
					genID, err := tx.InsertGeneration(ctx, catalog.GenerationRow{
						Namespace: catalog.Main, Segment: 0, Header: hdr, FooterObjectID: footerID, Revision: rev,
					})
					require.NoError(t, err)
					require.NoError(t, tx.InsertGenerationBlocks(ctx, []catalog.GenerationBlockRow{{
						GenerationID: genID, Ordinal: 0, ObjectID: target.ID, CompressedLength: 10,
					}}))
					ok, err := tx.SealSegment(ctx, catalog.Main, 0, genID, rev)
					require.NoError(t, err)
					require.True(t, ok)
				case "segment_generations_footer":
					hdr := make([]byte, segment.ReservedHeaderBytes)
					genID, err := tx.InsertGeneration(ctx, catalog.GenerationRow{
						Namespace: catalog.Main, Segment: 0, Header: hdr, FooterObjectID: target.ID, Revision: rev,
					})
					require.NoError(t, err)
					ok, err := tx.SealSegment(ctx, catalog.Main, 0, genID, rev)
					require.NoError(t, err)
					require.True(t, ok)
				}
				require.NoError(t, tx.Commit(ctx))

				// Resuming GCClaim must detect the reference and abort with SourceGC.
				h.newSession()
				rows, err := h.s.GCClaim(ctx, claimNow, claimNow, 100)
				requireCorruption(t, err, catalog.SourceGC)
				require.Empty(t, rows)
			})
		})
	}
}
