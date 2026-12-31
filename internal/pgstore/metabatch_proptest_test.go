package pgstore_test

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgtest"
	"github.com/stretchr/testify/require"
)

// TestMetaBatch_ModelRefinementAndIdempotentNoOpProperty verifies that
// MetaBatch with WHERE metadata_kv.value IS DISTINCT FROM EXCLUDED.value
// matches a naive map model across randomized Set/Delete/DeleteRange sequences
// AND performs zero PostgreSQL tuple updates on idempotent rewrites.
func TestMetaBatch_ModelRefinementAndIdempotentNoOpProperty(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := pgtest.Open(t, nil)
	lease := s.NewLease()
	require.NoError(t, lease.Acquire(ctx, time.Minute))
	sess := catalog.NewSession(catalog.SessionConfig{DB: s, Epoch: lease.Epoch()})

	rng := rand.New(rand.NewPCG(0x5e7a, 0x2026))
	alphabet := []string{"", "a", "a0", "a1", "b", "b0", "c", "z"}
	values := [][]byte{nil, {}, {0x00}, []byte("v1"), []byte("v2"), []byte("same")}
	model := map[string][]byte{}

	applyModel := func(ops []metastore.Op) {
		for _, op := range ops {
			switch op.Kind {
			case metastore.OpSet:
				v := op.Value
				if v == nil {
					v = []byte{}
				}
				model[string(op.Key)] = bytes.Clone(v)
			case metastore.OpDelete:
				delete(model, string(op.Key))
			case metastore.OpDeleteRange:
				for k := range model {
					if bytes.Compare([]byte(k), op.Key) >= 0 && (op.End == nil || bytes.Compare([]byte(k), op.End) < 0) {
						delete(model, k)
					}
				}
			}
		}
	}

	readAll := func() map[string][]byte {
		rows, err := s.Pool().Query(ctx, `SELECT key, value FROM metadata_kv`)
		require.NoError(t, err)
		defer rows.Close()
		got := map[string][]byte{}
		for rows.Next() {
			var k, v []byte
			require.NoError(t, rows.Scan(&k, &v))
			got[string(k)] = v
		}
		require.NoError(t, rows.Err())
		return got
	}

	for step := range 40 {
		nOps := 1 + rng.IntN(16)
		ops := make([]metastore.Op, 0, nOps)
		for range nOps {
			switch rng.IntN(10) {
			case 0, 1, 2, 3, 4, 5: // OpSet (including nil/empty/repeated keys)
				k := alphabet[rng.IntN(len(alphabet))]
				v := values[rng.IntN(len(values))]
				ops = append(ops, metastore.Op{Kind: metastore.OpSet, Key: []byte(k), Value: v})
			case 6, 7: // OpDelete
				k := alphabet[rng.IntN(len(alphabet))]
				ops = append(ops, metastore.Op{Kind: metastore.OpDelete, Key: []byte(k)})
			case 8: // bounded OpDeleteRange
				a := alphabet[rng.IntN(len(alphabet))]
				b := alphabet[rng.IntN(len(alphabet))]
				ops = append(ops, metastore.Op{Kind: metastore.OpDeleteRange, Key: []byte(a), End: []byte(b)})
			case 9: // unbounded OpDeleteRange
				a := alphabet[rng.IntN(len(alphabet))]
				ops = append(ops, metastore.Op{Kind: metastore.OpDeleteRange, Key: []byte(a)})
			}
		}
		_, err := sess.CommitMeta(ctx, ops)
		require.NoError(t, err, "step %d", step)
		applyModel(ops)
		require.Equal(t, model, readAll(), "step %d: metadata_kv diverged from model", step)
	}

	// Idempotent rewrite law: rewriting existing keys with identical values
	// must cause zero tuple updates (n_tup_upd delta == 0) while changing a
	// subset updates exactly the changed rows.
	seedOps := make([]metastore.Op, 0, 50)
	for i := range 50 {
		seedOps = append(seedOps, metastore.Op{
			Kind:  metastore.OpSet,
			Key:   fmt.Appendf(nil, "idem/%03d", i),
			Value: fmt.Appendf(nil, "val-%03d", i),
		})
	}
	_, err := sess.CommitMeta(ctx, seedOps)
	require.NoError(t, err)

	tupUpd := func() int64 {
		// pg_stat_get_tuples_updated reads backend/collector counters cleanly
		// once stats flush; force flush with pg_stat_force_next_flush or read
		// xmin/ctid directly for deterministic per-tx proof.
		var n int64
		require.NoError(t, s.Pool().QueryRow(ctx, `SELECT count(*) FROM metadata_kv WHERE key >= 'idem/' AND key < 'idem0'`).Scan(&n))
		return n
	}
	require.EqualValues(t, 50, tupUpd())

	// Snapshot exact (key -> ctid, xmin) before idempotent rewrite.
	ctidSnap := func() map[string]string {
		rows, err := s.Pool().Query(ctx, `SELECT key, ctid::text || ':' || xmin::text FROM metadata_kv WHERE key >= 'idem/' AND key < 'idem0'`)
		require.NoError(t, err)
		defer rows.Close()
		out := map[string]string{}
		for rows.Next() {
			var k []byte
			var loc string
			require.NoError(t, rows.Scan(&k, &loc))
			out[string(k)] = loc
		}
		require.NoError(t, rows.Err())
		return out
	}

	before := ctidSnap()
	// Re-apply identical values (including duplicates within the batch).
	idemBatch := append(seedOps, seedOps[0], seedOps[25])
	_, err = sess.CommitMeta(ctx, idemBatch)
	require.NoError(t, err)
	afterIdem := ctidSnap()
	require.Equal(t, before, afterIdem, "idempotent MetaBatch rewrite must not touch any row's ctid/xmin")

	// Mixed batch: 5 keys change, 45 stay identical -> only the 5 changed rows
	// move xmin/ctid.
	mixed := make([]metastore.Op, 0, 50)
	changed := map[string]bool{}
	for i := range 50 {
		k := fmt.Appendf(nil, "idem/%03d", i)
		v := fmt.Appendf(nil, "val-%03d", i)
		if i%10 == 0 {
			v = fmt.Appendf(nil, "changed-%03d", i)
			changed[string(k)] = true
		}
		mixed = append(mixed, metastore.Op{Kind: metastore.OpSet, Key: k, Value: v})
	}
	_, err = sess.CommitMeta(ctx, mixed)
	require.NoError(t, err)
	afterMixed := ctidSnap()
	for k, oldLoc := range before {
		if changed[k] {
			require.NotEqual(t, oldLoc, afterMixed[k], "changed key %s must update", k)
		} else {
			require.Equal(t, oldLoc, afterMixed[k], "unchanged key %s must not update", k)
		}
	}
}
