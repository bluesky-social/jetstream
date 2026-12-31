package objstore_test

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/stretchr/testify/require"
)

func decodeUUIDv7MS(u [16]byte) uint64 {
	return uint64(u[0])<<40 |
		uint64(u[1])<<32 |
		uint64(u[2])<<24 |
		uint64(u[3])<<16 |
		uint64(u[4])<<8 |
		uint64(u[5])
}

// TestNewUUID_V7MonotonicAndValidProperty verifies RFC 9562 version/variant
// bits, strict byte and formatted-string monotonicity across 12-bit sequence
// rollovers, and wall-clock alignment.
func TestNewUUID_V7MonotonicAndValidProperty(t *testing.T) {
	t.Parallel()
	const n = 10_000 // forces >2 12-bit (4096) rollovers in a single burst
	beforeMS := uint64(max(0, time.Now().UnixMilli()))

	var prev [16]byte
	var prevStr string
	seen := make(map[[16]byte]struct{}, n)
	for i := range n {
		u := objstore.NewUUID()
		require.Equal(t, byte(0x7), u[6]>>4, "i=%d: version must be 7", i)
		require.Equal(t, byte(0x2), u[8]>>6, "i=%d: variant must be RFC 9562 (10xx)", i)

		s := objstore.FormatUUID(u)
		require.Len(t, s, 36)
		require.Equal(t, byte('7'), s[14])
		require.Contains(t, "89ab", string(s[19]))

		_, dup := seen[u]
		require.False(t, dup, "i=%d: duplicate UUID", i)
		seen[u] = struct{}{}

		if i > 0 {
			require.Equal(t, -1, bytes.Compare(prev[:], u[:]), "i=%d: UUIDs must be strictly monotonic in byte order", i)
			require.Less(t, prevStr, s, "i=%d: formatted UUIDs must be strictly monotonic", i)
		}
		prev, prevStr = u, s
	}

	afterMS := uint64(max(0, time.Now().UnixMilli()))
	// Allow up to 100ms of sequence-rollover advance ahead of wall clock for the
	// 10k-burst (10_000 / 4096 < 3ms of synthetic ms carry).
	lastMS := decodeUUIDv7MS(prev)
	require.GreaterOrEqual(t, lastMS, beforeMS)
	require.LessOrEqual(t, lastMS, afterMS+100)
}

// TestNewUUID_V7ConcurrentUniquenessProperty verifies uniqueness and validity
// under concurrent callers.
func TestNewUUID_V7ConcurrentUniquenessProperty(t *testing.T) {
	t.Parallel()
	const workers = 8
	const perWorker = 2000

	results := make([][][16]byte, workers)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			out := make([][16]byte, perWorker)
			for i := range perWorker {
				u := objstore.NewUUID()
				if u[6]>>4 != 0x7 || u[8]>>6 != 0x2 {
					t.Errorf("worker %d[%d]: invalid v7 header %x %x", w, i, u[6], u[8])
					return
				}
				if i > 0 && bytes.Compare(out[i-1][:], u[:]) >= 0 {
					t.Errorf("worker %d[%d]: non-monotonic within goroutine", w, i)
					return
				}
				out[i] = u
			}
			results[w] = out
		})
	}
	wg.Wait()

	seen := make(map[[16]byte]struct{}, workers*perWorker)
	for _, out := range results {
		for _, u := range out {
			_, dup := seen[u]
			require.False(t, dup, "duplicate UUID across concurrent goroutines")
			seen[u] = struct{}{}
		}
	}
	require.Len(t, seen, workers*perWorker)
}
