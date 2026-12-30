package pgstore

import (
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestReadChunks_HomomorphismProperty checks that splitting any ID slice into
// chunks of size n preserves the exact sorted deduplicated int64 projection
// without empty or oversized chunks.
func TestReadChunks_HomomorphismProperty(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(0xc40c, 0x5eed))
	chunkSizes := []int{1, 2, 3, 7, 16, readStatementGenerations}

	for trial := range 200 {
		n := chunkSizes[trial%len(chunkSizes)]
		var count int
		switch trial % 5 {
		case 0:
			count = 0
		case 1:
			count = n - 1
		case 2:
			count = n
		case 3:
			count = n + 1
		default:
			count = rng.IntN(3*n + 5)
		}
		ids := make([]uint64, count)
		for i := range ids {
			switch rng.IntN(10) {
			case 0:
				ids[i] = 0
			case 1:
				ids[i] = math.MaxInt64
			case 2:
				ids[i] = uint64(math.MaxInt64) + 1
			case 3:
				ids[i] = math.MaxUint64
			default:
				ids[i] = uint64(rng.IntN(max(count/2, 1) + 3))
			}
		}
		orig := slices.Clone(ids)
		chunks := readChunks(ids, n)
		require.Equal(t, orig, ids, "readChunks must not mutate caller slice")

		want := int64s(slices.Compact(slices.Sorted(slices.Values(orig))))
		var flat []int64
		for _, c := range chunks {
			require.NotEmpty(t, c)
			require.LessOrEqual(t, len(c), n)
			flat = append(flat, c...)
		}
		if len(want) == 0 {
			require.Empty(t, flat)
		} else {
			require.Equal(t, want, flat)
		}
	}
}

// TestDurationParam_NeverDisablesPositiveTimeout verifies that every positive
// Go duration maps to >= "1ms" so PostgreSQL statement_timeout is never
// silently turned off by truncation to "0ms".
func TestDurationParam_NeverDisablesPositiveTimeout(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(0xd02a, 0x1001))
	boundaries := []time.Duration{
		0,
		time.Nanosecond,
		500 * time.Microsecond,
		999 * time.Microsecond,
		time.Millisecond,
		1500 * time.Microsecond,
		10 * time.Second,
		DefaultReadStatementTimeout,
		time.Hour,
	}
	for range 100 {
		boundaries = append(boundaries, time.Duration(1+rng.Int64N(int64(2*time.Minute))))
	}
	for _, d := range boundaries {
		got := durationParam(d)
		require.True(t, strings.HasSuffix(got, "ms"), "d=%s got=%q", d, got)
		ms, err := strconv.ParseInt(strings.TrimSuffix(got, "ms"), 10, 64)
		require.NoError(t, err)
		if d == 0 {
			require.Zero(t, ms)
		} else {
			require.GreaterOrEqual(t, ms, int64(1), "positive duration %s must not format as 0ms", d)
			if d >= time.Millisecond {
				require.Equal(t, d.Milliseconds(), ms)
			}
		}
	}
}
