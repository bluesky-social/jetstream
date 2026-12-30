package jetstreamd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/leader"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/metastore/memstore"
	"github.com/bluesky-social/jetstream/internal/storagefake"
	"github.com/stretchr/testify/require"
)

// TestFirstCatalogLoad_FaultScheduleProperty verifies firstCatalogLoad over
// randomized schedules of transient errors, fatal corruption, success, and
// caller cancellation inside synctest.
func TestFirstCatalogLoad_FaultScheduleProperty(t *testing.T) {
	t.Parallel()
	const (
		base    = 200 * time.Millisecond
		ceiling = 1600 * time.Millisecond
	)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	transientErr := errors.New("pgstore: read generations: SQLSTATE 57014")
	corruptErr := catalog.Corruptf(catalog.SourceInvariant, "bad archive")

	for seed := range uint64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 0xf125))
				nTransient := rng.IntN(7)
				outcome := rng.IntN(3) // 0: success, 1: fatal corruption, 2: ctx cancel

				var (
					callTimes []time.Duration
					t0        = time.Now()
					calls     int
				)
				ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
				defer cancel()
				if outcome == 2 && nTransient > 0 {
					cancelAfter := time.Duration(1+rng.IntN(500)) * time.Millisecond
					go func() {
						time.Sleep(cancelAfter)
						cancel()
					}()
				}

				err := firstCatalogLoad(ctx, func(ctx context.Context) error {
					calls++
					callTimes = append(callTimes, time.Since(t0))
					if calls <= nTransient {
						return transientErr
					}
					switch outcome {
					case 0:
						return nil
					case 1:
						return corruptErr
					default:
						return transientErr
					}
				}, base, ceiling, logger)

				switch outcome {
				case 0:
					require.NoError(t, err)
					require.Equal(t, nTransient+1, calls)
				case 1:
					require.Error(t, err)
					_, ok := catalog.IsCorruption(err)
					require.True(t, ok)
					require.Equal(t, nTransient+1, calls, "fatal error must stop without further retries")
				case 2:
					if nTransient == 0 {
						// Never scheduled cancel, loop would run forever — skip impossible branch.
						return
					}
					require.ErrorIs(t, err, context.Canceled)
					require.ErrorIs(t, err, transientErr)
				}

				// Verify every completed retry interval obeyed equal jitter [d/2, d].
				for attempt := 1; attempt < len(callTimes); attempt++ {
					d := base
					for range attempt - 1 {
						if d >= ceiling/2 {
							d = ceiling
							break
						}
						d *= 2
					}
					gap := callTimes[attempt] - callTimes[attempt-1]
					require.GreaterOrEqual(t, gap, d/2, "attempt %d", attempt)
					require.LessOrEqual(t, gap, d, "attempt %d", attempt)
				}
			})
		})
	}
}

// scriptedFaultStore injects deterministic per-call errors for Get, GetMany,
// NewIter, and mid-scan Next to test sessionStore against a memstore oracle.
type scriptedFaultStore struct {
	metastore.Store
	getErrs     []error
	getManyErrs []error
	openErrs    []error
	nextErrs    []error // error after yielding 1 row on open #k
	openIdx     int
}

func (s *scriptedFaultStore) pop(q *[]error) error {
	if len(*q) == 0 {
		return nil
	}
	e := (*q)[0]
	*q = (*q)[1:]
	return e
}

func (s *scriptedFaultStore) Get(ctx context.Context, key []byte) ([]byte, error) {
	if err := s.pop(&s.getErrs); err != nil {
		return nil, err
	}
	return s.Store.Get(ctx, key)
}

func (s *scriptedFaultStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	if err := s.pop(&s.getManyErrs); err != nil {
		return nil, err
	}
	return s.Store.GetMany(ctx, keys)
}

func (s *scriptedFaultStore) NewIter(ctx context.Context, lower, upper []byte) (metastore.Iterator, error) {
	if err := s.pop(&s.openErrs); err != nil {
		return nil, err
	}
	inner, err := s.Store.NewIter(ctx, lower, upper)
	if err != nil {
		return nil, err
	}
	var midErr error
	if s.openIdx < len(s.nextErrs) {
		midErr = s.nextErrs[s.openIdx]
	}
	s.openIdx++
	out := inner
	if midErr != nil {
		out = &failingAfterNIter{Iterator: inner, limit: 1, err: midErr}
	}
	return out, nil
}

// TestSessionStore_RefinementProperty checks sessionStore Get, GetMany, and
// range iteration (including keys with NUL and 0xff bytes!) against a plain
// memstore oracle across randomized transient and permanent fault schedules.
func TestSessionStore_RefinementProperty(t *testing.T) {
	t.Parallel()
	keyAlphabet := [][]byte{
		{},
		{0x00},
		{0x00, 0x00},
		{0x00, 0x01},
		[]byte("a"),
		{'a', 0x00},
		{'a', 0x00, 0x00},
		{'a', 0x01},
		[]byte("b"),
		{'b', 0xff},
		{0xff},
		{0xff, 0x00},
		{0xff, 0xff},
	}

	tempGet := fmt.Errorf("%w: 57014", metastore.ErrReadUnavailable)
	tempScan := fmt.Errorf("%w: 57014", metastore.ErrScanUnavailable)
	permErr := errors.New("XX001: index corrupted")

	for seed := range uint64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 0x5e55))
				oracle := memstore.New()
				for _, k := range keyAlphabet {
					if rng.IntN(3) != 0 {
						require.NoError(t, oracle.Set(t.Context(), k, append([]byte("v:"), k...)))
					}
				}

				const maxAttempts = 4
				ctx := t.Context()

				// 1. Point Get + GetMany with k < maxAttempts transient errors must match oracle
				//    without ending the session.
				{
					sess := catalog.NewSession(catalog.SessionConfig{DB: storagefake.New(storagefake.Config{}), Epoch: 1})
					fs := &scriptedFaultStore{Store: oracle}
					for range rng.IntN(maxAttempts) {
						fs.getErrs = append(fs.getErrs, tempGet)
					}
					for range rng.IntN(maxAttempts) {
						fs.getManyErrs = append(fs.getManyErrs, tempGet)
					}
					ss := &sessionStore{Store: fs, sess: sess, readMaxAttempts: maxAttempts, readRetryMin: 10 * time.Millisecond, readRetryMax: 40 * time.Millisecond}

					k := keyAlphabet[rng.IntN(len(keyAlphabet))]
					wantV, wantErr := oracle.Get(ctx, k)
					gotV, gotErr := ss.Get(ctx, k)
					require.Equal(t, wantErr, gotErr)
					require.Equal(t, wantV, gotV)
					require.NoError(t, sess.Err())

					batchKeys := [][]byte{
						keyAlphabet[rng.IntN(len(keyAlphabet))],
						keyAlphabet[rng.IntN(len(keyAlphabet))],
						keyAlphabet[rng.IntN(len(keyAlphabet))],
					}
					wantMany, err := oracle.GetMany(ctx, batchKeys)
					require.NoError(t, err)
					gotMany, err := ss.GetMany(ctx, batchKeys)
					require.NoError(t, err)
					require.Equal(t, wantMany, gotMany)
					require.NoError(t, sess.Err())
				}

				// 2. Range scan with random [lower, upper) and recoverable mid-scan drops
				//    must yield the exact same keys/values as oracle, including NUL/0xff keys.
				{
					var lower, upper []byte
					if rng.IntN(4) != 0 {
						lower = bytes.Clone(keyAlphabet[rng.IntN(len(keyAlphabet))])
					}
					if rng.IntN(4) != 0 {
						upper = bytes.Clone(keyAlphabet[rng.IntN(len(keyAlphabet))])
					}

					// Oracle scan.
					type kv struct{ k, v []byte }
					var want []kv
					oit, err := oracle.NewIter(ctx, lower, upper)
					require.NoError(t, err)
					for oit.Next() {
						want = append(want, kv{bytes.Clone(oit.Key()), bytes.Clone(oit.Value())})
					}
					require.NoError(t, oit.Err())
					require.NoError(t, oit.Close())

					// Recoverable mid-scan drops: 1..2 transient drops per advance, plus initial open blips.
					sess := catalog.NewSession(catalog.SessionConfig{DB: storagefake.New(storagefake.Config{}), Epoch: 2})
					fs := &scriptedFaultStore{Store: oracle}
					for range rng.IntN(maxAttempts) {
						fs.openErrs = append(fs.openErrs, tempScan)
					}
					for range len(want) + 1 {
						if rng.IntN(2) == 0 {
							fs.nextErrs = append(fs.nextErrs, tempScan)
						} else {
							fs.nextErrs = append(fs.nextErrs, nil)
						}
					}
					ss := &sessionStore{Store: fs, sess: sess, readMaxAttempts: maxAttempts, readRetryMin: 10 * time.Millisecond, readRetryMax: 40 * time.Millisecond}
					it, err := ss.NewIter(ctx, lower, upper)
					require.NoError(t, err)
					var got []kv
					for it.Next() {
						got = append(got, kv{bytes.Clone(it.Key()), bytes.Clone(it.Value())})
					}
					require.NoError(t, it.Err())
					require.NoError(t, it.Close())
					require.Equal(t, want, got, "lower=%x upper=%x", lower, upper)
					require.NoError(t, sess.Err())
				}

				// 3. Permanent error or >= maxAttempts transient errors must end the session.
				{
					sess := catalog.NewSession(catalog.SessionConfig{DB: storagefake.New(storagefake.Config{}), Epoch: 3})
					fs := &scriptedFaultStore{Store: oracle}
					if rng.IntN(2) == 0 {
						fs.getErrs = []error{permErr}
					} else {
						fs.getErrs = slices.Repeat([]error{tempGet}, maxAttempts)
					}
					ss := &sessionStore{Store: fs, sess: sess, readMaxAttempts: maxAttempts, readRetryMin: 10 * time.Millisecond, readRetryMax: 40 * time.Millisecond}
					_, err := ss.Get(ctx, keyAlphabet[0])
					require.ErrorIs(t, err, leader.ErrRestartSession)
					require.ErrorIs(t, sess.Err(), catalog.ErrSessionEnded)
				}
			})
		})
	}
}
