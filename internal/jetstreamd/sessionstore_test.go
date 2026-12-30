package jetstreamd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/leader"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/metastore/memstore"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/storagefake"
)

type failingReads struct {
	metastore.Store
	err error
}

func (s failingReads) Get(context.Context, []byte) ([]byte, error) { return nil, s.err }

func (s failingReads) GetMany(context.Context, [][]byte) ([][]byte, error) { return nil, s.err }

func (s failingReads) NewIter(context.Context, []byte, []byte) (metastore.Iterator, error) {
	return nil, s.err
}

// A failed metadata read in a leader session restarts the session instead
// of reaching the leader loop as a fatal error. A missing key and a
// cancelled context are not failures.
func TestSessionStore_ReadFailureEndsSession(t *testing.T) {
	t.Parallel()
	newStore := func(err error) (*sessionStore, *catalog.Session) {
		sess := catalog.NewSession(catalog.SessionConfig{DB: storagefake.New(storagefake.Config{}), Epoch: 1})
		return &sessionStore{Store: failingReads{Store: memstore.New(), err: err}, sess: sess}, sess
	}

	s, sess := newStore(metastore.ErrNotFound)
	_, err := s.Get(t.Context(), []byte("k"))
	require.ErrorIs(t, err, metastore.ErrNotFound)
	require.NoError(t, sess.Err())

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	s, sess = newStore(context.Canceled)
	_, err = s.Get(ctx, []byte("k"))
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, sess.Err())

	conn := errors.New("connection reset")
	for name, read := range map[string]func(*sessionStore) error{
		"get":      func(s *sessionStore) error { _, err := s.Get(t.Context(), []byte("k")); return err },
		"get_many": func(s *sessionStore) error { _, err := s.GetMany(t.Context(), [][]byte{[]byte("k")}); return err },
		"iter":     func(s *sessionStore) error { _, err := s.NewIter(t.Context(), nil, nil); return err },
	} {
		s, sess := newStore(conn)
		err := read(s)
		require.ErrorIs(t, err, conn, name)
		require.ErrorIs(t, err, leader.ErrRestartSession, name)
		require.ErrorIs(t, sess.Err(), catalog.ErrSessionEnded, name)
		require.False(t, leader.DefaultFatal(sessionError(errors.New("fallout"), sess)), name)
	}
}

// An object store that stayed unreachable past its retry budget restarts the
// session instead of exiting the process (design §16), unless the error is
// also corruption. This is the S3 outage from the disaggregated test-bed
// findings, where a compaction rebuild's failed GET was fatal.
func TestSessionError_ObjectStoreUnavailableRestarts(t *testing.T) {
	t.Parallel()
	sess := catalog.NewSession(catalog.SessionConfig{DB: storagefake.New(storagefake.Config{}), Epoch: 1})
	outage := fmt.Errorf("orchestrator: compaction: rebuild: s3: get %q: %w: gave up after 3 attempts", "k", objstore.ErrUnavailable)

	err := sessionError(outage, sess)
	require.ErrorIs(t, err, objstore.ErrUnavailable)
	require.ErrorIs(t, err, leader.ErrRestartSession)
	require.False(t, leader.DefaultFatal(err))

	require.True(t, leader.DefaultFatal(sessionError(errors.New("some other failure"), sess)))

	corrupt := &catalog.CorruptionError{Source: catalog.SourceRead, Err: outage}
	require.True(t, leader.DefaultFatal(sessionError(corrupt, sess)), "corruption stays fatal")
}

// flakyTempReads fails the first failN calls of each method with err before
// delegating to Store.
type flakyTempReads struct {
	metastore.Store
	failN int64
	calls atomic.Int64
	err   error
}

func (s *flakyTempReads) Get(ctx context.Context, key []byte) ([]byte, error) {
	if s.calls.Add(1) <= s.failN {
		return nil, s.err
	}
	return s.Store.Get(ctx, key)
}

func (s *flakyTempReads) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	if s.calls.Add(1) <= s.failN {
		return nil, s.err
	}
	return s.Store.GetMany(ctx, keys)
}

func (s *flakyTempReads) NewIter(ctx context.Context, lower, upper []byte) (metastore.Iterator, error) {
	if s.calls.Add(1) <= s.failN {
		return nil, s.err
	}
	return s.Store.NewIter(ctx, lower, upper)
}

// midScanFailStore yields failAfter rows on its first iterator, then fails with
// ErrScanUnavailable; subsequent iterators delegate normally.
type midScanFailStore struct {
	metastore.Store
	failAfter int
	opens     atomic.Int64
	failOpens int64 // extra NewIter failures after the mid-scan drop
	err       error
}

func (s *midScanFailStore) NewIter(ctx context.Context, lower, upper []byte) (metastore.Iterator, error) {
	n := s.opens.Add(1)
	if n > 1 && n <= 1+s.failOpens {
		return nil, s.err
	}
	inner, err := s.Store.NewIter(ctx, lower, upper)
	if err != nil {
		return nil, err
	}
	if n == 1 {
		return &failingAfterNIter{Iterator: inner, limit: s.failAfter, err: s.err}, nil
	}
	return inner, nil
}

type failingAfterNIter struct {
	metastore.Iterator
	limit int
	seen  int
	err   error
	hit   bool
}

func (it *failingAfterNIter) Next() bool {
	if it.hit {
		return false
	}
	if it.seen >= it.limit {
		it.hit = true
		return false
	}
	if !it.Iterator.Next() {
		return false
	}
	it.seen++
	return true
}

func (it *failingAfterNIter) Err() error {
	if it.hit {
		return it.err
	}
	return it.Iterator.Err()
}

func TestSessionStore_TransientReadsRetryWithoutEndingSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		base := memstore.New()
		require.NoError(t, base.Set(t.Context(), []byte("a"), []byte("1")))
		require.NoError(t, base.Set(t.Context(), []byte("b"), []byte("2")))
		require.NoError(t, base.Set(t.Context(), []byte("c"), []byte("3")))

		tempGet := fmt.Errorf("%w: statement timeout", metastore.ErrReadUnavailable)
		tempScan := fmt.Errorf("%w: statement timeout", metastore.ErrScanUnavailable)

		// Get retries transient errors and succeeds without ending the session.
		sess := catalog.NewSession(catalog.SessionConfig{DB: storagefake.New(storagefake.Config{}), Epoch: 1})
		flaky := &flakyTempReads{Store: base, failN: 2, err: tempGet}
		s := &sessionStore{Store: flaky, sess: sess}
		got, err := s.Get(t.Context(), []byte("a"))
		require.NoError(t, err)
		require.Equal(t, []byte("1"), got)
		require.Equal(t, int64(3), flaky.calls.Load())
		require.NoError(t, sess.Err())

		// GetMany retries transient errors and succeeds without ending the session.
		flakyMany := &flakyTempReads{Store: base, failN: 2, err: tempGet}
		s = &sessionStore{Store: flakyMany, sess: sess}
		vals, err := s.GetMany(t.Context(), [][]byte{[]byte("a"), []byte("b")})
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("1"), []byte("2")}, vals)
		require.Equal(t, int64(3), flakyMany.calls.Load())
		require.NoError(t, sess.Err())

		// NewIter retries transient errors and succeeds without ending the session.
		flakyIter := &flakyTempReads{Store: base, failN: 2, err: tempScan}
		s = &sessionStore{Store: flakyIter, sess: sess}
		it, err := s.NewIter(t.Context(), []byte("a"), []byte("d"))
		require.NoError(t, err)
		var keys []string
		for it.Next() {
			keys = append(keys, string(it.Key()))
		}
		require.NoError(t, it.Err())
		require.NoError(t, it.Close())
		require.Equal(t, []string{"a", "b", "c"}, keys)
		require.Equal(t, int64(3), flakyIter.calls.Load())
		require.NoError(t, sess.Err())

		// Mid-scan transient failure resumes after the last yielded key without
		// duplicates, skips, or ending the session (even if one reopen fails).
		mid := &midScanFailStore{Store: base, failAfter: 1, failOpens: 1, err: tempScan}
		s = &sessionStore{Store: mid, sess: sess}
		it, err = s.NewIter(t.Context(), []byte("a"), []byte("d"))
		require.NoError(t, err)
		var midKeys, midVals []string
		for it.Next() {
			midKeys = append(midKeys, string(it.Key()))
			midVals = append(midVals, string(it.Value()))
		}
		require.NoError(t, it.Err())
		require.NoError(t, it.Close())
		require.Equal(t, []string{"a", "b", "c"}, midKeys)
		require.Equal(t, []string{"1", "2", "3"}, midVals)
		require.Equal(t, int64(3), mid.opens.Load())
		require.NoError(t, sess.Err())
	})
}

func TestSessionStore_PersistentTransientReadEndsSessionAndRespectsCancel(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tempGet := fmt.Errorf("%w: statement timeout", metastore.ErrReadUnavailable)

		// Exhausting retries ends the session as ErrRestartSession.
		sess := catalog.NewSession(catalog.SessionConfig{DB: storagefake.New(storagefake.Config{}), Epoch: 1})
		flaky := &flakyTempReads{Store: memstore.New(), failN: 10, err: tempGet}
		s := &sessionStore{Store: flaky, sess: sess, readMaxAttempts: 3}
		_, err := s.Get(t.Context(), []byte("k"))
		require.ErrorIs(t, err, metastore.ErrReadUnavailable)
		require.ErrorIs(t, err, leader.ErrRestartSession)
		require.ErrorIs(t, sess.Err(), catalog.ErrSessionEnded)
		require.Equal(t, int64(3), flaky.calls.Load())

		// An already-ended session does not waste retries.
		flakyEnded := &flakyTempReads{Store: memstore.New(), failN: 10, err: tempGet}
		sEnded := &sessionStore{Store: flakyEnded, sess: sess, readMaxAttempts: 4}
		_, err = sEnded.Get(t.Context(), []byte("k"))
		require.ErrorIs(t, err, catalog.ErrSessionEnded)
		require.Equal(t, int64(1), flakyEnded.calls.Load())

		// Context cancellation during retry backoff stops without ending session.
		sess2 := catalog.NewSession(catalog.SessionConfig{DB: storagefake.New(storagefake.Config{}), Epoch: 2})
		flakyCancel := &flakyTempReads{Store: memstore.New(), failN: 10, err: tempGet}
		s2 := &sessionStore{Store: flakyCancel, sess: sess2, readRetryMin: time.Second, readRetryMax: time.Second}
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_, err = s2.Get(ctx, []byte("k"))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, sess2.Err())

		// Upper bound mutated by caller does not affect mid-scan resume.
		base := memstore.New()
		require.NoError(t, base.Set(t.Context(), []byte("a"), []byte("1")))
		require.NoError(t, base.Set(t.Context(), []byte("b"), []byte("2")))
		lower := []byte("a")
		upper := []byte("c")
		mid := &midScanFailStore{Store: base, failAfter: 1, err: metastore.ErrScanUnavailable}
		s3 := &sessionStore{Store: mid, sess: sess2}
		it, err := s3.NewIter(t.Context(), lower, upper)
		require.NoError(t, err)
		copy(lower, []byte("z"))
		copy(upper, []byte("a"))
		var got [][]byte
		for it.Next() {
			got = append(got, bytes.Clone(it.Key()))
		}
		require.NoError(t, it.Err())
		require.NoError(t, it.Close())
		require.Equal(t, [][]byte{[]byte("a"), []byte("b")}, got)
	})
}
