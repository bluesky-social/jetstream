package jetstreamd

import (
	"bytes"
	"context"
	"errors"
	mathrand "math/rand/v2"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/metastore"
)

const (
	defaultSessionReadMaxAttempts = 4
	defaultSessionReadRetryMin    = 100 * time.Millisecond
	defaultSessionReadRetryMax    = time.Second
)

// sessionStore is a leader session's metadata store in disaggregated mode.
// Writes already end the session when they fail, because each is a fenced
// catalog transaction. Reads are autocommit queries outside the session:
// transient availability errors (timeouts, connection resets) are retried
// briefly so a single PostgreSQL blip does not tear down live ingestion;
// persistent or non-transient read errors still end the session as a restart
// (design §9.1) rather than reaching the leader loop as an unclassified fatal
// error.
type sessionStore struct {
	metastore.Store
	sess *catalog.Session

	// Optional overrides for tests; zero uses the defaults above.
	readMaxAttempts int
	readRetryMin    time.Duration
	readRetryMax    time.Duration
}

func (s *sessionStore) Unwrap() metastore.Store { return s.Store }

func (s *sessionStore) maxAttempts() int {
	if s.readMaxAttempts > 0 {
		return s.readMaxAttempts
	}
	return defaultSessionReadMaxAttempts
}

func (s *sessionStore) retryBackoff(attempt int) time.Duration {
	base := s.readRetryMin
	if base <= 0 {
		base = defaultSessionReadRetryMin
	}
	ceiling := s.readRetryMax
	if ceiling <= 0 {
		ceiling = defaultSessionReadRetryMax
	}
	if ceiling < base {
		ceiling = base
	}
	d := base
	for range max(attempt-1, 0) {
		if d >= ceiling/2 {
			d = ceiling
			break
		}
		d *= 2
	}
	lo := d / 2
	if span := d - lo; span > 0 {
		return lo + time.Duration(mathrand.Int64N(int64(span)+1))
	}
	return d
}

func (s *sessionStore) canRetry(ctx context.Context, err error, attempt int) bool {
	return attempt < s.maxAttempts() &&
		metastore.IsTemporaryReadError(err) &&
		ctx.Err() == nil &&
		s.sess.Err() == nil
}

func (s *sessionStore) waitRetry(ctx context.Context, attempt int) error {
	t := time.NewTimer(s.retryBackoff(attempt))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (s *sessionStore) end(ctx context.Context, op string, err error) error {
	if err == nil || errors.Is(err, metastore.ErrNotFound) || ctx.Err() != nil {
		return err
	}
	return s.sess.End(op, err)
}

func (s *sessionStore) Get(ctx context.Context, key []byte) ([]byte, error) {
	for attempt := 1; ; attempt++ {
		v, err := s.Store.Get(ctx, key)
		if !s.canRetry(ctx, err, attempt) {
			return v, s.end(ctx, "metadata read", err)
		}
		if werr := s.waitRetry(ctx, attempt); werr != nil {
			return nil, werr
		}
	}
}

func (s *sessionStore) GetMany(ctx context.Context, keys [][]byte) ([][]byte, error) {
	for attempt := 1; ; attempt++ {
		v, err := s.Store.GetMany(ctx, keys)
		if !s.canRetry(ctx, err, attempt) {
			return v, s.end(ctx, "metadata read", err)
		}
		if werr := s.waitRetry(ctx, attempt); werr != nil {
			return nil, werr
		}
	}
}

func (s *sessionStore) openIter(ctx context.Context, lower, upper []byte) (metastore.Iterator, error) {
	for attempt := 1; ; attempt++ {
		it, err := s.Store.NewIter(ctx, lower, upper)
		if !s.canRetry(ctx, err, attempt) {
			return it, err
		}
		if werr := s.waitRetry(ctx, attempt); werr != nil {
			return nil, werr
		}
	}
}

func (s *sessionStore) NewIter(ctx context.Context, lower, upper []byte) (metastore.Iterator, error) {
	lowerCopy, upperCopy := bytes.Clone(lower), bytes.Clone(upper)
	it, err := s.openIter(ctx, lowerCopy, upperCopy)
	if err != nil {
		return nil, s.end(ctx, "metadata iterate", err)
	}
	return &sessionIter{
		inner: it,
		ctx:   ctx,
		s:     s,
		lower: lowerCopy,
		upper: upperCopy,
	}, nil
}

// sessionIter resumes from the key after the last yielded row when a mid-scan
// page hits a temporary read error, up to the sessionStore retry budget per
// advance. Non-snapshot iteration is the metastore.Store contract.
type sessionIter struct {
	inner   metastore.Iterator
	ctx     context.Context
	s       *sessionStore
	lower   []byte
	upper   []byte
	lastKey []byte
	hasKey  bool
	err     error
}

func (it *sessionIter) Next() bool {
	if it.err != nil || it.inner == nil {
		return false
	}
	for attempt := 1; ; attempt++ {
		if it.inner.Next() {
			it.lastKey = append(it.lastKey[:0], it.inner.Key()...)
			it.hasKey = true
			return true
		}
		err := it.inner.Err()
		if err == nil {
			return false
		}
		if !it.s.canRetry(it.ctx, err, attempt) {
			it.err = err
			return false
		}
		_ = it.inner.Close()
		it.inner = nil

		resume := it.lower
		if it.hasKey {
			resume = append(bytes.Clone(it.lastKey), 0)
			if it.upper != nil && bytes.Compare(resume, it.upper) >= 0 {
				return false
			}
		}
		if werr := it.s.waitRetry(it.ctx, attempt); werr != nil {
			it.err = werr
			return false
		}
		next, oerr := it.s.Store.NewIter(it.ctx, resume, it.upper)
		if oerr != nil {
			if !it.s.canRetry(it.ctx, oerr, attempt) {
				it.err = oerr
				return false
			}
			// Retry opening on the next loop iteration without nil inner.
			it.inner = errIter{err: oerr}
			continue
		}
		it.inner = next
	}
}

func (it *sessionIter) Key() []byte {
	if it.inner == nil {
		return nil
	}
	return it.inner.Key()
}

func (it *sessionIter) Value() []byte {
	if it.inner == nil {
		return nil
	}
	return it.inner.Value()
}

func (it *sessionIter) Err() error {
	err := it.err
	if err == nil && it.inner != nil {
		err = it.inner.Err()
	}
	return it.s.end(it.ctx, "metadata iterate", err)
}

func (it *sessionIter) Close() error {
	if it.inner == nil {
		return nil
	}
	err := it.inner.Close()
	it.inner = nil
	return err
}

type errIter struct{ err error }

func (errIter) Next() bool     { return false }
func (errIter) Key() []byte    { return nil }
func (errIter) Value() []byte  { return nil }
func (e errIter) Err() error   { return e.err }
func (errIter) Close() error   { return nil }
