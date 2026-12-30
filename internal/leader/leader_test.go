package leader

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/streaming"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// fakeLocker scripts lock results. Each hook, when set, decides one call;
// otherwise the call succeeds. Acquire bumps the epoch on success, as the
// lease SQL does.
type fakeLocker struct {
	mu       sync.Mutex
	epoch    uint64
	acquires int
	renews   int
	releases []uint64 // epoch at each Release
	inCall   bool

	acquire func(n int) error
	renew   func(ctx context.Context, n int) error
	release func(ctx context.Context) error
}

func (f *fakeLocker) enter() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inCall {
		panic("fakeLocker: concurrent lock calls")
	}
	f.inCall = true
}

func (f *fakeLocker) exit() {
	f.mu.Lock()
	f.inCall = false
	f.mu.Unlock()
}

func (f *fakeLocker) Acquire(_ context.Context, lease time.Duration) error {
	f.enter()
	defer f.exit()
	f.mu.Lock()
	f.acquires++
	n, hook := f.acquires, f.acquire
	f.mu.Unlock()
	if hook != nil {
		if err := hook(n); err != nil {
			return err
		}
	}
	f.mu.Lock()
	f.epoch++
	f.mu.Unlock()
	return nil
}

func (f *fakeLocker) Renew(ctx context.Context, _ time.Duration) error {
	f.enter()
	defer f.exit()
	f.mu.Lock()
	f.renews++
	n, hook := f.renews, f.renew
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, n)
	}
	return nil
}

func (f *fakeLocker) Release(ctx context.Context) error {
	f.enter()
	defer f.exit()
	f.mu.Lock()
	f.releases = append(f.releases, f.epoch)
	hook := f.release
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	return nil
}

func (f *fakeLocker) Epoch() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.epoch
}

func (f *fakeLocker) releasedEpochs() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uint64(nil), f.releases...)
}

// sessionEnd records how one session ended.
type sessionEnd struct {
	epoch   uint64
	started time.Duration
	ended   time.Duration
}

// recorder runs sessions that block until cancelled, or return what next
// says, and records when each started and ended relative to t0.
type recorder struct {
	t0   time.Time
	mu   sync.Mutex
	ends []sessionEnd
	// next, when set, decides session n (1-based): a nil error blocks until
	// ctx is cancelled.
	next func(n int) error
	// stop is cancelled when session stopAt starts, which then sees the
	// shutdown and ends.
	stop   context.CancelFunc
	stopAt int
}

func (r *recorder) session(ctx context.Context, epoch uint64) error {
	start := time.Since(r.t0)
	r.mu.Lock()
	n := len(r.ends) + 1
	r.mu.Unlock()
	if n == r.stopAt && r.stop != nil {
		r.stop()
	}
	var err error
	if r.next != nil {
		err = r.next(n)
	}
	if err == nil {
		<-ctx.Done()
		err = ctx.Err()
	}
	r.mu.Lock()
	r.ends = append(r.ends, sessionEnd{epoch: epoch, started: start, ended: time.Since(r.t0)})
	r.mu.Unlock()
	return err
}

func (r *recorder) endsCopy() []sessionEnd {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sessionEnd(nil), r.ends...)
}

func newRecorder(stop context.CancelFunc, stopAt int) *recorder {
	return &recorder{t0: time.Now(), stop: stop, stopAt: stopAt}
}

func TestRun_RenewFailureCancelsAfterLease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{renew: func(_ context.Context, n int) error {
			if n <= 3 {
				return errors.New("connection refused")
			}
			return nil
		}}
		rec := newRecorder(cancel, 2)
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)

		require.NoError(t, Run(ctx, Config{Locker: lk, Metrics: m}, rec.session))

		ends := rec.endsCopy()
		require.Len(t, ends, 2)
		// Renews at 1s and 2s fail and are retried; the one at 3s finds a
		// full lease without a successful renew.
		require.Equal(t, sessionEnd{epoch: 1, started: 0, ended: 3 * time.Second}, ends[0])
		// The next session starts one acquire interval later, under a new
		// epoch, and renews normally until shutdown.
		require.Equal(t, uint64(2), ends[1].epoch)
		require.Equal(t, 3*time.Second+DefaultAcquireInterval, ends[1].started)
		require.Equal(t, []uint64{1, 2}, lk.releasedEpochs())
		require.InDelta(t, 1, testutil.ToFloat64(m.LeaseLostTotal), 0)
		require.InDelta(t, 3, testutil.ToFloat64(m.RenewErrors), 0)
		require.InDelta(t, 1, testutil.ToFloat64(m.SessionsTotal.WithLabelValues(reasonLeaseLost)), 0)
		require.InDelta(t, 1, testutil.ToFloat64(m.SessionsTotal.WithLabelValues(reasonShutdown)), 0)
		require.InDelta(t, 0, testutil.ToFloat64(m.IsLeader), 0)
	})
}

func TestRun_TransientRenewFailureKeepsSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		// Every other renew fails: never a full lease without success.
		lk := &fakeLocker{renew: func(_ context.Context, n int) error {
			if n%2 == 1 {
				return errors.New("timeout")
			}
			return nil
		}}
		rec := newRecorder(nil, 1)
		go func() {
			time.Sleep(time.Minute)
			cancel()
		}()
		require.NoError(t, Run(ctx, Config{Locker: lk}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 1)
		require.Equal(t, time.Minute, ends[0].ended)
	})
}

func TestRun_ErrNotHolderCancelsImmediately(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{renew: func(_ context.Context, n int) error {
			if n == 1 {
				return fmt.Errorf("renew: %w", streaming.ErrNotHolder)
			}
			return nil
		}}
		rec := newRecorder(cancel, 2)
		require.NoError(t, Run(ctx, Config{Locker: lk}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 2)
		require.Equal(t, DefaultRenewInterval, ends[0].ended)
		require.Equal(t, uint64(2), ends[1].epoch)
	})
}

func TestRun_HungRenewBoundedByLease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{renew: func(ctx context.Context, n int) error {
			if n == 1 {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}}
		rec := newRecorder(cancel, 2)
		require.NoError(t, Run(ctx, Config{Locker: lk}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 2)
		require.Equal(t, DefaultLease, ends[0].ended)
	})
}

func TestRun_FatalErrorExits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		corrupt := fmt.Errorf("decode block: %w", segment.ErrCorruptSegment)
		lk := &fakeLocker{}
		rec := newRecorder(nil, 0)
		rec.next = func(int) error {
			time.Sleep(2 * time.Second)
			return corrupt
		}
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)

		err := Run(t.Context(), Config{Locker: lk, Metrics: m}, rec.session)
		require.ErrorIs(t, err, segment.ErrCorruptSegment)
		require.Len(t, rec.endsCopy(), 1)
		require.Equal(t, []uint64{1}, lk.releasedEpochs(), "a fatal session still releases the lock")
		require.InDelta(t, 1, testutil.ToFloat64(m.SessionsTotal.WithLabelValues(reasonFatal)), 0)
	})
}

func TestRun_FatalErrorWinsOverLeaseLoss(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		lk := &fakeLocker{renew: func(context.Context, int) error { return streaming.ErrNotHolder }}
		corrupt := fmt.Errorf("verify: %w", segment.ErrChecksumMismatch)
		err := Run(t.Context(), Config{Locker: lk}, func(ctx context.Context, _ uint64) error {
			<-ctx.Done()
			return corrupt
		})
		require.ErrorIs(t, err, segment.ErrChecksumMismatch)
	})
}

func TestRun_RestartableErrorStartsNewSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{}
		rec := newRecorder(cancel, 2)
		rec.next = func(n int) error {
			if n == 1 {
				time.Sleep(time.Second)
				return fmt.Errorf("fenced: %w", ErrRestartSession)
			}
			return nil
		}
		require.NoError(t, Run(ctx, Config{Locker: lk}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 2)
		require.Equal(t, uint64(2), ends[1].epoch)
		require.Equal(t, time.Second+DefaultAcquireInterval, ends[1].started)
	})
}

func TestRun_CustomFatalClassifier(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		transient := errors.New("s3: 503")
		lk := &fakeLocker{}
		rec := newRecorder(cancel, 2)
		rec.next = func(n int) error {
			if n == 1 {
				return transient
			}
			return nil
		}
		fatal := func(err error) bool { return !errors.Is(err, transient) }
		require.NoError(t, Run(ctx, Config{Locker: lk, Fatal: fatal}, rec.session))
		require.Len(t, rec.endsCopy(), 2)
	})
}

// A deadline error from inside the session is not a cancellation by the loop,
// so it is classified like any other error.
func TestRun_InternalDeadlineIsClassified(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		err := Run(t.Context(), Config{Locker: &fakeLocker{}}, func(context.Context, uint64) error {
			return fmt.Errorf("fetch: %w", context.DeadlineExceeded)
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestRun_ReleaseIsBestEffort(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		var releaseCtxAlive []bool
		lk := &fakeLocker{release: func(rctx context.Context) error {
			releaseCtxAlive = append(releaseCtxAlive, rctx.Err() == nil)
			if len(releaseCtxAlive) == 1 {
				// Hang: bounded by ReleaseTimeout.
				<-rctx.Done()
				return rctx.Err()
			}
			return errors.New("connection reset")
		}}
		rec := newRecorder(nil, 0)
		rec.next = func(n int) error {
			if n == 1 {
				return ErrRestartSession
			}
			return nil
		}
		go func() {
			// Session 2 starts after the hung release and one acquire
			// interval; shut down while it runs.
			time.Sleep(DefaultReleaseTimeout + DefaultAcquireInterval + time.Second)
			cancel()
		}()
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)

		require.NoError(t, Run(ctx, Config{Locker: lk, Metrics: m}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 2)
		require.Equal(t, DefaultReleaseTimeout+DefaultAcquireInterval, ends[1].started)
		// The shutdown release still gets a live context.
		require.Equal(t, []bool{true, true}, releaseCtxAlive)
		require.InDelta(t, 2, testutil.ToFloat64(m.ReleaseErrors), 0)
	})
}

func TestRun_NotHolderOnReleaseIsQuiet(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		lk := &fakeLocker{release: func(context.Context) error { return streaming.ErrNotHolder }}
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)
		rec := newRecorder(nil, 0)
		go func() {
			time.Sleep(time.Second)
			cancel()
		}()
		require.NoError(t, Run(ctx, Config{Locker: lk, Metrics: m}, rec.session))
		require.InDelta(t, 0, testutil.ToFloat64(m.ReleaseErrors), 0)
	})
}

func TestRun_AcquireRetriesUntilHeld(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{acquire: func(n int) error {
			switch n {
			case 1, 2:
				return streaming.ErrLockHeld
			case 3:
				return errors.New("dial tcp: connection refused")
			}
			return nil
		}}
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)
		rec := newRecorder(cancel, 1)
		rec.next = func(int) error { return ErrRestartSession }
		require.NoError(t, Run(ctx, Config{Locker: lk, Metrics: m}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 1)
		require.Equal(t, 3*DefaultAcquireInterval, ends[0].started)
		require.Equal(t, uint64(1), ends[0].epoch)
		// Only the infrastructure failure counts; a held lock is normal.
		require.InDelta(t, 1, testutil.ToFloat64(m.AcquireErrors), 0)
	})
}

// A store that stalls commits an Acquire long after the call started. The
// session must not lose a lease it still holds on its first renew
// (specs/notes/2026-09-28-disaggregated-testbed-findings.md finding 6).
func TestRun_SlowAcquireKeepsLease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{
			acquire: func(int) error {
				time.Sleep(5 * time.Second)
				return nil
			},
			// A renew past the local deadline fails, as a real call would.
			renew: func(ctx context.Context, _ int) error { return ctx.Err() },
		}
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)
		rec := newRecorder(nil, 1)
		go func() {
			time.Sleep(time.Minute)
			cancel()
		}()
		require.NoError(t, Run(ctx, Config{Locker: lk, Metrics: m}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 1)
		require.Equal(t, sessionEnd{epoch: 1, started: 5 * time.Second, ended: time.Minute}, ends[0])
		require.InDelta(t, 0, testutil.ToFloat64(m.LeaseLostTotal), 0)
		require.InDelta(t, 0, testutil.ToFloat64(m.RenewErrors), 0)
		require.InDelta(t, 1, testutil.ToFloat64(m.SlowAcquires), 0)
		require.InDelta(t, 0, testutil.ToFloat64(m.Epoch), 0)
	})
}

// A slow Acquire whose lease is already gone starts no session under that
// epoch; the loop acquires again.
func TestRun_SlowAcquireLostLeaseReacquires(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{
			acquire: func(n int) error {
				if n == 1 {
					time.Sleep(5 * time.Second)
				}
				return nil
			},
			renew: func(_ context.Context, n int) error {
				if n == 1 {
					return streaming.ErrNotHolder
				}
				return nil
			},
		}
		rec := newRecorder(cancel, 1)
		require.NoError(t, Run(ctx, Config{Locker: lk}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 1)
		require.Equal(t, uint64(2), ends[0].epoch)
		require.Equal(t, 5*time.Second+DefaultAcquireInterval, ends[0].started)
		// Only the session's epoch is released: ErrNotHolder means the first
		// epoch has nothing left to free.
		require.Equal(t, []uint64{2}, lk.releasedEpochs())
	})
}

// A confirming renew that fails ambiguously releases the lock before trying
// again, because the store may have kept the lease.
func TestRun_SlowAcquireRenewErrorReleases(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{
			acquire: func(n int) error {
				if n == 1 {
					time.Sleep(5 * time.Second)
				}
				return nil
			},
			renew: func(_ context.Context, n int) error {
				if n == 1 {
					return errors.New("connection reset")
				}
				return nil
			},
		}
		rec := newRecorder(cancel, 1)
		require.NoError(t, Run(ctx, Config{Locker: lk}, rec.session))
		ends := rec.endsCopy()
		require.Len(t, ends, 1)
		require.Equal(t, uint64(2), ends[0].epoch)
		require.Equal(t, []uint64{1, 2}, lk.releasedEpochs())
	})
}

func TestRun_ShutdownWhileWaitingForLock(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		lk := &fakeLocker{acquire: func(int) error { return streaming.ErrLockHeld }}
		go func() {
			time.Sleep(10 * time.Second)
			cancel()
		}()
		require.NoError(t, Run(ctx, Config{Locker: lk}, func(context.Context, uint64) error {
			t.Fatal("session must not start without the lock")
			return nil
		}))
		require.Empty(t, lk.releasedEpochs())
	})
}

func TestRun_LocalHoldsEpochOneAndNeverRenews(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		var epochs []uint64
		errc := make(chan error, 1)
		go func() {
			errc <- Run(ctx, Config{Locker: Local{}}, func(ctx context.Context, epoch uint64) error {
				epochs = append(epochs, epoch)
				if len(epochs) == 1 {
					return ErrRestartSession
				}
				<-ctx.Done()
				return ctx.Err()
			})
		}()
		time.Sleep(time.Second)
		// With no renew ticker, the bubble goes idle: nothing but the
		// session's ctx wait is pending.
		synctest.Wait()
		cancel()
		require.NoError(t, <-errc)
		require.Equal(t, []uint64{1, 1}, epochs)
	})
}

func TestRun_RejectsNilInputs(t *testing.T) {
	t.Parallel()
	require.Error(t, Run(t.Context(), Config{}, func(context.Context, uint64) error { return nil }))
	require.Error(t, Run(t.Context(), Config{Locker: Local{}}, nil))
}

// bubbleCtx caps a test at an hour of fake time. A renew ticker keeps a
// bubble's clock running forever, so without the cap a regression that
// never ends a session hangs instead of failing.
func bubbleCtx(t *testing.T) (context.Context, context.CancelFunc) {
	return context.WithTimeout(t.Context(), time.Hour)
}

// TestIsLocal pins the no-renew fast path to both forms of Local: a *Local
// satisfies Locker, and missing it would start a ticker renewing nothing.
func TestIsLocal(t *testing.T) {
	t.Parallel()
	require.True(t, isLocal(Local{}))
	require.True(t, isLocal(&Local{}))
	require.False(t, isLocal(&fakeLocker{}))
}

type sessionFatalErr struct{}

func (sessionFatalErr) Error() string      { return "corrupt" }
func (sessionFatalErr) SessionFatal() bool { return true }

func TestDefaultFatal(t *testing.T) {
	t.Parallel()
	require.True(t, DefaultFatal(errors.New("unclassified")))
	require.False(t, DefaultFatal(fmt.Errorf("fenced: %w", ErrRestartSession)))
	require.True(t, DefaultFatal(sessionFatalErr{}))
	// A restart marker wrapped around corruption does not downgrade it.
	require.True(t, DefaultFatal(fmt.Errorf("%w: %w", ErrRestartSession, sessionFatalErr{})))
}

// A session that finds it must stand by releases the lease at once and the
// loop waits StandbyBackoff, not AcquireInterval, before the next acquire.
func TestRun_StandbyReleasesAndBacksOff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{}
		rec := newRecorder(cancel, 3)
		rec.next = func(n int) error {
			if n <= 2 {
				return fmt.Errorf("migration in progress: %w", ErrStandby)
			}
			return nil
		}
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)
		require.NoError(t, Run(ctx, Config{Locker: lk, Metrics: m, StandbyBackoff: 7 * time.Second}, rec.session))

		ends := rec.endsCopy()
		require.Len(t, ends, 3)
		require.Equal(t, time.Duration(0), ends[0].ended, "a standby session returns at once")
		require.Equal(t, 7*time.Second, ends[1].started)
		require.Equal(t, 14*time.Second, ends[2].started)
		require.Equal(t, []uint64{1, 2, 3}, lk.releasedEpochs(), "every standby session released its lease")
		require.InDelta(t, 2, testutil.ToFloat64(m.SessionsTotal.WithLabelValues(reasonStandby)), 0)
		require.InDelta(t, 0, testutil.ToFloat64(m.SessionsTotal.WithLabelValues(reasonFatal)), 0)
	})
}

// ErrStandby is never fatal, even when the caller supplies no Fatal.
func TestDefaultFatal_Standby(t *testing.T) {
	t.Parallel()
	require.False(t, DefaultFatal(fmt.Errorf("x: %w", ErrStandby)))
	require.True(t, DefaultFatal(errors.New("unclassified")))
}

// MayAcquire gates every attempt: no Acquire call happens while it reports
// false, and the first attempt after it flips takes the lease.
func TestRun_MayAcquireGatesAcquire(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{}
		var (
			mu    sync.Mutex
			allow bool
			asked int
		)
		may := func(context.Context) bool {
			mu.Lock()
			defer mu.Unlock()
			asked++
			return allow
		}
		go func() {
			time.Sleep(5*time.Second + 200*time.Millisecond)
			mu.Lock()
			allow = true
			mu.Unlock()
		}()
		rec := newRecorder(cancel, 1)
		reg := prometheus.NewRegistry()
		m := NewMetrics(reg)
		require.NoError(t, Run(ctx, Config{Locker: lk, Metrics: m, MayAcquire: may}, rec.session))

		ends := rec.endsCopy()
		require.Len(t, ends, 1)
		// The next poll after the flip, on the AcquireInterval grid.
		require.Equal(t, 5*time.Second+DefaultAcquireInterval, ends[0].started)
		lk.mu.Lock()
		acquires := lk.acquires
		lk.mu.Unlock()
		require.Equal(t, 1, acquires, "no acquire attempt while MayAcquire refused")
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, asked-1, int(testutil.ToFloat64(m.AcquireSkips)))
	})
}

func TestRun_ConsecutiveRestartsBackOffAndResetAfterHealthySession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{}
		rec := newRecorder(cancel, 8)
		rec.next = func(n int) error {
			switch n {
			case 1, 2, 3, 4, 5:
				// Rapid failures: build backoff up to the 4s cap.
				return ErrRestartSession
			case 6:
				// Healthy session lasting at least RestartBackoffReset clears backoff.
				time.Sleep(10 * time.Second)
				return ErrRestartSession
			case 7:
				return ErrRestartSession
			default:
				return nil
			}
		}
		cfg := Config{
			Locker:              lk,
			AcquireInterval:     500 * time.Millisecond,
			RestartBackoffMax:   4 * time.Second,
			RestartBackoffReset: 10 * time.Second,
		}
		require.NoError(t, Run(ctx, cfg, rec.session))

		ends := rec.endsCopy()
		require.Len(t, ends, 8)

		gap := func(i int) time.Duration { return ends[i].started - ends[i-1].ended }
		// 1st failure: exact AcquireInterval.
		require.Equal(t, 500*time.Millisecond, gap(1))
		// 2nd..5th failures: equal jitter in [d/2, d], capped at 4s.
		require.GreaterOrEqual(t, gap(2), 500*time.Millisecond)
		require.LessOrEqual(t, gap(2), 1*time.Second)
		require.GreaterOrEqual(t, gap(3), 1*time.Second)
		require.LessOrEqual(t, gap(3), 2*time.Second)
		require.GreaterOrEqual(t, gap(4), 2*time.Second)
		require.LessOrEqual(t, gap(4), 4*time.Second)
		require.GreaterOrEqual(t, gap(5), 2*time.Second)
		require.LessOrEqual(t, gap(5), 4*time.Second)
		// Session 6 ran >= RestartBackoffReset, so failure after it resets to 1st-failure delay.
		require.Equal(t, 500*time.Millisecond, gap(6))
		// Session 7 failed immediately after that, so gap(7) is 2nd-failure backoff.
		require.GreaterOrEqual(t, gap(7), 500*time.Millisecond)
		require.LessOrEqual(t, gap(7), 1*time.Second)
	})
}

func TestRun_ConsecutiveAcquireErrorsBackOff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		var times []time.Duration
		t0 := time.Now()
		lk := &fakeLocker{acquire: func(n int) error {
			times = append(times, time.Since(t0))
			switch n {
			case 1, 2, 3, 4:
				return errors.New("db unavailable")
			case 5:
				return streaming.ErrLockHeld // normal standby resets error backoff
			case 6:
				return errors.New("db blip")
			default:
				return nil
			}
		}}
		rec := newRecorder(cancel, 1)
		cfg := Config{
			Locker:            lk,
			AcquireInterval:   500 * time.Millisecond,
			RestartBackoffMax: 4 * time.Second,
		}
		require.NoError(t, Run(ctx, cfg, rec.session))
		require.Len(t, times, 7)

		// Attempt 1->2: 1st error waits base (500ms).
		require.Equal(t, 500*time.Millisecond, times[1]-times[0])
		// Attempt 2->3: 2nd error waits [500ms, 1s].
		require.GreaterOrEqual(t, times[2]-times[1], 500*time.Millisecond)
		require.LessOrEqual(t, times[2]-times[1], 1*time.Second)
		// Attempt 3->4: 3rd error waits [1s, 2s].
		require.GreaterOrEqual(t, times[3]-times[2], 1*time.Second)
		require.LessOrEqual(t, times[3]-times[2], 2*time.Second)
		// Attempt 4->5: 4th error waits [2s, 4s].
		require.GreaterOrEqual(t, times[4]-times[3], 2*time.Second)
		require.LessOrEqual(t, times[4]-times[3], 4*time.Second)
		// Attempt 5 was ErrLockHeld: waits base (500ms) and resets error backoff.
		require.Equal(t, 500*time.Millisecond, times[5]-times[4])
		// Attempt 6 is a fresh 1st error: waits base (500ms).
		require.Equal(t, 500*time.Millisecond, times[6]-times[5])
	})
}

func TestBackoffDelay_NoOverflowAndRespectsBounds(t *testing.T) {
	t.Parallel()
	base := 500 * time.Millisecond
	ceiling := 30 * time.Second
	for _, f := range []int{0, 1} {
		require.Equal(t, base, backoffDelay(base, ceiling, f))
	}
	for _, f := range []int{2, 5, 10, 64, 1000} {
		d := backoffDelay(base, ceiling, f)
		require.GreaterOrEqual(t, d, base)
		require.LessOrEqual(t, d, ceiling)
	}
	// ceiling <= base clamps to base.
	require.Equal(t, base, backoffDelay(base, base/2, 5))
}

func TestRun_OtherLeaderHoldClearsRestartBackoffOnlyWhenSustained(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := bubbleCtx(t)
		defer cancel()
		lk := &fakeLocker{acquire: func(n int) error {
			switch {
			case n == 4:
				// Brief 500ms hold by another node (hot-potato) must NOT clear backoff.
				return streaming.ErrLockHeld
			case n >= 6 && n <= 15:
				// Sustained hold (>= 5s RestartBackoffReset) clears stale backoff.
				return streaming.ErrLockHeld
			default:
				return nil
			}
		}}
		rec := newRecorder(cancel, 6)
		rec.next = func(n int) error {
			if n <= 5 {
				return ErrRestartSession
			}
			return nil
		}
		cfg := Config{
			Locker:              lk,
			AcquireInterval:     500 * time.Millisecond,
			RestartBackoffMax:   8 * time.Second,
			RestartBackoffReset: 5 * time.Second,
		}
		require.NoError(t, Run(ctx, cfg, rec.session))

		ends := rec.endsCopy()
		require.Len(t, ends, 6)
		// Acquires: 1..3 (sessions 1..3), 4 (brief 500ms ErrLockHeld), 5 (session 4),
		// 6..15 (sustained 5s ErrLockHeld), 16 (session 5), 17 (session 6).
		// Session 4 saw only a 500ms hold, so failing it is failure #4:
		// backoff [2s, 4s] plus the 5s sustained hold before session 5 = [7s, 9s].
		gap4to5 := ends[4].started - ends[3].ended
		require.GreaterOrEqual(t, gap4to5, 2*time.Second+5*time.Second)
		require.LessOrEqual(t, gap4to5, 4*time.Second+5*time.Second)
		// Session 5 started after a sustained 5s hold, so failures reset to 0:
		// failing session 5 is failure #1, waiting exact AcquireInterval (500ms).
		gap5to6 := ends[5].started - ends[4].ended
		require.Equal(t, 500*time.Millisecond, gap5to6)
	})
}
