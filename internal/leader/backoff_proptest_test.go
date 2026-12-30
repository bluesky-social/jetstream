package leader

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jcalabro/atmos/streaming"
	"github.com/stretchr/testify/require"
)

// TestRun_RestartBackoffStateMachineProperty drives randomized sequences of
// rapid failures, healthy sessions, standbys, brief/sustained other-leader
// holds, and transient acquire errors against Run inside synctest, checking
// every inter-session delay against an independent reference model.
func TestRun_RestartBackoffStateMachineProperty(t *testing.T) {
	t.Parallel()
	const (
		base    = 500 * time.Millisecond
		ceiling = 4 * time.Second
		reset   = 5 * time.Second
		standby = 3 * time.Second
	)
	expectedBounds := func(failures int) (time.Duration, time.Duration) {
		if failures <= 1 {
			return base, base
		}
		d := base
		for range failures - 1 {
			if d >= ceiling/2 {
				d = ceiling
				break
			}
			d *= 2
		}
		return max(base, d/2), d
	}

	type sessionStep struct {
		// preAcquire lists acquire errors before this session takes the lock.
		preAcquire []error
		runFor     time.Duration
		err        error
	}

	for seed := range uint64(35) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 0xbac0))
				nSteps := 4 + rng.IntN(7)
				steps := make([]sessionStep, nSteps)
				for i := range nSteps {
					var st sessionStep
					// Random acquire prelude: none, brief hold, sustained hold, or infra errors.
					switch rng.IntN(5) {
					case 1:
						// Brief ErrLockHeld (< reset): 1..4 polls.
						for range 1 + rng.IntN(4) {
							st.preAcquire = append(st.preAcquire, streaming.ErrLockHeld)
						}
					case 2:
						// Sustained ErrLockHeld (>= reset): 10..12 polls (5s..6s).
						for range 10 + rng.IntN(3) {
							st.preAcquire = append(st.preAcquire, streaming.ErrLockHeld)
						}
					case 3:
						// Consecutive infra errors.
						for range 1 + rng.IntN(4) {
							st.preAcquire = append(st.preAcquire, errors.New("db timeout"))
						}
					case 4:
						// Brief hold interrupted by an infra error then another brief hold.
						st.preAcquire = []error{streaming.ErrLockHeld, errors.New("db blip"), streaming.ErrLockHeld}
					}
					switch rng.IntN(4) {
					case 0, 1:
						st.runFor = time.Duration(rng.IntN(3)) * time.Second
						st.err = ErrRestartSession
					case 2:
						st.runFor = reset + time.Duration(rng.IntN(3))*time.Second
						st.err = ErrRestartSession
					case 3:
						st.runFor = 0
						st.err = ErrStandby
					}
					steps[i] = st
				}

				// Flatten acquire script across all sessions + final terminating session.
				var acqScript []error
				for _, st := range steps {
					acqScript = append(acqScript, st.preAcquire...)
					acqScript = append(acqScript, nil)
				}
				acqScript = append(acqScript, nil) // final session that cancels ctx

				ctx, cancel := bubbleCtx(t)
				defer cancel()
				acqIdx := 0
				lk := &fakeLocker{acquire: func(int) error {
					err := acqScript[acqIdx]
					acqIdx++
					return err
				}}
				rec := newRecorder(cancel, nSteps+1)
				rec.next = func(n int) error {
					if n > nSteps {
						return nil
					}
					st := steps[n-1]
					if st.runFor > 0 {
						time.Sleep(st.runFor)
					}
					return st.err
				}

				cfg := Config{
					Locker:              lk,
					Lease:               30 * time.Second,
					RenewInterval:       10 * time.Second,
					AcquireInterval:     base,
					StandbyBackoff:      standby,
					RestartBackoffMax:   ceiling,
					RestartBackoffReset: reset,
				}
				require.NoError(t, Run(ctx, cfg, rec.session))
				ends := rec.endsCopy()
				require.Len(t, ends, nSteps+1)

				// Reference model verification of every inter-session gap.
				modelFailures := 0
				for i, st := range steps {
					// Account for preAcquire wait before session i+1 (starts at ends[i].started).
					var heldContinuous time.Duration
					for _, e := range st.preAcquire {
						if errors.Is(e, streaming.ErrLockHeld) {
							heldContinuous += base
						} else {
							heldContinuous = 0
						}
					}
					if heldContinuous >= reset {
						modelFailures = 0
					}

					var loWait, hiWait time.Duration
					if errors.Is(st.err, ErrStandby) {
						modelFailures = 0
						loWait, hiWait = standby, standby
					} else {
						if st.runFor >= reset {
							modelFailures = 0
						}
						modelFailures++
						loWait, hiWait = expectedBounds(modelFailures)
					}

					// Next session's preAcquire adds wait on top of post-session wait.
					var nextPreLo, nextPreHi time.Duration
					if i+1 < len(steps) {
						acqErrs := 0
						for _, e := range steps[i+1].preAcquire {
							if errors.Is(e, streaming.ErrLockHeld) {
								acqErrs = 0
								nextPreLo += base
								nextPreHi += base
							} else {
								acqErrs++
								l, h := expectedBounds(acqErrs)
								nextPreLo += l
								nextPreHi += h
							}
						}
					}

					gap := ends[i+1].started - ends[i].ended
					require.GreaterOrEqual(t, gap, loWait+nextPreLo, "step %d", i)
					require.LessOrEqual(t, gap, hiWait+nextPreHi, "step %d", i)
				}
			})
		})
	}
}
