package main

import (
	"bufio"
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/catalog/follower"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/ingest/maintainer"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/jetstreamd"
	"github.com/bluesky-social/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream/internal/metastore"
	metapg "github.com/bluesky-social/jetstream/internal/metastore/pg"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/objstore/objcache"
	"github.com/bluesky-social/jetstream/internal/objstore/protocol"
	"github.com/bluesky-social/jetstream/internal/objstore/s3"
	"github.com/bluesky-social/jetstream/internal/oracle"
	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/pgstore/pgfixture"
	"github.com/bluesky-social/jetstream/internal/simulator/fanout"
	simhttp "github.com/bluesky-social/jetstream/internal/simulator/http"
	"github.com/bluesky-social/jetstream/internal/simulator/world"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/identity"
	atmosrepo "github.com/jcalabro/atmos/repo"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"github.com/urfave/cli/v3"
	"golang.org/x/sync/errgroup"
)

func resyncCommand() *cli.Command {
	return &cli.Command{
		Name:  "resync",
		Usage: "A/B testbed reproducing the PD #5913 live-ingest resync stall against real PostgreSQL, S3, and simulator relay",
		Description: `Models the 2026-11-24 PD #5913 live-ingest stall end-to-end against real
PostgreSQL + S3 (from 'just up') with an in-process TCP latency proxy injecting
cross-region DB RTT (default 55ms, matching pop1 -> RDS us-east-2).

In 'compare' mode (default), runs two back-to-back trials with identical seed,
giant diverging repo, live traffic rate, and production storage defaults:
  1. legacy: pre-fix path (live.Config.Repair == nil, inline ClassBulk on Consumer.Run)
  2. repair: PR #384 path (per-DID gate + durable inbox + S3 BlobStageStore + off-hot-path ClassBulk)

Measures true publish-to-follower-visible latency on unrelated live DIDs,
longest live-tail stall gap, upstream_event_timestamp_seconds lag, relay drops,
bulk drain throughput, peak heap delta, same-DID ordering, and exact archive
fold convergence against simulator ground truth.`,
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "mode", Value: "compare", Usage: "compare | legacy | repair"},
			&cli.StringFlag{Name: "trigger", Value: "chain_break", Usage: "Divergence trigger: chain_break | sync_event"},
			&cli.IntFlag{Name: "giant-records", Value: 150_000, Validator: atLeastOne[int], Usage: "Initial records in the giant diverging DID (production MaxUnfoldedEvents=65536)"},
			&cli.IntFlag{Name: "live-accounts", Value: 32, Validator: atLeastOne[int], Usage: "Unrelated live accounts emitting steady traffic"},
			&cli.Float64Flag{Name: "live-rate", Value: 150, Usage: "Unrelated live commits per second"},
			&cli.DurationFlag{Name: "pg-rtt", Value: 55 * time.Millisecond, Usage: "Injected round-trip TCP latency to PostgreSQL (0 disables proxy)"},
			&cli.DurationFlag{Name: "warmup", Value: 2 * time.Second, Usage: "Baseline live-traffic warmup before triggering divergence"},
			&cli.DurationFlag{Name: "cooldown", Value: 2 * time.Second, Usage: "Post-resync live-traffic cooldown before verifying archive"},
			&cli.IntFlag{Name: "relay-fanout-buf", Value: 2048, Validator: atLeastOne[int], Usage: "Simulator relay per-subscriber fanout buffer size"},
			&cli.BoolFlag{Name: "crash-mid-resync", Usage: "In repair/compare mode, also run a real leader crash/failover mid-resync over Postgres+S3"},
			&cli.Uint64Flag{Name: "seed", Value: 1, Usage: "Deterministic simulator seed"},
			&cli.DurationFlag{Name: "progress", Value: 2 * time.Second, Usage: "How often to print live trial telemetry"},
			&cli.BoolFlag{Name: "assert", Value: true, Usage: "Fail with non-zero exit if correctness or A/B stall-elimination assertions fail"},
		},
		Action: runResync,
	}
}

type resyncTrialResult struct {
	mode    string
	trigger string

	giantRecords int
	pgRTT        time.Duration
	liveRate     float64

	// Timings
	seedDur       time.Duration
	triggerToSync time.Duration // trigger -> first KindSync visible on follower
	bulkDrainDur  time.Duration // first KindSync visible -> last KindCreateResync visible
	totalResync   time.Duration // trigger -> resync complete (and ungated in repair mode)
	bulkRowsPerS  float64

	// Unrelated live-tail behavior
	baselineLat          summary
	duringResyncLat      summary
	maxLiveGap           time.Duration // longest wall-clock silence on unrelated live events during resync
	maxUpstreamLag       time.Duration // max (now - upstreamEventTime) observed on Consumer.Run
	unrelatedSent        int64
	unrelatedVisible     int64
	unrelatedInterleaved int64 // strictly between giantSyncSeq and giantLastResyncSeq

	// Relay & storage pressure
	relayDrops      uint64
	reconnects      float64
	liveBatches     float64
	bulkBatches     float64
	maxUnfolded     int64
	repairChunks    float64
	repairInboxRows float64
	peakHeapDelta   int64 // peak HeapAlloc - baseline HeapAlloc

	// Correctness
	giantSyncCount   int
	giantResyncCount int
	sameDIDOrdered   bool
	invariantsOK     bool
	groundTruthOK    bool
	correctnessErr   string

	// Failover specifics (only set for crash-resume trial)
	resumedFromRow uint64
}

func runResync(ctx context.Context, cmd *cli.Command) error {
	mode := cmd.String("mode")
	switch mode {
	case "compare", "legacy", "repair":
	default:
		return fmt.Errorf("--mode must be compare, legacy, or repair (got %q)", mode)
	}
	trigger := cmd.String("trigger")
	switch trigger {
	case "chain_break", "sync_event":
	default:
		return fmt.Errorf("--trigger must be chain_break or sync_event (got %q)", trigger)
	}
	if cmd.Float64("live-rate") <= 0 {
		return errors.New("--live-rate must be > 0")
	}

	var results []*resyncTrialResult
	var legacyRes, repairRes *resyncTrialResult

	if mode == "compare" || mode == "legacy" {
		res, err := runResyncTrial(ctx, cmd, false)
		if err != nil {
			return fmt.Errorf("legacy trial: %w", err)
		}
		legacyRes = res
		results = append(results, res)
		printResyncTrial(os.Stdout, res)
	}
	if mode == "compare" || mode == "repair" {
		res, err := runResyncTrial(ctx, cmd, true)
		if err != nil {
			return fmt.Errorf("repair trial: %w", err)
		}
		repairRes = res
		results = append(results, res)
		printResyncTrial(os.Stdout, res)
	}
	if cmd.Bool("crash-mid-resync") && (mode == "compare" || mode == "repair") {
		crashRes, err := runResyncCrashTrial(ctx, cmd)
		if err != nil {
			return fmt.Errorf("crash-resume trial: %w", err)
		}
		results = append(results, crashRes)
		printResyncTrial(os.Stdout, crashRes)
	}

	if legacyRes != nil && repairRes != nil {
		fmt.Println()
		printResyncComparison(os.Stdout, legacyRes, repairRes)
	}

	if cmd.Bool("assert") {
		var errs []error
		for _, r := range results {
			if !r.invariantsOK || !r.groundTruthOK || !r.sameDIDOrdered {
				errs = append(errs, fmt.Errorf("%s correctness failed: %s", r.mode, r.correctnessErr))
			}
			if r.giantSyncCount != 1 {
				errs = append(errs, fmt.Errorf("%s expected exactly 1 KindSync, got %d", r.mode, r.giantSyncCount))
			}
		}
		if repairRes != nil {
			if repairRes.unrelatedInterleaved == 0 {
				errs = append(errs, errors.New("repair: zero unrelated live events interleaved during bulk publish"))
			}
			if repairRes.relayDrops > 0 || repairRes.reconnects > 0 {
				errs = append(errs, fmt.Errorf("repair: unexpected relay drops (%d) or reconnects (%.0f)", repairRes.relayDrops, repairRes.reconnects))
			}
			if legacyRes != nil && repairRes.maxLiveGap >= legacyRes.maxLiveGap {
				errs = append(errs, fmt.Errorf("repair max live gap (%s) did not improve over legacy (%s)",
					repairRes.maxLiveGap.Round(time.Millisecond), legacyRes.maxLiveGap.Round(time.Millisecond)))
			}
		}
		if err := errors.Join(errs...); err != nil {
			return fmt.Errorf("resync proof assertions failed:\n%w", err)
		}
	}
	return nil
}

// resyncStack holds a fresh real PostgreSQL + S3 + optional TCP RTT proxy
// backing one trial.
type resyncStack struct {
	logger    *slog.Logger
	adminPG   string
	directURL string
	activeURL string
	archiveID [16]byte
	blob      objstore.Blob
	proxy     *tcpLatencyProxy
	dropDB    func(context.Context) error
}

func openResyncStack(ctx context.Context, cmd *cli.Command) (*resyncStack, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(cmd.String("log-level"))); err != nil {
		return nil, fmt.Errorf("--log-level: %w", err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	admin := cmd.String("pg-url")
	if admin == "" {
		return nil, errors.New("--pg-url (JETSTREAM_BENCH_PG_URL) is required")
	}
	if cmd.String("s3-endpoint") == "" || cmd.String("s3-bucket") == "" {
		return nil, errors.New("--s3-endpoint and --s3-bucket (JETSTREAM_S3_ENDPOINT, JETSTREAM_S3_BUCKET) are required")
	}

	directURL, drop, err := pgfixture.CreateDatabase(ctx, admin)
	if err != nil {
		return nil, err
	}
	s := &resyncStack{
		logger:    logger,
		adminPG:   admin,
		directURL: directURL,
		activeURL: directURL,
		dropDB:    drop,
	}
	cleanup := func(err error) (*resyncStack, error) {
		s.Close(cmd.Bool("keep"))
		return nil, err
	}

	// Initialize schema over direct localhost (0ms RTT) so setup stays fast.
	initStore, err := pgstore.Open(ctx, pgstore.Config{URL: directURL, MaxConns: 4})
	if err != nil {
		return cleanup(err)
	}
	var id [16]byte
	_, _ = crand.Read(id[:])
	if err := initStore.Initialize(ctx, id); err != nil {
		initStore.Close()
		return cleanup(err)
	}
	arch, err := initStore.CheckVersions(ctx)
	initStore.Close()
	if err != nil {
		return cleanup(err)
	}
	s.archiveID = arch.ArchiveID

	var prefix [8]byte
	_, _ = crand.Read(prefix[:])
	s.blob, err = s3.New(ctx, s3.Config{
		Endpoint:  cmd.String("s3-endpoint"),
		Region:    cmd.String("s3-region"),
		Bucket:    cmd.String("s3-bucket"),
		Prefix:    "storagebench-resync/" + hex.EncodeToString(prefix[:]) + "/",
		PathStyle: cmd.Bool("s3-path-style"),
	})
	if err != nil {
		return cleanup(err)
	}
	if err := objstore.Probe(ctx, s.blob, s.archiveID); err != nil {
		return cleanup(err)
	}

	if rtt := cmd.Duration("pg-rtt"); rtt > 0 {
		u, err := url.Parse(directURL)
		if err != nil {
			return cleanup(fmt.Errorf("parse pg url: %w", err))
		}
		p, err := startTCPLatencyProxy(u.Host, rtt)
		if err != nil {
			return cleanup(fmt.Errorf("start pg tcp latency proxy: %w", err))
		}
		s.proxy = p
		u.Host = p.Addr()
		s.activeURL = u.String()
	}

	return s, nil
}

func (s *resyncStack) Close(keep bool) {
	if s.proxy != nil {
		_ = s.proxy.Close()
	}
	if keep {
		fmt.Printf("kept scratch database %s\n", pgstore.RedactURL(s.directURL))
		return
	}
	if s.dropDB != nil {
		dctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := s.dropDB(dctx); err != nil {
			fmt.Fprintln(os.Stderr, "storagebench:", err)
		}
	}
}

func (s *resyncStack) openPool(ctx context.Context, cmd *cli.Command, m *pgstore.Metrics) (*pgstore.Store, error) {
	return pgstore.Open(ctx, pgstore.Config{
		URL:      s.activeURL,
		MaxConns: int32(cmd.Int("pg-max-conns")),
		Metrics:  m,
	})
}

func (s *resyncStack) openDirectPool(ctx context.Context) (*pgstore.Store, error) {
	return pgstore.Open(ctx, pgstore.Config{
		URL:      s.directURL,
		MaxConns: 4,
	})
}

// buildResyncWorld builds a fresh simulator world with 1 giant account (idx 0)
// holding giantRecords deterministic posts plus liveAccounts unrelated accounts.
func buildResyncWorld(ctx context.Context, seed uint64, liveAccounts, giantRecords, fanoutBuf int) (
	w *world.World,
	fan *fanout.Registry,
	srv *httptest.Server,
	dir *identity.Directory,
	xc *xrpc.Client,
	seedDur time.Duration,
	cleanup func(),
	err error,
) {
	tmpDir, err := os.MkdirTemp("", "storagebench-resync-world-*")
	if err != nil {
		return nil, nil, nil, nil, nil, 0, nil, err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	cfg := world.DefaultConfig()
	cfg.DataDir = tmpDir
	cfg.Seed = seed
	cfg.Accounts = 1 + liveAccounts
	cfg.InitialRecords = 0
	cfg.InitialRecordsMax = 0
	cfg.CacheBytes = 256 << 20
	cfg.MinimalCommitDiffs = true
	w, err = world.New(ctx, cfg)
	if err != nil {
		return nil, nil, nil, nil, nil, 0, nil, err
	}
	if _, err = w.EnsureSeed(); err != nil {
		_ = w.Close()
		return nil, nil, nil, nil, nil, 0, nil, err
	}
	if err = w.Bootstrap(ctx, slog.New(slog.DiscardHandler)); err != nil {
		_ = w.Close()
		return nil, nil, nil, nil, nil, 0, nil, err
	}
	fan = fanout.New(fanoutBuf)
	if err = w.AttachRuntime(rand.New(rand.NewPCG(seed^0x1337, 37)), fan); err != nil {
		_ = w.Close()
		return nil, nil, nil, nil, nil, 0, nil, err
	}

	seedStart := time.Now()
	if err = w.SeedAccountRecords(ctx, 0, giantRecords); err != nil {
		_ = w.Close()
		return nil, nil, nil, nil, nil, 0, nil, err
	}
	seedDur = time.Since(seedStart)

	srv = httptest.NewServer(nil)
	srv.Config.Handler = simhttp.NewHandlerWithOptions(w, srv.URL, simhttp.HandlerOptions{})

	dir = &identity.Directory{
		Resolver: &identity.DefaultResolver{
			PLCURL:     gt.Some(srv.URL),
			HTTPClient: gt.Some(http.DefaultClient),
		},
		SkipHandleVerification: true,
	}
	xc = &xrpc.Client{Host: srv.URL, HTTPClient: gt.Some(http.DefaultClient)}

	cleanup = func() {
		srv.Close()
		_ = w.Close()
		_ = os.RemoveAll(tmpDir)
	}
	return w, fan, srv, dir, xc, seedDur, cleanup, nil
}

// resyncObserver tracks real-time follower visibility, live-tail latency, and
// wall-clock live-tail stall gaps during a trial.
type observerPhase int

const (
	obsPhaseWarmup observerPhase = iota
	obsPhaseResync
	obsPhaseCooldown
)

type resyncObserver struct {
	giantDID string

	mu                   sync.Mutex
	pubTimes             map[string]time.Time
	phase                observerPhase
	windowStart          time.Time
	lastUnrelatedVisible time.Time
	maxLiveGap           time.Duration
	baseClockOffset      time.Duration
	hasClockOffset       bool

	baselineLat     samples
	duringResyncLat samples

	unrelatedVisible atomic.Int64
	giantSyncAt      atomic.Int64 // unix nano
	giantLastResync  atomic.Int64 // unix nano
	giantResyncCount atomic.Int64
	giantSyncSeq     atomic.Uint64
	giantLastSeq     atomic.Uint64
	maxUpstreamLagNs atomic.Int64
}

func newResyncObserver(giantDID string) *resyncObserver {
	return &resyncObserver{
		giantDID: giantDID,
		pubTimes: make(map[string]time.Time, 8192),
	}
}

func (o *resyncObserver) recordPublish(did, rkey string, at time.Time) {
	o.mu.Lock()
	o.pubTimes[did+"/"+rkey] = at
	o.mu.Unlock()
}

func (o *resyncObserver) startResyncWindow(at time.Time) {
	o.mu.Lock()
	o.phase = obsPhaseResync
	o.windowStart = at
	o.lastUnrelatedVisible = at
	o.mu.Unlock()
}

func (o *resyncObserver) endResyncWindow(at time.Time) {
	o.mu.Lock()
	if o.phase == obsPhaseResync {
		if gap := at.Sub(o.lastUnrelatedVisible); gap > o.maxLiveGap {
			o.maxLiveGap = gap
		}
		o.phase = obsPhaseCooldown
	}
	o.mu.Unlock()
}

func (o *resyncObserver) currentLiveGap(now time.Time) time.Duration {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.phase != obsPhaseResync {
		return o.maxLiveGap
	}
	gap := now.Sub(o.lastUnrelatedVisible)
	return max(gap, o.maxLiveGap)
}

func (o *resyncObserver) noteUpstreamTime(ts, now time.Time) {
	if ts.IsZero() {
		return
	}
	// The simulator uses a synthetic logical clock; subtract the warmup
	// clock offset so we measure true backlog growth during the resync.
	raw := now.Sub(ts)
	o.mu.Lock()
	if !o.hasClockOffset || o.phase == obsPhaseWarmup && raw < o.baseClockOffset {
		o.baseClockOffset = raw
		o.hasClockOffset = true
	}
	lag := raw - o.baseClockOffset
	phase := o.phase
	o.mu.Unlock()
	if phase == obsPhaseResync && lag > 0 {
		storeMax(&o.maxUpstreamLagNs, lag.Nanoseconds())
	}
}

func (o *resyncObserver) observeEvent(ev *segment.Event, now time.Time) {
	if ev.DID == o.giantDID {
		switch ev.Kind {
		case segment.KindSync:
			o.giantSyncSeq.CompareAndSwap(0, ev.Seq)
			o.giantSyncAt.CompareAndSwap(0, now.UnixNano())
		case segment.KindCreateResync:
			o.giantResyncCount.Add(1)
			o.giantLastSeq.Store(ev.Seq)
			o.giantLastResync.Store(now.UnixNano())
		}
		return
	}

	if ev.Kind != segment.KindCreate && ev.Kind != segment.KindUpdate && ev.Kind != segment.KindDelete {
		return
	}
	key := ev.DID + "/" + ev.Rkey
	o.mu.Lock()
	pub, hasPub := o.pubTimes[key]
	if hasPub {
		delete(o.pubTimes, key)
	}
	phase := o.phase
	if phase == obsPhaseResync && hasPub {
		if gap := now.Sub(o.lastUnrelatedVisible); gap > o.maxLiveGap {
			o.maxLiveGap = gap
		}
		o.lastUnrelatedVisible = now
	}
	o.mu.Unlock()

	if !hasPub {
		return
	}
	o.unrelatedVisible.Add(1)
	lat := max(now.Sub(pub), 0)
	switch phase {
	case obsPhaseWarmup:
		o.baselineLat.add(lat)
	case obsPhaseResync:
		o.duringResyncLat.add(lat)
	}
}

func runResyncTrial(ctx context.Context, cmd *cli.Command, useRepair bool) (*resyncTrialResult, error) {
	modeName := "legacy"
	if useRepair {
		modeName = "repair"
	}
	trigger := cmd.String("trigger")
	giantRecords := cmd.Int("giant-records")
	liveAccounts := cmd.Int("live-accounts")
	liveRate := cmd.Float64("live-rate")
	pgRTT := cmd.Duration("pg-rtt")
	warmup := cmd.Duration("warmup")
	cooldown := cmd.Duration("cooldown")
	seed := cmd.Uint64("seed")
	progressEvery := cmd.Duration("progress")

	fmt.Printf("\n=== trial: %s (trigger=%s giant=%d live_rate=%.0f/s pg_rtt=%s) ===\n",
		modeName, trigger, giantRecords, liveRate, pgRTT)

	stack, err := openResyncStack(ctx, cmd)
	if err != nil {
		return nil, err
	}
	defer stack.Close(cmd.Bool("keep"))

	w, fan, srv, dir, xc, seedDur, worldCleanup, err := buildResyncWorld(
		ctx, seed, liveAccounts, giantRecords, cmd.Int("relay-fanout-buf"),
	)
	if err != nil {
		return nil, err
	}
	defer worldCleanup()

	giantAcct, err := w.LoadAccount(0)
	if err != nil {
		return nil, err
	}
	liveAccts := make([]world.Account, liveAccounts)
	for i := range liveAccounts {
		a, err := w.LoadAccount(i + 1)
		if err != nil {
			return nil, err
		}
		liveAccts[i] = a
	}
	fmt.Printf("  seeded giant account %s with %d records in %s\n", giantAcct.DID, giantRecords, seedDur.Round(time.Millisecond))

	leaderPod := newPod()
	leaderDB, err := stack.openPool(ctx, cmd, nil)
	if err != nil {
		return nil, err
	}
	defer leaderDB.Close()

	followerDB, err := stack.openPool(ctx, cmd, nil)
	if err != nil {
		return nil, err
	}
	defer followerDB.Close()

	st := jetstreamd.DefaultStorageConfig()
	lease := leaderDB.NewLease()
	if err := lease.Acquire(ctx, time.Hour); err != nil {
		return nil, err
	}
	defer func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer rcancel()
		_ = lease.Release(rctx)
	}()

	sess := catalog.NewSession(catalog.SessionConfig{
		DB:            leaderDB,
		Epoch:         lease.Epoch(),
		Metrics:       leaderPod.catalog,
		LeaderMetrics: leaderPod.leader,
	})
	if _, err := sess.InitNamespace(ctx, catalog.Main, nil); err != nil {
		return nil, err
	}
	meta := metapg.New(metapg.Config{
		DB: leaderDB,
		Commit: func(ctx context.Context, ops []metastore.Op) error {
			_, err := sess.CommitMeta(ctx, ops)
			return err
		},
	})
	if err := lifecycle.WritePhase(ctx, meta, lifecycle.PhaseSteadyState, time.Now()); err != nil {
		return nil, err
	}
	if startTip := w.CurrentSeq(); startTip > 0 {
		if err := meta.Set(ctx, []byte(live.CursorKey), metastore.EncodeVersionedUint64LE(1, uint64(startTip))); err != nil {
			return nil, err
		}
	}

	cache := objcache.New(objcache.Config{MaxBytes: st.ObjectCacheBytes, Memory: leaderPod.memory})
	uploader, err := protocol.NewUploader(protocol.UploaderConfig{
		Blob:        stack.blob,
		ArchiveID:   stack.archiveID,
		GCDelay:     st.GC.Delay,
		OrphanAge:   st.GC.OrphanAge,
		Concurrency: st.S3.UploadConcurrency,
		Metrics:     leaderPod.protocol,
	})
	if err != nil {
		return nil, err
	}
	objects, err := protocol.NewReader(protocol.ReaderConfig{
		Rows:           protocol.DBRows{DB: leaderDB},
		Blob:           stack.blob,
		ArchiveID:      stack.archiveID,
		Cache:          cache,
		Metrics:        leaderPod.protocol,
		CatalogMetrics: leaderPod.catalog,
	})
	if err != nil {
		return nil, err
	}

	runCtx, cancelRun := context.WithCancelCause(ctx)
	defer cancelRun(nil)
	onFailure := func(err error) { cancelRun(err) }

	mm := maintainer.NewMetrics(leaderPod.reg)
	m, err := maintainer.Open(runCtx, maintainer.Config{
		Session:         sess,
		Uploader:        uploader,
		Objects:         objects,
		Cache:           cache,
		ReadConcurrency: st.S3.ReadConcurrency,
		Logger:          stack.logger,
		Metrics:         mm,
		OnFailure:       onFailure,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = m.Close() }()
	resume, err := m.Rebuild(runCtx, maintainer.RebuildConfig{BlockMaxAge: st.BlockMaxAge})
	if err != nil {
		return nil, err
	}

	followerPod := newPod()
	followerCache := objcache.New(objcache.Config{MaxBytes: st.ObjectCacheBytes, Memory: followerPod.memory})
	f, err := follower.New(follower.Config{
		DB:              followerDB,
		Listener:        followerDB,
		Blob:            stack.blob,
		ArchiveID:       stack.archiveID,
		Cache:           followerCache,
		PollInterval:    st.CatalogPollInterval,
		MaxViewAge:      st.MaxViewAge,
		ReadConcurrency: st.S3.ReadConcurrency,
		ReadLogBytes:    256 << 20,
		Logger:          stack.logger,
		Metrics:         followerPod.follower,
		CatalogMetrics:  followerPod.catalog,
		ProtocolMetrics: followerPod.protocol,
		IngestMetrics:   followerPod.ingest,
	})
	if err != nil {
		return nil, err
	}

	stateStore := syncstate.New(meta)
	verifier, err := atmossync.NewVerifier(atmossync.VerifierOptions{
		Directory:  dir,
		StateStore: stateStore,
		SyncClient: gt.Some(atmossync.NewClient(atmossync.Options{Client: xc, Directory: gt.Some(dir)})),
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = verifier.Close() }()

	liveMetrics := live.NewMetrics(leaderPod.reg)
	dropMetrics := ingest.NewDropMetrics(leaderPod.reg)
	repairMetrics := repair.NewMetrics(leaderPod.reg)

	var rep *repair.Coordinator
	if useRepair {
		stagePrefix := objstore.FormatUUID(stack.archiveID) + "/repair/"
		stageStore := repair.NewBlobStageStore(stack.blob, stagePrefix)
		rep, err = repair.New(repair.Config{
			Store:          meta,
			Stage:          stageStore,
			SyncStateStore: stateStore,
			DropMetrics:    dropMetrics,
			Metrics:        repairMetrics,
			Logger:         stack.logger,
			FetchRepo:      makeBenchRepairFetcher(dir, xc),
		})
		if err != nil {
			return nil, err
		}
		if err := rep.Recover(runCtx); err != nil {
			return nil, err
		}
	}

	obs := newResyncObserver(string(giantAcct.DID))
	hotCfg := &ingest.HotConfig{
		Session:           sess,
		Uploader:          uploader,
		Sink:              m,
		Resume:            resume,
		BatchMaxAge:       st.Hot.BatchMaxAge,
		BlockMaxAge:       st.BlockMaxAge,
		UploadConcurrency: st.S3.UploadConcurrency,
		InlineBytesPerSec: st.Hot.InlineBytesPerSec,
		BulkPendingBytes:  st.Hot.BulkPendingBytes,
		PendingBytes:      st.Hot.PendingBytes,
		MaxUnfoldedEvents: int64(st.Hot.MaxUnfoldedEvents),
		OnCommit:          func(uint64) { f.Doorbell() },
		OnFailure:         onFailure,
	}

	consumer, err := live.Open(live.Config{
		Store:               meta,
		SeqKey:              catalog.MainSeqKey,
		CursorKey:           live.CursorKey,
		RelayURL:            srv.URL,
		Logger:              stack.logger,
		Verifier:            verifier,
		SyncStateStore:      stateStore,
		Repair:              rep,
		Metrics:             liveMetrics,
		DropMetrics:         dropMetrics,
		WriterMetrics:       leaderPod.ingest,
		Hot:                 hotCfg,
		OnUpstreamEventTime: obs.noteUpstreamTime,
		ReconnectBackoff: &streaming.BackoffPolicy{
			InitialDelay: gt.Some(10 * time.Millisecond),
			MaxDelay:     gt.Some(50 * time.Millisecond),
			Multiplier:   gt.Some(1.0),
			Jitter:       gt.Some(false),
		},
	})
	if err != nil {
		return nil, err
	}
	closeConsumer := sync.OnceValue(consumer.Close)
	defer func() { _ = closeConsumer() }()

	g, gctx := errgroup.WithContext(runCtx)
	g.Go(func() error {
		if err := f.Run(gctx); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		return nil
	})
	if err := waitLog(gctx, f); err != nil {
		return nil, err
	}

	// Tail the real follower's readable log.
	g.Go(func() error {
		cursor := uint64(1)
		for {
			l := f.Log()
			entries, notify, ok, atTip := l.ReadFrom(cursor, 4096)
			switch {
			case ok:
				now := time.Now()
				for _, e := range entries {
					ev := e.Event()
					obs.observeEvent(ev, now)
					cursor = ev.Seq + 1
				}
			case atTip:
				select {
				case <-gctx.Done():
					return nil
				case <-notify:
				}
			default:
				cursor = l.FloorSeq()
			}
		}
	})

	g.Go(func() error {
		if err := consumer.Run(gctx); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
		return nil
	})
	if rep != nil {
		g.Go(func() error {
			if err := rep.Run(gctx); err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
			return nil
		})
	}

	// Step 1: Establish baseline chain state on giant + all live accounts.
	if _, _, err := w.GenerateRecordOpForTest(gctx, 0, "create", "app.bsky.feed.post", "baseline-giant"); err != nil {
		return nil, err
	}
	for i := range liveAccounts {
		if _, _, err := w.GenerateRecordOpForTest(gctx, i+1, "create", "app.bsky.feed.post", fmt.Sprintf("baseline-live-%03d", i)); err != nil {
			return nil, err
		}
	}
	baselineTip := w.CurrentSeq()
	if err := waitCondition(gctx, 30*time.Second, func() bool {
		return consumer.LastUpstreamSeq() >= baselineTip && f.Log().TipSeq() >= uint64(1+liveAccounts)
	}); err != nil {
		return nil, fmt.Errorf("baseline commits did not land: %w", err)
	}

	// Sample baseline heap after seeding + baseline commits.
	runtime.GC()
	var baseMem runtime.MemStats
	runtime.ReadMemStats(&baseMem)
	var peakHeapAlloc atomic.Int64
	peakHeapAlloc.Store(int64(baseMem.HeapAlloc))
	var maxUnfolded atomic.Int64

	// Start steady unrelated live traffic generator.
	trafficCtx, stopTraffic := context.WithCancel(gctx)
	var unrelatedSent atomic.Int64
	var trafficWG sync.WaitGroup
	trafficWG.Add(1)
	go func() {
		defer trafficWG.Done()
		interval := time.Duration(float64(time.Second) / liveRate)
		if interval < time.Millisecond {
			interval = time.Millisecond
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var n int64
		for {
			select {
			case <-trafficCtx.Done():
				return
			case <-ticker.C:
				idx := int(n%int64(liveAccounts)) + 1
				acct := liveAccts[idx-1]
				rkey := fmt.Sprintf("live-%07d", n)
				n++
				pubAt := time.Now()
				obs.recordPublish(string(acct.DID), rkey, pubAt)
				if _, _, gerr := w.GenerateRecordOpForTest(trafficCtx, idx, "create", "app.bsky.feed.post", rkey); gerr != nil {
					return
				}
				unrelatedSent.Add(1)
			}
		}
	}()

	// Warmup to establish baseline unrelated live latency.
	select {
	case <-gctx.Done():
		stopTraffic()
		trafficWG.Wait()
		return nil, context.Cause(gctx)
	case <-time.After(warmup):
	}

	// Telemetry + memory sampler during the resync window.
	sampleCtx, stopSample := context.WithCancel(gctx)
	var sampleWG sync.WaitGroup
	sampleWG.Add(1)
	trialStart := time.Now()
	go func() {
		defer sampleWG.Done()
		memTick := time.NewTicker(100 * time.Millisecond)
		defer memTick.Stop()
		lastPrint := time.Now()
		lastVis := obs.unrelatedVisible.Load()
		var ms runtime.MemStats
		for {
			select {
			case <-sampleCtx.Done():
				return
			case now := <-memTick.C:
				runtime.ReadMemStats(&ms)
				storeMax(&peakHeapAlloc, int64(ms.HeapAlloc))
				unfolded := int64(gaugeValue(leaderPod.ingest.HotUnfoldedEvents))
				storeMax(&maxUnfolded, unfolded)
				if progressEvery > 0 && now.Sub(lastPrint) >= progressEvery {
					curVis := obs.unrelatedVisible.Load()
					dt := now.Sub(lastPrint).Seconds()
					visRate := float64(curVis-lastVis) / max(dt, 0.001)
					lastVis = curVis
					lastPrint = now
					fmt.Printf("  [%s +%s] live_vis=%.0f/s max_gap=%s bulk_rows=%d/%d unfolded=%d relay_drops=%d heap=%s\n",
						modeName,
						now.Sub(trialStart).Round(time.Second),
						visRate,
						obs.currentLiveGap(now).Round(time.Millisecond),
						obs.giantResyncCount.Load(), giantRecords,
						unfolded,
						fan.TotalDrops(),
						mib(float64(ms.HeapAlloc)),
					)
				}
			}
		}
	}()

	// Step 2: Trigger divergence on the giant DID!
	triggerAt := time.Now()
	obs.startResyncWindow(triggerAt)
	switch trigger {
	case "chain_break":
		_, err = w.GenerateSilentMutationThenCommitForTest(gctx, 0)
	case "sync_event":
		_, err = w.GenerateSilentMutationThenSyncForTest(gctx, 0)
	}
	if err != nil {
		stopSample()
		stopTraffic()
		sampleWG.Wait()
		trafficWG.Wait()
		return nil, fmt.Errorf("trigger divergence: %w", err)
	}

	// Wait until the resync starts (either repair gate activates or KindSync lands),
	// then emit a post-divergence delete + create on the giant DID itself so we
	// verify same-DID ordering and inbox replay under real Postgres+S3!
	if err := waitCondition(gctx, 60*time.Second, func() bool {
		if rep != nil && rep.IsGated(giantAcct.DID) {
			return true
		}
		return obs.giantSyncSeq.Load() > 0
	}); err != nil {
		stopSample()
		stopTraffic()
		sampleWG.Wait()
		trafficWG.Wait()
		return nil, fmt.Errorf("resync never started: %w", err)
	}

	if _, _, err := w.GenerateRecordOpForTest(gctx, 0, "delete", "app.bsky.feed.post", "seed000010"); err != nil {
		stopSample()
		stopTraffic()
		sampleWG.Wait()
		trafficWG.Wait()
		return nil, fmt.Errorf("post-resync giant delete: %w", err)
	}
	if _, _, err := w.GenerateRecordOpForTest(gctx, 0, "create", "app.bsky.feed.post", "post-resync-create"); err != nil {
		stopSample()
		stopTraffic()
		sampleWG.Wait()
		trafficWG.Wait()
		return nil, fmt.Errorf("post-resync giant create: %w", err)
	}

	// Step 3: Wait for giant resync to finish completely on the follower.
	if err := waitCondition(gctx, 10*time.Minute, func() bool {
		if obs.giantResyncCount.Load() < int64(giantRecords) {
			return false
		}
		if rep != nil && rep.IsGated(giantAcct.DID) {
			return false
		}
		return true
	}); err != nil {
		stopSample()
		stopTraffic()
		sampleWG.Wait()
		trafficWG.Wait()
		return nil, fmt.Errorf("resync did not complete: %w", err)
	}
	resyncDoneAt := time.Now()
	obs.endResyncWindow(resyncDoneAt)

	// Cooldown with live traffic, then stop generator and drain.
	select {
	case <-gctx.Done():
	case <-time.After(cooldown):
	}
	stopTraffic()
	trafficWG.Wait()

	finalTip := w.CurrentSeq()
	if err := waitCondition(gctx, 2*time.Minute, func() bool {
		if rep != nil && rep.IsGated(giantAcct.DID) {
			return false
		}
		return consumer.LastUpstreamSeq() >= finalTip && f.Log().TipSeq() >= consumer.Writer().NextSeq()
	}); err != nil {
		stopSample()
		sampleWG.Wait()
		return nil, fmt.Errorf("final drain did not finish (cursor=%d/%d, tip=%d/%d): %w",
			consumer.LastUpstreamSeq(), finalTip, f.Log().TipSeq(), consumer.Writer().NextSeq(), err)
	}
	if rep != nil {
		if err := rep.WaitIdle(gctx); err != nil {
			stopSample()
			sampleWG.Wait()
			return nil, fmt.Errorf("repair wait idle: %w", err)
		}
	}
	if err := waitMaintainer(gctx, mm, leaderPod); err != nil {
		stopSample()
		sampleWG.Wait()
		return nil, err
	}

	stopSample()
	sampleWG.Wait()

	// Graceful shutdown of writer, consumer, maintainer, follower.
	cancelRun(nil)
	_ = g.Wait()
	_ = closeConsumer()
	_ = m.Close()

	// Step 4: Full archive correctness verification from real Postgres + real S3
	// using a direct pool (0ms RTT) so reading back 80k+ rows stays fast.
	res := &resyncTrialResult{
		mode:             modeName,
		trigger:          trigger,
		giantRecords:     giantRecords,
		pgRTT:            pgRTT,
		liveRate:         liveRate,
		seedDur:          seedDur,
		totalResync:      resyncDoneAt.Sub(triggerAt),
		baselineLat:      obs.baselineLat.summary(),
		duringResyncLat:  obs.duringResyncLat.summary(),
		maxLiveGap:       obs.currentLiveGap(resyncDoneAt),
		maxUpstreamLag:   time.Duration(obs.maxUpstreamLagNs.Load()),
		unrelatedSent:    unrelatedSent.Load(),
		unrelatedVisible: obs.unrelatedVisible.Load(),
		relayDrops:       fan.TotalDrops(),
		reconnects:       counterValue(liveMetrics.Reconnects),
		liveBatches: counterValue(leaderPod.ingest.HotBatches.WithLabelValues("live", "inline")) +
			counterValue(leaderPod.ingest.HotBatches.WithLabelValues("live", "pointer")),
		bulkBatches: counterValue(leaderPod.ingest.HotBatches.WithLabelValues("bulk", "inline")) +
			counterValue(leaderPod.ingest.HotBatches.WithLabelValues("bulk", "pointer")),
		maxUnfolded:     maxUnfolded.Load(),
		repairChunks:    counterValue(repairMetrics.BulkChunks),
		repairInboxRows: counterValue(repairMetrics.InboxCaptured),
		peakHeapDelta:   max(peakHeapAlloc.Load()-int64(baseMem.HeapAlloc), 0),
	}
	if syncAt := obs.giantSyncAt.Load(); syncAt > 0 {
		res.triggerToSync = time.Unix(0, syncAt).Sub(triggerAt)
		if lastAt := obs.giantLastResync.Load(); lastAt > syncAt {
			res.bulkDrainDur = time.Unix(0, lastAt).Sub(time.Unix(0, syncAt))
			if res.bulkDrainDur > 0 {
				res.bulkRowsPerS = float64(obs.giantResyncCount.Load()) / res.bulkDrainDur.Seconds()
			}
		}
	}

	if err := verifyResyncArchive(ctx, stack, w, string(giantAcct.DID), res); err != nil {
		return nil, err
	}
	return res, nil
}

// runResyncCrashTrial runs a real mid-resync leader crash + epoch-2 failover
// against real PostgreSQL + real S3 (BlobStageStore) under --pg-rtt.
func runResyncCrashTrial(ctx context.Context, cmd *cli.Command) (*resyncTrialResult, error) {
	giantRecords := cmd.Int("giant-records")
	liveAccounts := cmd.Int("live-accounts")
	liveRate := cmd.Float64("live-rate")
	pgRTT := cmd.Duration("pg-rtt")
	seed := cmd.Uint64("seed") + 100

	fmt.Printf("\n=== trial: repair-crash-resume (giant=%d live_rate=%.0f/s pg_rtt=%s) ===\n",
		giantRecords, liveRate, pgRTT)

	stack, err := openResyncStack(ctx, cmd)
	if err != nil {
		return nil, err
	}
	defer stack.Close(cmd.Bool("keep"))

	w, fan, srv, dir, xc, seedDur, worldCleanup, err := buildResyncWorld(
		ctx, seed, liveAccounts, giantRecords, cmd.Int("relay-fanout-buf"),
	)
	if err != nil {
		return nil, err
	}
	defer worldCleanup()

	giantAcct, err := w.LoadAccount(0)
	if err != nil {
		return nil, err
	}
	liveAccts := make([]world.Account, liveAccounts)
	for i := range liveAccounts {
		a, err := w.LoadAccount(i + 1)
		if err != nil {
			return nil, err
		}
		liveAccts[i] = a
	}
	fmt.Printf("  seeded giant account %s with %d records in %s\n", giantAcct.DID, giantRecords, seedDur.Round(time.Millisecond))

	st := jetstreamd.DefaultStorageConfig()
	stagePrefix := objstore.FormatUUID(stack.archiveID) + "/repair/"

	// Shared follower across both leader epochs.
	followerPod := newPod()
	followerDB, err := stack.openPool(ctx, cmd, nil)
	if err != nil {
		return nil, err
	}
	defer followerDB.Close()
	followerCache := objcache.New(objcache.Config{MaxBytes: st.ObjectCacheBytes, Memory: followerPod.memory})
	f, err := follower.New(follower.Config{
		DB:              followerDB,
		Listener:        followerDB,
		Blob:            stack.blob,
		ArchiveID:       stack.archiveID,
		Cache:           followerCache,
		PollInterval:    st.CatalogPollInterval,
		MaxViewAge:      st.MaxViewAge,
		ReadConcurrency: st.S3.ReadConcurrency,
		ReadLogBytes:    256 << 20,
		Logger:          stack.logger,
		Metrics:         followerPod.follower,
		CatalogMetrics:  followerPod.catalog,
		ProtocolMetrics: followerPod.protocol,
		IngestMetrics:   followerPod.ingest,
	})
	if err != nil {
		return nil, err
	}
	obs := newResyncObserver(string(giantAcct.DID))

	followerCtx, cancelFollower := context.WithCancel(ctx)
	defer cancelFollower()
	var followerWG sync.WaitGroup
	followerWG.Add(1)
	go func() {
		defer followerWG.Done()
		_ = f.Run(followerCtx)
	}()

	type crashLeader struct {
		rep           *repair.Coordinator
		consumer      *live.Consumer
		mm            *maintainer.Metrics
		pod           *pod
		liveMetrics   *live.Metrics
		repairMetrics *repair.Metrics
		stop          func()
	}

	// Helper to boot one leader epoch over the same real Postgres + S3.
	startLeader := func(initNS bool) (*crashLeader, error) {
		p := newPod()
		db, err := stack.openPool(ctx, cmd, nil)
		if err != nil {
			return nil, err
		}
		lease := db.NewLease()
		if err := lease.Acquire(ctx, time.Hour); err != nil {
			db.Close()
			return nil, err
		}
		sess := catalog.NewSession(catalog.SessionConfig{
			DB:            db,
			Epoch:         lease.Epoch(),
			Metrics:       p.catalog,
			LeaderMetrics: p.leader,
		})
		if initNS {
			if _, err := sess.InitNamespace(ctx, catalog.Main, nil); err != nil {
				_ = lease.Release(ctx)
				db.Close()
				return nil, err
			}
		}
		meta := metapg.New(metapg.Config{
			DB: db,
			Commit: func(ctx context.Context, ops []metastore.Op) error {
				_, err := sess.CommitMeta(ctx, ops)
				return err
			},
		})
		if initNS {
			if err := lifecycle.WritePhase(ctx, meta, lifecycle.PhaseSteadyState, time.Now()); err != nil {
				_ = lease.Release(ctx)
				db.Close()
				return nil, err
			}
			if startTip := w.CurrentSeq(); startTip > 0 {
				if err := meta.Set(ctx, []byte(live.CursorKey), metastore.EncodeVersionedUint64LE(1, uint64(startTip))); err != nil {
					_ = lease.Release(ctx)
					db.Close()
					return nil, err
				}
			}
		}

		cache := objcache.New(objcache.Config{MaxBytes: st.ObjectCacheBytes, Memory: p.memory})
		uploader, err := protocol.NewUploader(protocol.UploaderConfig{
			Blob:        stack.blob,
			ArchiveID:   stack.archiveID,
			GCDelay:     st.GC.Delay,
			OrphanAge:   st.GC.OrphanAge,
			Concurrency: st.S3.UploadConcurrency,
			Metrics:     p.protocol,
		})
		if err != nil {
			_ = lease.Release(ctx)
			db.Close()
			return nil, err
		}
		objects, err := protocol.NewReader(protocol.ReaderConfig{
			Rows:           protocol.DBRows{DB: db},
			Blob:           stack.blob,
			ArchiveID:      stack.archiveID,
			Cache:          cache,
			Metrics:        p.protocol,
			CatalogMetrics: p.catalog,
		})
		if err != nil {
			_ = lease.Release(ctx)
			db.Close()
			return nil, err
		}

		lctx, lcancel := context.WithCancelCause(ctx)
		onFailure := func(e error) { lcancel(e) }
		mm := maintainer.NewMetrics(p.reg)
		m, err := maintainer.Open(lctx, maintainer.Config{
			Session:         sess,
			Uploader:        uploader,
			Objects:         objects,
			Cache:           cache,
			ReadConcurrency: st.S3.ReadConcurrency,
			Logger:          stack.logger,
			Metrics:         mm,
			OnFailure:       onFailure,
		})
		if err != nil {
			lcancel(nil)
			_ = lease.Release(ctx)
			db.Close()
			return nil, err
		}
		resume, err := m.Rebuild(lctx, maintainer.RebuildConfig{BlockMaxAge: st.BlockMaxAge})
		if err != nil {
			_ = m.Close()
			lcancel(nil)
			_ = lease.Release(ctx)
			db.Close()
			return nil, err
		}

		stateStore := syncstate.New(meta)
		verifier, err := atmossync.NewVerifier(atmossync.VerifierOptions{
			Directory:  dir,
			StateStore: stateStore,
			SyncClient: gt.Some(atmossync.NewClient(atmossync.Options{Client: xc, Directory: gt.Some(dir)})),
		})
		if err != nil {
			_ = m.Close()
			lcancel(nil)
			_ = lease.Release(ctx)
			db.Close()
			return nil, err
		}

		lm := live.NewMetrics(p.reg)
		dropMetrics := ingest.NewDropMetrics(p.reg)
		rm := repair.NewMetrics(p.reg)
		rep, err := repair.New(repair.Config{
			Store:          meta,
			Stage:          repair.NewBlobStageStore(stack.blob, stagePrefix),
			SyncStateStore: stateStore,
			DropMetrics:    dropMetrics,
			Metrics:        rm,
			Logger:         stack.logger,
			FetchRepo:      makeBenchRepairFetcher(dir, xc),
		})
		if err != nil {
			_ = verifier.Close()
			_ = m.Close()
			lcancel(nil)
			_ = lease.Release(ctx)
			db.Close()
			return nil, err
		}
		if err := rep.Recover(lctx); err != nil {
			_ = verifier.Close()
			_ = m.Close()
			lcancel(nil)
			_ = lease.Release(ctx)
			db.Close()
			return nil, err
		}

		consumer, err := live.Open(live.Config{
			Store:               meta,
			SeqKey:              catalog.MainSeqKey,
			CursorKey:           live.CursorKey,
			RelayURL:            srv.URL,
			Logger:              stack.logger,
			Verifier:            verifier,
			SyncStateStore:      stateStore,
			Repair:              rep,
			Metrics:             lm,
			DropMetrics:         dropMetrics,
			WriterMetrics:       p.ingest,
			OnUpstreamEventTime: obs.noteUpstreamTime,
			Hot: &ingest.HotConfig{
				Session:           sess,
				Uploader:          uploader,
				Sink:              m,
				Resume:            resume,
				BatchMaxAge:       st.Hot.BatchMaxAge,
				BlockMaxAge:       st.BlockMaxAge,
				UploadConcurrency: st.S3.UploadConcurrency,
				InlineBytesPerSec: st.Hot.InlineBytesPerSec,
				BulkPendingBytes:  st.Hot.BulkPendingBytes,
				PendingBytes:      st.Hot.PendingBytes,
				MaxUnfoldedEvents: int64(st.Hot.MaxUnfoldedEvents),
				OnCommit:          func(uint64) { f.Doorbell() },
				OnFailure:         onFailure,
			},
			ReconnectBackoff: &streaming.BackoffPolicy{
				InitialDelay: gt.Some(10 * time.Millisecond),
				MaxDelay:     gt.Some(50 * time.Millisecond),
				Multiplier:   gt.Some(1.0),
				Jitter:       gt.Some(false),
			},
		})
		if err != nil {
			_ = verifier.Close()
			_ = m.Close()
			lcancel(nil)
			_ = lease.Release(ctx)
			db.Close()
			return nil, err
		}

		var lg sync.WaitGroup
		lg.Add(2)
		go func() {
			defer lg.Done()
			_ = consumer.Run(lctx)
		}()
		go func() {
			defer lg.Done()
			_ = rep.Run(lctx)
		}()

		stop := func() {
			lcancel(nil)
			lg.Wait()
			_ = consumer.Close()
			_ = m.Close()
			_ = verifier.Close()
			rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer rcancel()
			_ = lease.Release(rctx)
			db.Close()
		}
		return &crashLeader{
			rep:           rep,
			consumer:      consumer,
			mm:            mm,
			pod:           p,
			liveMetrics:   lm,
			repairMetrics: rm,
			stop:          stop,
		}, nil
	}

	// Start Leader Epoch 1.
	l1, err := startLeader(true)
	if err != nil {
		return nil, fmt.Errorf("epoch 1 start: %w", err)
	}
	rep1, cons1, pod1, lm1, rm1, stop1 := l1.rep, l1.consumer, l1.pod, l1.liveMetrics, l1.repairMetrics, l1.stop
	if err := waitLog(ctx, f); err != nil {
		stop1()
		return nil, err
	}

	// Start follower tail goroutine.
	var tailWG sync.WaitGroup
	tailWG.Add(1)
	go func() {
		defer tailWG.Done()
		cursor := uint64(1)
		for {
			l := f.Log()
			entries, notify, ok, atTip := l.ReadFrom(cursor, 4096)
			switch {
			case ok:
				now := time.Now()
				for _, e := range entries {
					ev := e.Event()
					obs.observeEvent(ev, now)
					cursor = ev.Seq + 1
				}
			case atTip:
				select {
				case <-followerCtx.Done():
					return
				case <-notify:
				}
			default:
				cursor = l.FloorSeq()
			}
		}
	}()

	// Baseline commits.
	if _, _, err := w.GenerateRecordOpForTest(ctx, 0, "create", "app.bsky.feed.post", "baseline-giant"); err != nil {
		stop1()
		return nil, err
	}
	for i := range liveAccounts {
		if _, _, err := w.GenerateRecordOpForTest(ctx, i+1, "create", "app.bsky.feed.post", fmt.Sprintf("baseline-live-%03d", i)); err != nil {
			stop1()
			return nil, err
		}
	}
	baseTip := w.CurrentSeq()
	if err := waitCondition(ctx, 30*time.Second, func() bool {
		return cons1.LastUpstreamSeq() >= baseTip && f.Log().TipSeq() >= uint64(1+liveAccounts)
	}); err != nil {
		stop1()
		return nil, err
	}

	// Steady unrelated live traffic across both leader epochs.
	trafficCtx, stopTraffic := context.WithCancel(ctx)
	var unrelatedSent atomic.Int64
	var trafficWG sync.WaitGroup
	trafficWG.Add(1)
	go func() {
		defer trafficWG.Done()
		interval := max(time.Duration(float64(time.Second)/liveRate), time.Millisecond)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var n int64
		for {
			select {
			case <-trafficCtx.Done():
				return
			case <-ticker.C:
				idx := int(n%int64(liveAccounts)) + 1
				acct := liveAccts[idx-1]
				rkey := fmt.Sprintf("live-%07d", n)
				n++
				obs.recordPublish(string(acct.DID), rkey, time.Now())
				if _, _, gerr := w.GenerateRecordOpForTest(trafficCtx, idx, "create", "app.bsky.feed.post", rkey); gerr != nil {
					return
				}
				unrelatedSent.Add(1)
			}
		}
	}()

	triggerAt := time.Now()
	obs.startResyncWindow(triggerAt)
	if _, err := w.GenerateSilentMutationThenCommitForTest(ctx, 0); err != nil {
		stopTraffic()
		trafficWG.Wait()
		stop1()
		return nil, err
	}

	// Wait until Epoch 1 has committed at least 5 repair chunks (~5,120 rows)
	// into real Postgres + S3 while still mid-resync, then send a pre-crash
	// post-divergence delete on giantDID into its durable inbox.
	if err := waitCondition(ctx, 2*time.Minute, func() bool {
		return counterValue(rm1.BulkChunks) >= 5
	}); err != nil {
		stopTraffic()
		trafficWG.Wait()
		stop1()
		return nil, fmt.Errorf("epoch 1 did not publish 5 chunks before crash: %w", err)
	}
	if _, _, err := w.GenerateRecordOpForTest(ctx, 0, "delete", "app.bsky.feed.post", "seed000010"); err != nil {
		stopTraffic()
		trafficWG.Wait()
		stop1()
		return nil, err
	}
	preCrashTip := w.CurrentSeq()
	_ = waitCondition(ctx, 10*time.Second, func() bool { return cons1.LastUpstreamSeq() >= preCrashTip })

	rowsAtCrash := int64(counterValue(rm1.BulkRowsAppended))
	chunks1 := counterValue(rm1.BulkChunks)
	live1 := counterValue(pod1.ingest.HotBatches.WithLabelValues("live", "inline")) +
		counterValue(pod1.ingest.HotBatches.WithLabelValues("live", "pointer"))
	bulk1 := counterValue(pod1.ingest.HotBatches.WithLabelValues("bulk", "inline")) +
		counterValue(pod1.ingest.HotBatches.WithLabelValues("bulk", "pointer"))
	reconn1 := counterValue(lm1.Reconnects)
	fmt.Printf("  [crash] terminating leader epoch 1 mid-resync at bulk_rows=%d/%d (chunks=%.0f)\n", rowsAtCrash, giantRecords, chunks1)
	stop1()
	_ = rep1

	// Start Leader Epoch 2 over the SAME real Postgres + S3!
	l2, err := startLeader(false)
	if err != nil {
		stopTraffic()
		trafficWG.Wait()
		return nil, fmt.Errorf("epoch 2 start: %w", err)
	}
	rep2, cons2, mm2, pod2, lm2, rm2, stop2 := l2.rep, l2.consumer, l2.mm, l2.pod, l2.liveMetrics, l2.repairMetrics, l2.stop
	defer stop2()

	resumedJobs := counterValue(rm2.JobsResumed)
	fmt.Printf("  [failover] leader epoch 2 recovered gate=%v jobs_resumed=%.0f\n", rep2.IsGated(giantAcct.DID), resumedJobs)

	// Emit post-restart create on giantDID while Epoch 2 finishes draining.
	if _, _, err := w.GenerateRecordOpForTest(ctx, 0, "create", "app.bsky.feed.post", "post-resync-create"); err != nil {
		stopTraffic()
		trafficWG.Wait()
		return nil, err
	}

	if err := waitCondition(ctx, 10*time.Minute, func() bool {
		return obs.giantResyncCount.Load() >= int64(giantRecords) && !rep2.IsGated(giantAcct.DID)
	}); err != nil {
		stopTraffic()
		trafficWG.Wait()
		return nil, fmt.Errorf("epoch 2 did not finish resync: %w", err)
	}
	resyncDoneAt := time.Now()
	obs.endResyncWindow(resyncDoneAt)

	stopTraffic()
	trafficWG.Wait()

	finalTip := w.CurrentSeq()
	if err := waitCondition(ctx, 2*time.Minute, func() bool {
		return !rep2.IsGated(giantAcct.DID) && cons2.LastUpstreamSeq() >= finalTip && f.Log().TipSeq() >= cons2.Writer().NextSeq()
	}); err != nil {
		return nil, fmt.Errorf("epoch 2 drain failed: %w", err)
	}
	if err := rep2.WaitIdle(ctx); err != nil {
		return nil, err
	}
	if err := waitMaintainer(ctx, mm2, pod2); err != nil {
		return nil, err
	}

	stop2()
	cancelFollower()
	followerWG.Wait()
	tailWG.Wait()

	res := &resyncTrialResult{
		mode:             "repair-crash-resume",
		trigger:          "chain_break+failover",
		giantRecords:     giantRecords,
		pgRTT:            pgRTT,
		liveRate:         liveRate,
		seedDur:          seedDur,
		totalResync:      resyncDoneAt.Sub(triggerAt),
		duringResyncLat:  obs.duringResyncLat.summary(),
		maxLiveGap:       obs.currentLiveGap(resyncDoneAt),
		maxUpstreamLag:   time.Duration(obs.maxUpstreamLagNs.Load()),
		unrelatedSent:    unrelatedSent.Load(),
		unrelatedVisible: obs.unrelatedVisible.Load(),
		relayDrops:       fan.TotalDrops(),
		reconnects:       reconn1 + counterValue(lm2.Reconnects),
		liveBatches: live1 +
			counterValue(pod2.ingest.HotBatches.WithLabelValues("live", "inline")) +
			counterValue(pod2.ingest.HotBatches.WithLabelValues("live", "pointer")),
		bulkBatches: bulk1 +
			counterValue(pod2.ingest.HotBatches.WithLabelValues("bulk", "inline")) +
			counterValue(pod2.ingest.HotBatches.WithLabelValues("bulk", "pointer")),
		repairChunks:    chunks1 + counterValue(rm2.BulkChunks),
		repairInboxRows: counterValue(rm2.InboxCaptured),
		resumedFromRow:  uint64(counterValue(rm1.BulkRowsAppended)),
	}
	if syncAt := obs.giantSyncAt.Load(); syncAt > 0 {
		res.triggerToSync = time.Unix(0, syncAt).Sub(triggerAt)
		if lastAt := obs.giantLastResync.Load(); lastAt > syncAt {
			res.bulkDrainDur = time.Unix(0, lastAt).Sub(time.Unix(0, syncAt))
			if res.bulkDrainDur > 0 {
				res.bulkRowsPerS = float64(obs.giantResyncCount.Load()) / res.bulkDrainDur.Seconds()
			}
		}
	}

	if err := verifyResyncArchive(ctx, stack, w, string(giantAcct.DID), res); err != nil {
		return nil, err
	}
	if resumedJobs == 0 || counterValue(rm2.BulkRowsAppended) >= float64(giantRecords) {
		res.sameDIDOrdered = false
		res.correctnessErr = fmt.Sprintf("epoch 2 did not resume mid-stream (jobs_resumed=%.0f epoch1_rows=%.0f epoch2_rows=%.0f)",
			resumedJobs, counterValue(rm1.BulkRowsAppended), counterValue(rm2.BulkRowsAppended))
	}
	return res, nil
}

func verifyResyncArchive(ctx context.Context, stack *resyncStack, w *world.World, giantDID string, res *resyncTrialResult) error {
	directDB, err := stack.openDirectPool(ctx)
	if err != nil {
		return fmt.Errorf("verify direct pool: %w", err)
	}
	defer directDB.Close()

	vpod := newPod()
	vf, err := follower.New(follower.Config{
		DB:              directDB,
		Blob:            stack.blob,
		ArchiveID:       stack.archiveID,
		Logger:          slog.New(slog.DiscardHandler),
		Metrics:         vpod.follower,
		CatalogMetrics:  vpod.catalog,
		ProtocolMetrics: vpod.protocol,
		IngestMetrics:   vpod.ingest,
		ReadConcurrency: 8,
	})
	if err != nil {
		return fmt.Errorf("verify follower: %w", err)
	}
	if err := vf.Refresh(ctx); err != nil {
		return fmt.Errorf("verify refresh: %w", err)
	}
	view := vf.Snapshot()

	var obsEvs []oracle.ObservedEvent
	var giantSyncSeq, giantLastResyncSeq uint64
	var giantDeleteSeq, giantCreateSeq uint64
	for ref := range view.RefsFrom(catalog.Main, 1) {
		evs, err := catalog.DecodeRef(ctx, vf, ref)
		if err != nil {
			return fmt.Errorf("verify decode ref: %w", err)
		}
		for _, ev := range evs {
			obsEvs = append(obsEvs, oracle.ObservedEvent{
				Seq:         ev.Seq,
				WitnessedAt: ev.WitnessedAt,
				Kind:        ev.Kind,
				DID:         ev.DID,
				Collection:  ev.Collection,
				Rkey:        ev.Rkey,
				Rev:         ev.Rev,
				Payload:     bytes.Clone(ev.Payload),
			})
			if ev.DID == giantDID {
				switch {
				case ev.Kind == segment.KindSync:
					res.giantSyncCount++
					if giantSyncSeq == 0 {
						giantSyncSeq = ev.Seq
					}
				case ev.Kind == segment.KindCreateResync:
					res.giantResyncCount++
					if ev.Seq > giantLastResyncSeq {
						giantLastResyncSeq = ev.Seq
					}
				case ev.Kind == segment.KindDelete && ev.Rkey == "seed000010":
					giantDeleteSeq = ev.Seq
				case ev.Kind == segment.KindCreate && ev.Rkey == "post-resync-create":
					giantCreateSeq = ev.Seq
				}
			}
		}
	}

	var interleaved int64
	for _, ev := range obsEvs {
		if ev.DID != giantDID && ev.Seq > giantSyncSeq && ev.Seq < giantLastResyncSeq {
			interleaved++
		}
	}
	res.unrelatedInterleaved = interleaved

	res.sameDIDOrdered = res.giantSyncCount == 1 &&
		giantLastResyncSeq > giantSyncSeq &&
		(giantDeleteSeq == 0 || giantDeleteSeq > giantLastResyncSeq) &&
		(giantCreateSeq == 0 || giantCreateSeq > giantLastResyncSeq)

	if err := oracle.CheckInvariants(obsEvs); err != nil {
		res.correctnessErr = fmt.Sprintf("invariants: %v", err)
	} else {
		res.invariantsOK = true
	}

	gotState, err := oracle.Reconstruct(oracle.EventsSortedBySeq(obsEvs))
	if err != nil {
		res.correctnessErr = fmt.Sprintf("reconstruct: %v", err)
		return nil
	}
	wantState, err := oracle.GroundTruthFromWorld(w)
	if err != nil {
		return fmt.Errorf("ground truth from world: %w", err)
	}
	if err := oracle.Compare(wantState, gotState); err != nil {
		res.correctnessErr = fmt.Sprintf("ground truth mismatch: %v", err)
	} else {
		res.groundTruthOK = true
	}
	if !res.sameDIDOrdered && res.correctnessErr == "" {
		res.correctnessErr = fmt.Sprintf("same-DID ordering violated (syncs=%d sync=%d lastResync=%d del=%d create=%d)",
			res.giantSyncCount, giantSyncSeq, giantLastResyncSeq, giantDeleteSeq, giantCreateSeq)
	}
	return nil
}

func makeBenchRepairFetcher(dir *identity.Directory, xc *xrpc.Client) repair.FetchRepoFunc {
	sc := atmossync.NewClient(atmossync.Options{Client: xc, Directory: gt.Some(dir)})
	return func(ctx context.Context, did atmos.DID) (*atmosrepo.Repo, *atmosrepo.Commit, error) {
		body, err := sc.GetRepoStream(ctx, did, "")
		if err != nil {
			return nil, nil, err
		}
		defer func() { _ = body.Close() }()
		rp, commit, err := atmosrepo.LoadFromCAR(bufio.NewReader(body))
		if err != nil {
			return nil, nil, err
		}
		if commit.DID != string(did) {
			return nil, nil, fmt.Errorf("repair: commit DID %q != %q", commit.DID, did)
		}
		return rp, commit, nil
	}
}

func waitCondition(ctx context.Context, timeout time.Duration, fn func() bool) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for !fn() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return nil
}

func printResyncTrial(w io.Writer, r *resyncTrialResult) {
	rows := [][2]string{
		{"mode", fmt.Sprintf("%s (trigger=%s, giant=%d, pg_rtt=%s)", r.mode, r.trigger, r.giantRecords, r.pgRTT)},
		{"baseline live e2e", r.baselineLat.String()},
		{"during-resync live e2e", r.duringResyncLat.String()},
		{"max live-tail stall gap", r.maxLiveGap.Round(time.Millisecond).String()},
		{"max upstream event lag", r.maxUpstreamLag.Round(time.Millisecond).String()},
		{"unrelated interleaved", fmt.Sprintf("%d (of %d visible / %d sent)", r.unrelatedInterleaved, r.unrelatedVisible, r.unrelatedSent)},
		{"resync timings", fmt.Sprintf("trigger->sync=%s bulk_drain=%s (%.0f rows/s) total=%s",
			r.triggerToSync.Round(time.Millisecond), r.bulkDrainDur.Round(time.Millisecond), r.bulkRowsPerS, r.totalResync.Round(time.Millisecond))},
		{"relay / hot writer", fmt.Sprintf("drops=%d reconnects=%.0f batches(live=%.0f bulk=%.0f) max_unfolded=%d",
			r.relayDrops, r.reconnects, r.liveBatches, r.bulkBatches, r.maxUnfolded)},
		{"heap / repair", fmt.Sprintf("peak_heap_delta=%s repair_chunks=%.0f inbox_rows=%.0f",
			mib(float64(r.peakHeapDelta)), r.repairChunks, r.repairInboxRows)},
		{"correctness", fmt.Sprintf("syncs=%d resync_rows=%d same_did_ordered=%v invariants=%v ground_truth=%v",
			r.giantSyncCount, r.giantResyncCount, r.sameDIDOrdered, r.invariantsOK, r.groundTruthOK)},
	}
	if r.resumedFromRow > 0 {
		rows = append(rows, [2]string{"failover resume", fmt.Sprintf("resumed_from_next_row=%d (KindSync count=%d)", r.resumedFromRow, r.giantSyncCount)})
	}
	if r.correctnessErr != "" {
		rows = append(rows, [2]string{"correctness error", r.correctnessErr})
	}
	_, _ = fmt.Fprintf(w, "\nresult (%s)\n", r.mode)
	printKV(w, rows)
}

func printResyncComparison(w io.Writer, legacy, fixed *resyncTrialResult) {
	_, _ = fmt.Fprintf(w, "A/B comparison (giant=%d records, pg_rtt=%s, live_rate=%.0f ev/s, trigger=%s)\n",
		legacy.giantRecords, legacy.pgRTT, legacy.liveRate, legacy.trigger)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "  metric\tlegacy (main)\trepair (PR #384)")
	_, _ = fmt.Fprintln(tw, "  ------\t-------------\t----------------")
	_, _ = fmt.Fprintf(tw, "  max live-tail stall gap\t%s\t%s\n",
		legacy.maxLiveGap.Round(time.Millisecond), fixed.maxLiveGap.Round(time.Millisecond))
	_, _ = fmt.Fprintf(tw, "  during-resync live p50\t%s\t%s\n",
		ms(legacy.duringResyncLat.p50), ms(fixed.duringResyncLat.p50))
	_, _ = fmt.Fprintf(tw, "  during-resync live p99\t%s\t%s\n",
		ms(legacy.duringResyncLat.p99), ms(fixed.duringResyncLat.p99))
	_, _ = fmt.Fprintf(tw, "  during-resync live max\t%s\t%s\n",
		ms(legacy.duringResyncLat.max), ms(fixed.duringResyncLat.max))
	_, _ = fmt.Fprintf(tw, "  max upstream event lag\t%s\t%s\n",
		legacy.maxUpstreamLag.Round(time.Millisecond), fixed.maxUpstreamLag.Round(time.Millisecond))
	_, _ = fmt.Fprintf(tw, "  unrelated interleaved\t%d\t%d\n",
		legacy.unrelatedInterleaved, fixed.unrelatedInterleaved)
	_, _ = fmt.Fprintf(tw, "  relay drops / reconnects\t%d / %.0f\t%d / %.0f\n",
		legacy.relayDrops, legacy.reconnects, fixed.relayDrops, fixed.reconnects)
	_, _ = fmt.Fprintf(tw, "  trigger -> KindSync\t%s\t%s\n",
		legacy.triggerToSync.Round(time.Millisecond), fixed.triggerToSync.Round(time.Millisecond))
	_, _ = fmt.Fprintf(tw, "  bulk drain duration\t%s (%.0f/s)\t%s (%.0f/s)\n",
		legacy.bulkDrainDur.Round(time.Millisecond), legacy.bulkRowsPerS,
		fixed.bulkDrainDur.Round(time.Millisecond), fixed.bulkRowsPerS)
	_, _ = fmt.Fprintf(tw, "  peak heap delta\t%s\t%s\n",
		mib(float64(legacy.peakHeapDelta)), mib(float64(fixed.peakHeapDelta)))
	_, _ = fmt.Fprintf(tw, "  ground-truth fold match\t%v\t%v\n",
		legacy.groundTruthOK, fixed.groundTruthOK)
	_ = tw.Flush()
}

// tcpLatencyProxy forwards TCP connections to target while injecting a
// byte-order-preserving one-way propagation delay of rtt/2 in each direction
// (total round-trip delay = rtt), mimicking a WAN link like pop1 -> RDS.
type tcpLatencyProxy struct {
	target string
	oneWay time.Duration
	ln     net.Listener
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func startTCPLatencyProxy(target string, rtt time.Duration) (*tcpLatencyProxy, error) {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &tcpLatencyProxy{
		target: target,
		oneWay: rtt / 2,
		ln:     ln,
		ctx:    ctx,
		cancel: cancel,
	}
	p.wg.Add(1)
	go p.acceptLoop()
	return p, nil
}

func (p *tcpLatencyProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *tcpLatencyProxy) Close() error {
	p.cancel()
	err := p.ln.Close()
	p.wg.Wait()
	return err
}

func (p *tcpLatencyProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.wg.Add(1)
		go p.handleConn(client)
	}
}

func (p *tcpLatencyProxy) handleConn(client net.Conn) {
	defer p.wg.Done()
	defer func() { _ = client.Close() }()

	dialer := net.Dialer{Timeout: 5 * time.Second}
	server, err := dialer.DialContext(p.ctx, "tcp", p.target)
	if err != nil {
		return
	}
	defer func() { _ = server.Close() }()

	// Close both sockets if the proxy itself shuts down so blocked reads exit.
	done := make(chan struct{})
	go func() {
		select {
		case <-p.ctx.Done():
			_ = client.Close()
			_ = server.Close()
		case <-done:
		}
	}()
	defer close(done)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		pipeDelayed(p.ctx, server, client, p.oneWay)
	}()
	go func() {
		defer wg.Done()
		pipeDelayed(p.ctx, client, server, p.oneWay)
	}()
	wg.Wait()
}

type delayedChunk struct {
	deliverAt time.Time
	data      []byte
}

// pipeDelayed copies src -> dst with a FIFO propagation delay, preserving exact
// TCP stream order without serializing pipelined writes on top of each other.
func pipeDelayed(ctx context.Context, dst, src net.Conn, delay time.Duration) {
	ch := make(chan delayedChunk, 256)
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		var timer *time.Timer
		defer func() {
			if timer != nil {
				timer.Stop()
			}
		}()
		for chunk := range ch {
			if wait := time.Until(chunk.deliverAt); wait > 0 {
				if timer == nil {
					timer = time.NewTimer(wait)
				} else {
					timer.Reset(wait)
				}
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
				}
			}
			if _, err := dst.Write(chunk.data); err != nil {
				return
			}
		}
		if tc, ok := dst.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
	}()

	buf := make([]byte, 32*1024)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			cp := make([]byte, n)
			copy(cp, buf[:n])
			select {
			case ch <- delayedChunk{deliverAt: time.Now().Add(delay), data: cp}:
			case <-ctx.Done():
				close(ch)
				writerWG.Wait()
				return
			}
		}
		if err != nil {
			close(ch)
			writerWG.Wait()
			return
		}
	}
}
