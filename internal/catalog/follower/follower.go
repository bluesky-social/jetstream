package follower

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/lifecycle"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/objstore/objcache"
	"github.com/bluesky-social/jetstream/internal/objstore/protocol"
)

const (
	DefaultPollInterval    = 250 * time.Millisecond
	DefaultMaxViewAge      = 30 * time.Second
	DefaultReadConcurrency = 32

	listenBackoffMin    = 250 * time.Millisecond
	listenBackoffMax    = 5 * time.Second
	slowRefreshDuration = 5 * time.Second
)

// Config configures a Follower.
type Config struct {
	DB catalog.DB
	// Listener delivers NOTIFY revisions. Nil means the follower only polls.
	Listener catalog.Listener
	Blob     objstore.Blob
	// ServeBlob backs Objects, Fetch, and SealedMetadata, the reads made on
	// behalf of clients; refreshes use Blob. Nil means Blob.
	ServeBlob objstore.Blob
	// ArchiveID must match the catalog's archive row; a mismatch is fatal.
	ArchiveID [16]byte
	// Cache is the process's verified-object cache. May be nil.
	Cache *objcache.Cache
	// Manifest is a manifest.NewRemote manifest the follower feeds with
	// Main's sealed segments. May be nil in tests.
	Manifest *manifest.Manifest

	PollInterval time.Duration
	// MaxViewAge marks the pod not ready once its mirror is older, or once
	// its readable log has trailed the mirror for as long without progress.
	// It also bounds the view age GC allows for (xrpcapi.CheckGCDelay).
	MaxViewAge time.Duration
	// ReadConcurrency bounds concurrent footer fetches
	// (JETSTREAM_S3_READ_CONCURRENCY).
	ReadConcurrency int
	// ReadLogBytes is the readable log's retention budget.
	ReadLogBytes int64

	Logger          *slog.Logger
	Metrics         *Metrics
	CatalogMetrics  *catalog.Metrics
	ProtocolMetrics *protocol.Metrics
	IngestMetrics   *ingest.Metrics
	// Now defaults to time.Now.
	Now func() time.Time
}

// Follower keeps this pod's catalog mirror current (design §11.1) and feeds
// the pod's readable log from it. Readers take the current mirror with one
// atomic load; the follower's single tick loop is the only writer. The log
// is fed after each swap, by a separate feeder, so a tick's cost does not
// grow with the number of events a revision brings.
//
// It implements catalog.Catalog, catalog.Fetcher (through Fetcher),
// protocol.RowSource, and lifecycle.Readiness.
type Follower struct {
	cfg Config
	log *slog.Logger
	rd  *protocol.Reader

	cur  atomic.Pointer[mirror]
	flog atomic.Pointer[ingest.FollowerLog]
	// genBlocks caches sealed generations' block->object mappings and
	// ObjectRows on demand so cold startup does not transfer O(archive) rows.
	genBlocks *genBlockCache
	// footersLoaded is set once the manifest holds every sealed segment of
	// the first steady-state mirror.
	footersLoaded atomic.Bool

	// tickMu serializes ticks. It is a channel so Refresh can give up on
	// its context while waiting.
	tickMu   chan struct{}
	started  atomic.Uint64
	last     atomic.Pointer[tickResult]
	doorbell chan struct{}
	// tickStart is when the in-flight tick started (UnixNano), or 0.
	tickStart atomic.Int64

	// feedMu serializes feed passes, feedBell wakes the feeder, and fedAt
	// is when the log last caught up with the mirror or gained events
	// (UnixNano): Ready's measure of a stalled feed.
	feedMu   chan struct{}
	feedBell chan struct{}
	fedAt    atomic.Int64
	// feedFailing is whether the last feed pass failed; feedMu guards it.
	feedFailing bool

	failOnce sync.Once
	failed   chan struct{}
	failErr  error
}

type tickResult struct {
	n   uint64
	err error
}

// fatalError marks a tick failure the follower must not retry.
type fatalError struct{ err error }

func (e *fatalError) Error() string { return e.err.Error() }
func (e *fatalError) Unwrap() error { return e.err }

// IsFatal reports whether err is a non-retryable follower error (catalog
// corruption or a foreign archive_id). Transient database or object-store
// failures return false.
func IsFatal(err error) bool {
	var fe *fatalError
	if errors.As(err, &fe) {
		return true
	}
	_, corrupt := catalog.IsCorruption(err)
	return corrupt
}

func isFatal(err error) bool { return IsFatal(err) }

// New validates cfg and returns a Follower. Call Run to start it.
func New(cfg Config) (*Follower, error) {
	if cfg.DB == nil || cfg.Blob == nil {
		return nil, errors.New("follower: DB and Blob are required")
	}
	if cfg.ArchiveID == ([16]byte{}) {
		return nil, errors.New("follower: ArchiveID is required")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultPollInterval
	}
	if cfg.MaxViewAge <= 0 {
		cfg.MaxViewAge = DefaultMaxViewAge
	}
	if cfg.ReadConcurrency <= 0 {
		cfg.ReadConcurrency = DefaultReadConcurrency
	}
	if cfg.ReadLogBytes <= 0 {
		cfg.ReadLogBytes = ingest.DefaultReadLogRetentionBytes
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.ServeBlob == nil {
		cfg.ServeBlob = cfg.Blob
	}
	f := &Follower{
		cfg:       cfg,
		log:       cfg.Logger.With(slog.String("component", "catalog_follower")),
		genBlocks: newGenBlockCache(maxGenBlockCache),
		tickMu:    make(chan struct{}, 1),
		doorbell:  make(chan struct{}, 1),
		feedMu:    make(chan struct{}, 1),
		feedBell:  make(chan struct{}, 1),
		failed:    make(chan struct{}),
	}
	rd, err := f.reader(f, cfg.ServeBlob)
	if err != nil {
		return nil, err
	}
	f.rd = rd
	cfg.Metrics.setSources(func() float64 {
		m := f.cur.Load()
		if m == nil {
			return 0
		}
		return f.cfg.Now().Sub(m.refreshed).Seconds()
	}, func() float64 {
		start := f.tickStart.Load()
		if start == 0 {
			return 0
		}
		return f.cfg.Now().Sub(time.Unix(0, start)).Seconds()
	}, func() float64 {
		m, flog := f.cur.Load(), f.flog.Load()
		if m == nil || flog == nil {
			return 0
		}
		tip, logTip := m.view.TipSeq(catalog.Main), flog.Log().TipSeq()
		if tip <= logTip {
			return 0
		}
		return float64(tip - logTip)
	})
	return f, nil
}

func (f *Follower) reader(rows protocol.RowSource, blob objstore.Blob) (*protocol.Reader, error) {
	return protocol.NewReader(protocol.ReaderConfig{
		Rows:           rows,
		Blob:           blob,
		ArchiveID:      f.cfg.ArchiveID,
		Cache:          f.cfg.Cache,
		Metrics:        f.cfg.ProtocolMetrics,
		CatalogMetrics: f.cfg.CatalogMetrics,
	})
}

// Run ticks, and feeds the readable log after each tick, until ctx ends or
// either finds corruption or a foreign archive, which it returns. Transient
// failures keep the previous mirror, or the log's tip, and retry on the
// next wakeup; readiness reports one that stays stale.
func (f *Follower) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var feeder sync.WaitGroup
	feeder.Go(func() { f.runFeeder(ctx) })
	defer func() {
		cancel()
		feeder.Wait()
	}()

	poll := time.NewTicker(f.cfg.PollInterval)
	defer poll.Stop()

	var notify <-chan uint64
	var relisten <-chan time.Time
	backoff := listenBackoffMin
	listen := func() {
		if f.cfg.Listener == nil {
			return
		}
		ch, err := f.cfg.Listener.Listen(ctx)
		if err != nil {
			if ctx.Err() == nil {
				f.cfg.Metrics.listenFailed()
				f.log.Warn("catalog listen failed; polling until it reconnects", slog.Any("error", err), slog.Duration("retry_in", backoff))
			}
			relisten = time.After(backoff)
			backoff = min(2*backoff, listenBackoffMax)
			return
		}
		notify, backoff = ch, listenBackoffMin
	}
	listen()

	_ = f.tickLocked(ctx)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.failed:
			return f.failErr
		case rev, ok := <-notify:
			if !ok {
				notify = nil
				if ctx.Err() != nil {
					continue
				}
				f.cfg.Metrics.listenFailed()
				relisten = time.After(backoff)
				backoff = min(2*backoff, listenBackoffMax)
				continue
			}
			f.cfg.Metrics.notifyReceived()
			if m := f.cur.Load(); m != nil && rev <= m.rev {
				continue
			}
		case <-relisten:
			relisten = nil
			listen()
			// Anything committed while LISTEN was down was never notified.
		case <-poll.C:
		case <-f.doorbell:
		}
		_ = f.tickLocked(ctx)
	}
}

// Doorbell asks for a tick without waiting for it. The leader pod rings it
// after each commit so its own readers need not wait for NOTIFY.
func (f *Follower) Doorbell() {
	select {
	case f.doorbell <- struct{}{}:
	default:
	}
}

// Refresh runs, or waits for, a tick that started after the call, then
// feeds the readable log up to that tick's mirror, and returns the first
// error (design §11.6). It implements catalog.Catalog.
func (f *Follower) Refresh(ctx context.Context) error {
	if err := f.refreshMirror(ctx); err != nil {
		return err
	}
	return f.feedLocked(ctx)
}

// refreshMirror is Refresh without the feed, for a reader that needs only
// the mirror.
func (f *Follower) refreshMirror(ctx context.Context) error {
	want := f.started.Load() + 1
	select {
	case f.tickMu <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-f.failed:
		return f.failErr
	}
	defer func() { <-f.tickMu }()
	if r := f.last.Load(); r != nil && r.n >= want {
		return r.err
	}
	return f.tick(ctx)
}

func (f *Follower) tickLocked(ctx context.Context) error {
	select {
	case f.tickMu <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-f.tickMu }()
	return f.tick(ctx)
}

// tick runs one tick; the caller holds tickMu.
func (f *Follower) tick(ctx context.Context) error {
	n := f.started.Add(1)
	start := f.cfg.Now()
	f.tickStart.Store(start.UnixNano())
	defer f.tickStart.Store(0)
	old := f.cur.Load()
	err := f.runTick(ctx)
	f.last.Store(&tickResult{n: n, err: err})
	switch {
	case err == nil:
		// Every tick rings, not only one that changed the mirror, so a
		// failed feed pass is retried at the poll interval.
		f.ringFeeder()
	case ctx.Err() != nil:
	case isFatal(err):
		f.fail(err)
	default:
		f.cfg.Metrics.refreshFailed()
		f.log.Warn("catalog refresh failed; keeping the previous mirror", slog.Any("error", err))
	}
	if d := f.cfg.Now().Sub(start); d > slowRefreshDuration {
		var from, to uint64
		if old != nil {
			from = old.rev
		}
		if m := f.cur.Load(); m != nil {
			to = m.rev
		}
		f.log.Warn("slow catalog refresh", slog.Duration("duration", d),
			slog.Uint64("from_revision", from), slog.Uint64("to_revision", to), slog.Any("error", err))
	}
	return err
}

// fail stops the follower with err, which a tick or a feed pass found to be
// corruption or a foreign archive.
func (f *Follower) fail(err error) {
	f.cfg.CatalogMetrics.ObserveCorruption(err)
	f.log.Error("catalog follower stopping", slog.Any("error", err))
	f.failOnce.Do(func() {
		f.failErr = err
		close(f.failed)
	})
}

func (f *Follower) runTick(ctx context.Context) error {
	start := f.cfg.Now()
	old := f.cur.Load()
	c, err := f.read(ctx, old)
	f.cfg.Metrics.observeRefreshPhase("read", f.cfg.Now().Sub(start).Seconds())
	if err != nil {
		return err
	}
	if c == nil {
		cp := *old
		cp.refreshed = start
		f.cur.Store(&cp)
		return nil
	}

	var objects objIndex
	if old != nil {
		objects = old.objects
	}
	objects = objects.with(c.objects)
	rd, err := f.reader(tickRows{objects: objects, db: protocol.DBRows{DB: f.cfg.DB}}, f.cfg.Blob)
	if err != nil {
		return err
	}
	phase := f.cfg.Now()
	next, loaded, err := f.build(ctx, old, c, rd, objects)
	f.cfg.Metrics.observeRefreshPhase("build", f.cfg.Now().Sub(phase).Seconds())
	if err != nil {
		return err
	}
	next.refreshed = start

	steady := next.phase == lifecycle.PhaseSteadyState
	var initial []manifest.RemoteSegment
	if steady && !f.footersLoaded.Load() && f.cfg.Manifest != nil {
		phase = f.cfg.Now()
		if initial, err = f.remoteSegments(ctx, next, loaded, rd); err != nil {
			return err
		}
		f.cfg.Metrics.observeRefreshPhase("manifest_prepare", f.cfg.Now().Sub(phase).Seconds())
	}

	// The swap comes before the log gets this revision's events: the feeder
	// reads them out of a published mirror, so a reader that sees the log
	// evict a seq finds it in the mirror. Until the feeder catches up,
	// readers at the log's tip wait there, as they would for the next
	// commit.
	flog := f.flog.Load()
	caughtUp := flog != nil && old != nil && flog.Log().TipSeq() >= old.view.TipSeq(catalog.Main)
	f.cur.Store(next)
	f.cfg.Metrics.setRevision(next.rev)
	switch {
	case flog == nil && steady:
		// At pod start the log begins at the tip: older seqs are the cold
		// reader's. Seqs start at 1, so an empty archive's log starts there.
		f.flog.Store(ingest.NewFollowerLog(max(next.view.TipSeq(catalog.Main), 1), f.cfg.ReadLogBytes, f.cfg.IngestMetrics))
		f.fedAt.Store(f.cfg.Now().UnixNano())
	case caughtUp:
		// The log falls behind only now, so a stall counts from here.
		f.fedAt.Store(f.cfg.Now().UnixNano())
	}

	phase = f.cfg.Now()
	if err := f.publish(ctx, next, loaded, initial); err != nil {
		return err
	}
	f.cfg.Metrics.observeRefreshPhase("manifest_publish", f.cfg.Now().Sub(phase).Seconds())
	f.cfg.Metrics.observeRefresh(f.cfg.Now().Sub(start).Seconds())
	return nil
}

// publish feeds the manifest: the whole sealed Main archive on the first
// steady-state tick, then each Main generation this tick loaded. Footers
// were fetched before the swap, so only corruption can fail it.
func (f *Follower) publish(ctx context.Context, next *mirror, loaded []loadedGen, initial []manifest.RemoteSegment) error {
	if f.cfg.Manifest == nil || next.phase != lifecycle.PhaseSteadyState {
		return nil
	}
	if !f.footersLoaded.Load() {
		if err := f.cfg.Manifest.LoadRemote(ctx, initial, f.cfg.ReadConcurrency); err != nil {
			return catalog.Corruptf(catalog.SourceGeneration, "initial manifest load: %v", err)
		}
		f.footersLoaded.Store(true)
		return nil
	}
	slices.SortFunc(loaded, func(a, b loadedGen) int { return cmp.Compare(a.gen.idx, b.gen.idx) })
	for _, l := range loaded {
		g := l.gen
		if g.ns != catalog.Main {
			continue
		}
		if err := f.cfg.Manifest.ApplySegment(g.idx, g.header.Checksum, g.headerRaw, l.footer, g.createdAt, g.size); err != nil {
			return catalog.Corruptf(catalog.SourceGeneration, "%v", err)
		}
	}
	return nil
}
