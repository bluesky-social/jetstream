package jetstreamd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	mathrand "math/rand/v2"
	"runtime/debug"
	"strings"
	"time"

	"github.com/bluesky-social/gttp"
	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/catalog/follower"
	identcache "github.com/bluesky-social/jetstream/internal/identity"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/backfill"
	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/ingest/maintainer"
	"github.com/bluesky-social/jetstream/internal/ingest/orchestrator"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/leader"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/metastore"
	metapg "github.com/bluesky-social/jetstream/internal/metastore/pg"
	"github.com/bluesky-social/jetstream/internal/migrate"
	"github.com/bluesky-social/jetstream/internal/objstore"
	"github.com/bluesky-social/jetstream/internal/objstore/objcache"
	"github.com/bluesky-social/jetstream/internal/objstore/protocol"
	"github.com/bluesky-social/jetstream/internal/objstore/s3"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream/internal/pgstore"
	"github.com/bluesky-social/jetstream/internal/repoexport"
	"github.com/bluesky-social/jetstream/internal/server"
	"github.com/bluesky-social/jetstream/internal/status"
	"github.com/bluesky-social/jetstream/internal/subscribe"
	"github.com/bluesky-social/jetstream/internal/web"
	"github.com/bluesky-social/jetstream/internal/xrpcapi"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos/identity"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"golang.org/x/sync/errgroup"
)

// StorageBackend is the shared storage a disaggregated pod runs on: the
// catalog database, its NOTIFY channel, the object store, and the writer
// lease. Build opens PostgreSQL and S3 from Options.Storage when
// Options.StorageBackend is nil; tests pass storagefake and memblob.
type StorageBackend struct {
	DB catalog.DB
	// Listener delivers catalog NOTIFY revisions. Nil means followers only
	// poll.
	Listener catalog.Listener
	Blob     objstore.Blob
	// ServeBlob serves reads made on behalf of clients: cold replay,
	// archive downloads, and repo export. Its retry budget is shorter than
	// Blob's, so an outage fails those requests promptly. Nil means Blob.
	ServeBlob objstore.Blob
	// Archive checks the schema and format versions and returns the
	// archive row.
	Archive func(ctx context.Context) (catalog.ArchiveRow, error)
	// CreateArchive applies the schema to an empty database and inserts
	// the archive row with archiveID (design §15.1). It refuses a database
	// that already holds an archive with pgstore.ErrInitialized. Only Init
	// calls it; serve may leave it nil.
	CreateArchive func(ctx context.Context, archiveID [16]byte) error
	// NewLease returns this pod's writer lease over the archive row.
	NewLease func() leader.Locker
	// MetaStore returns the metadata store over DB. Writes go through
	// commit; a nil commit gives a read-only store.
	MetaStore func(commit func(ctx context.Context, ops []metastore.Op) error) metastore.Store
	// Now is the clock the follower ages its view by. Nil means time.Now.
	Now func() time.Time
	// Close releases the backend after the runtime stops. May be nil.
	Close func()
	// MigrationControl returns the migration's operator control channel,
	// creating its tables if needed. Only a local-mode process migrating
	// to this backend calls it; nil means the backend has none.
	MigrationControl func(ctx context.Context) (migrate.Control, error)
	// MigrationOperator is the operator's side of that channel.
	MigrationOperator func(ctx context.Context) (MigrationOperator, error)
}

// identityCacheEntries bounds the pod-local identity LRU. Disaggregated
// pods have no disk for local mode's persistent identity cache (plan
// finding 8), so a restarted pod re-resolves; the bound keeps the cache
// small beside the §17 budgets.
const identityCacheEntries = 100_000

// memoryHeadroom is the share of GOMEMLIMIT the budgets may claim (design
// §17). The rest covers everything unbudgeted: request buffers, decoded
// events in flight, and the Go runtime.
const memoryHeadroom = 0.75

// disaggregated is the per-process state only disaggregated mode has.
type disaggregated struct {
	backend   *StorageBackend
	follower  *follower.Follower
	archiveID [16]byte
	uploader  *protocol.Uploader
	// objects reads objects for the maintainer's seals straight from the
	// catalog, not through the follower's mirror, which may lag the
	// leader's own commits.
	objects        *protocol.Reader
	gc             *protocol.Collector
	cache          *objcache.Cache
	catalogMetrics *catalog.Metrics
	maintMetrics   *maintainer.Metrics
	// gcLastRun is when this process last started a GC run, or first
	// started a session. It outlives sessions so that a leader whose
	// sessions restart more often than the GC interval still collects.
	// Only runGC touches it, and sessions run one at a time.
	gcLastRun time.Time
}

type memoryBudget struct {
	name  string
	bytes int64
}

// memoryBudgets lists the configurable budgets design §17 sums at start.
func (o Options) memoryBudgets() []memoryBudget {
	blockCache := int64(o.SubscribeBlockCacheBytes)
	if blockCache <= 0 {
		blockCache = subscribe.DefaultBlockCacheBytes
	}
	return []memoryBudget{
		{"JETSTREAM_SUBSCRIBE_READ_LOG_RETENTION_BYTES", int64(o.effectiveSubscribeReadLogRetentionBytes())},
		{"JETSTREAM_SUBSCRIBE_BLOCK_CACHE_BYTES", blockCache},
		{"JETSTREAM_OBJECT_CACHE_BYTES", o.Storage.ObjectCacheBytes},
		{"JETSTREAM_HOT_PENDING_BYTES", o.Storage.Hot.PendingBytes},
		{"JETSTREAM_COMPACTION_MEMORY_BYTES", o.Storage.CompactionMemoryBytes},
	}
}

// memoryLimit is GOMEMLIMIT, or Options.MemoryLimit when a test sets it.
// math.MaxInt64 is the runtime's "no limit".
func (o Options) memoryLimit() int64 {
	if o.MemoryLimit > 0 {
		return o.MemoryLimit
	}
	return debug.SetMemoryLimit(-1)
}

// checkMemoryBudgets refuses a pod whose budgets exceed memoryHeadroom of
// the memory limit, listing each one so the operator sees what to shrink.
func checkMemoryBudgets(limit int64, budgets []memoryBudget) error {
	if limit <= 0 || limit == math.MaxInt64 {
		return errors.New("serve: GOMEMLIMIT must be set when JETSTREAM_STORAGE=disaggregated (design §17)")
	}
	var total int64
	parts := make([]string, 0, len(budgets))
	for _, b := range budgets {
		total += b.bytes
		parts = append(parts, fmt.Sprintf("%s=%d", b.name, b.bytes))
	}
	if allowed := int64(float64(limit) * memoryHeadroom); total > allowed {
		return fmt.Errorf("serve: memory budgets total %d bytes, over %.0f%% of GOMEMLIMIT (%d of %d bytes): %s",
			total, memoryHeadroom*100, allowed, limit, strings.Join(parts, " "))
	}
	return nil
}

// openBackend connects to the PostgreSQL and S3 that cfg names.
func openBackend(ctx context.Context, cfg StorageConfig, pgMetrics *pgstore.Metrics, s3Metrics *s3.Metrics) (*StorageBackend, error) {
	pg, err := pgstore.Open(ctx, pgstore.Config{
		URL:                  cfg.PG.URL,
		MaxConns:             int32(cfg.PG.MaxConns),
		ReadStatementTimeout: cfg.PG.ReadStatementTimeout,
		Metrics:              pgMetrics,
	})
	if err != nil {
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	blob, err := s3.New(ctx, s3.Config{
		Endpoint:          cfg.S3.Endpoint,
		Region:            cfg.S3.Region,
		Bucket:            cfg.S3.Bucket,
		Prefix:            cfg.S3.Prefix,
		PathStyle:         cfg.S3.PathStyle,
		UploadConcurrency: cfg.S3.UploadConcurrency,
		ReadConcurrency:   cfg.S3.ReadConcurrency,
		RetryTimeout:      cfg.S3.RetryTimeout,
		Metrics:           s3Metrics,
	})
	if err != nil {
		pg.Close()
		return nil, fmt.Errorf("open S3: %w", err)
	}
	return &StorageBackend{
		DB:            pg,
		Listener:      pg,
		Blob:          blob,
		ServeBlob:     blob.WithRetryTimeout(cfg.S3.ReadRetryTimeout),
		Archive:       pg.CheckVersions,
		CreateArchive: pg.Initialize,
		NewLease:      func() leader.Locker { return pg.NewLease() },
		MetaStore: func(commit func(context.Context, []metastore.Op) error) metastore.Store {
			return metapg.New(metapg.Config{DB: pg, Commit: commit})
		},
		Close: pg.Close,
		MigrationControl: func(ctx context.Context) (migrate.Control, error) {
			if err := pg.EnsureMigrationControl(ctx); err != nil {
				return nil, err
			}
			return pgMigrationControl{pg: pg}, nil
		},
		MigrationOperator: func(ctx context.Context) (MigrationOperator, error) {
			if err := pg.EnsureMigrationControl(ctx); err != nil {
				return nil, err
			}
			return pgMigrationOperator{pg: pg}, nil
		},
	}, nil
}

// buildDisaggregated is Build for JETSTREAM_STORAGE=disaggregated, in the
// design §15.2 start order: budgets, schema check, first catalog load and
// footers, budgets again with the manifest measured. HTTP and the election
// loop start in Run.
func buildDisaggregated(ctx context.Context, opts Options, processLogger, logger *slog.Logger) (*Runtime, error) {
	st := opts.Storage
	// Logged whole, redacted, so the operator sees what the pod will use
	// even when a check below refuses it.
	logger.Info("storage config", "storage", st)

	limit := opts.memoryLimit()
	budgets := opts.memoryBudgets()
	if err := checkMemoryBudgets(limit, budgets); err != nil {
		return nil, err
	}
	if err := xrpcapi.CheckGCDelay(st.GC.Delay, st.MaxViewAge, st.MaxArchiveResponseDuration, opts.GCDelayMargin); err != nil {
		return nil, fmt.Errorf("serve: JETSTREAM_GC_DELAY: %w", err)
	}

	rt := &Runtime{
		opts:          opts,
		processLogger: processLogger,
		logger:        logger,
		deadline:      &compactionDeadline{},
		disagg:        &disaggregated{},
	}
	cleanupTimeout := opts.ShutdownTimeout
	if cleanupTimeout <= 0 {
		cleanupTimeout = 30 * time.Second
	}
	fail := func(err error) (*Runtime, error) {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		rt.closeWithLogging(cleanupCtx)
		return nil, err
	}

	tracerShutdown, err := obs.SetupTracing(ctx, obs.TracingConfig{ServiceName: opts.OTelServiceName})
	if err != nil {
		return nil, fmt.Errorf("setup tracing: %w", err)
	}
	rt.tracerShutdown = tracerShutdown

	metrics := obs.NewMetrics()
	reg := metrics.Registry
	segmentMetrics := obs.NewSegmentMetrics(reg)
	verifierMetrics := obs.NewVerifierMetrics(reg)
	subscribeMetrics := subscribe.NewMetrics(reg)
	liveMetrics := live.NewMetrics(reg)
	ingestMetrics := ingest.NewMetrics(reg)
	memoryMetrics := obs.NewMemoryMetrics(reg)
	catalogMetrics := catalog.NewMetrics(reg)
	protocolMetrics := protocol.NewMetrics(reg)
	pgMetrics := pgstore.NewMetrics(reg)
	s3Metrics := s3.NewMetrics(reg)
	rt.disagg.catalogMetrics = catalogMetrics
	rt.disagg.maintMetrics = maintainer.NewMetrics(reg)
	for _, b := range budgets {
		limitGauge, _ := memoryMetrics.Gauges(b.name)
		limitGauge.Set(float64(b.bytes))
	}

	backend := opts.StorageBackend
	if backend == nil {
		if backend, err = openBackend(ctx, st, pgMetrics, s3Metrics); err != nil {
			return fail(fmt.Errorf("serve: %w", err))
		}
	}
	rt.disagg.backend = backend
	archive, err := backend.Archive(ctx)
	if err != nil {
		return fail(fmt.Errorf("serve: check catalog: %w", err))
	}
	logger.Info("catalog", "archive_id", objstore.FormatUUID(archive.ArchiveID), "schema_version", archive.SchemaVersion, "format_version", archive.FormatVersion)
	rt.disagg.archiveID = archive.ArchiveID
	// Every pod reads objects, and any pod may become leader and write
	// them, so each checks all three permissions before its first read can
	// mistake a denied GET for corruption.
	if err := objstore.Probe(ctx, backend.Blob, archive.ArchiveID); err != nil {
		return fail(fmt.Errorf("serve: object store canary: %w", err))
	}

	cache := objcache.New(objcache.Config{MaxBytes: st.ObjectCacheBytes, Memory: memoryMetrics})
	rt.disagg.cache = cache
	uploader, err := protocol.NewUploader(protocol.UploaderConfig{
		Blob:        backend.Blob,
		ArchiveID:   archive.ArchiveID,
		GCDelay:     st.GC.Delay,
		OrphanAge:   st.GC.OrphanAge,
		Concurrency: st.S3.UploadConcurrency,
		Metrics:     protocolMetrics,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build uploader: %w", err))
	}
	rt.disagg.uploader = uploader
	gc, err := protocol.NewCollector(protocol.GCConfig{
		Blob:        backend.Blob,
		ArchiveID:   archive.ArchiveID,
		Delay:       st.GC.Delay,
		OrphanAge:   st.GC.OrphanAge,
		Concurrency: st.S3.UploadConcurrency,
		Metrics:     protocol.NewGCMetrics(reg),
		Crash:       opts.CrashInjector,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build gc: %w", err))
	}
	rt.disagg.gc = gc
	metaKV := backend.MetaStore(nil)
	mft, err := manifest.NewRemote(manifest.Options{
		BlockIndexCacheSize: opts.CursorBlockIndexCacheSize,
		Logger:              processLogger,
		Metrics:             manifest.NewMetrics(reg),
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build manifest: %w", err))
	}
	rt.manifest = mft
	f, err := follower.New(follower.Config{
		DB:              backend.DB,
		Listener:        backend.Listener,
		Blob:            backend.Blob,
		ServeBlob:       backend.ServeBlob,
		ArchiveID:       archive.ArchiveID,
		Cache:           cache,
		Manifest:        mft,
		PollInterval:    st.CatalogPollInterval,
		MaxViewAge:      st.MaxViewAge,
		ReadConcurrency: st.S3.ReadConcurrency,
		ReadLogBytes:    int64(opts.effectiveSubscribeReadLogRetentionBytes()),
		Logger:          processLogger,
		Metrics:         follower.NewMetrics(reg),
		CatalogMetrics:  catalogMetrics,
		ProtocolMetrics: protocolMetrics,
		IngestMetrics:   ingestMetrics,
		Now:             backend.Now,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build catalog follower: %w", err))
	}
	rt.disagg.follower = f
	// The leader's reader looks rows up in the follower's mirror, which
	// falls back to the catalog on a miss or a refresh. A DBRows lookup is
	// three round trips (BEGIN, SELECT, ROLLBACK) on every read, cache hits
	// included, and merge and compaction read millions of blocks.
	objects, err := protocol.NewReader(protocol.ReaderConfig{
		Rows:           f,
		Blob:           backend.Blob,
		ArchiveID:      archive.ArchiveID,
		Cache:          cache,
		Metrics:        protocolMetrics,
		CatalogMetrics: catalogMetrics,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build object reader: %w", err))
	}
	rt.disagg.objects = objects

	// First full load (design §15.2 step 3). In steady state it loads every
	// footer into the manifest, so the budgets can be checked again with
	// the manifest's real size. Transient DB/object-store errors retry with
	// backoff instead of crashing the pod into CrashLoopBackOff; corruption
	// and archive-ID mismatches remain fatal.
	if err := firstCatalogLoad(ctx, f.Refresh, firstLoadRetryMin, firstLoadRetryMax, logger); err != nil {
		return fail(fmt.Errorf("serve: first catalog load: %w", err))
	}
	if err := f.Ready(ctx); err == nil {
		resident := mft.ResidentBytes()
		limitGauge, used := memoryMetrics.Gauges("manifest")
		limitGauge.Set(float64(resident))
		used.Set(float64(resident))
		if err := checkMemoryBudgets(limit, append(budgets, memoryBudget{"manifest and footers (measured)", resident})); err != nil {
			return fail(err)
		}
	} else {
		// Footers load on the first steady-state tick, which bootstrap and
		// merge must precede; until then there is nothing to measure.
		logger.Warn("catalog not ready after first load; manifest not measured", "err", err)
	}

	relayHTTPURL, err := live.DeriveRelayHTTPURL(opts.RelayURL)
	if err != nil {
		return fail(fmt.Errorf("serve: derive relay HTTP URL: %w", err))
	}
	var transportOpt []gttp.Option
	if opts.HTTPTransport != nil {
		transportOpt = []gttp.Option{gttp.WithTransport(opts.HTTPTransport)}
	}
	xrpcClient := &xrpc.Client{
		Host:       relayHTTPURL,
		HTTPClient: gt.Some(gttp.New(append(xrpc.BulkDownloadOpts(), transportOpt...)...)),
	}
	resolver := newIdentityResolver(opts)
	directory := &identity.Directory{
		Resolver:               resolver,
		Cache:                  identity.NewLRUCache(identityCacheEntries, identcache.DefaultTTL),
		SkipHandleVerification: true,
	}
	var backfillNewHostClient func(string) (*atmossync.Client, error)
	if opts.HTTPTransport != nil {
		backfillNewHostClient = func(hostname string) (*atmossync.Client, error) {
			xc := &xrpc.Client{Host: "http://" + hostname, HTTPClient: xrpcClient.HTTPClient, Retry: gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)})}
			return atmossync.NewClient(atmossync.Options{Client: xc}), nil
		}
	}

	// Readers serve the follower's mirror and readable log, never a
	// writer's: a leader pod's own subscribers see its commits after the
	// doorbell tick, like every other pod's.
	coldRd := subscribe.NewColdReader(subscribe.ColdReaderConfig{
		Catalog:         f,
		Fetcher:         f,
		Ready:           f.Loaded,
		Floor:           f.LogFloor,
		Gaps:            f.SeqGaps,
		Keyer:           f,
		BlockCacheBytes: opts.SubscribeBlockCacheBytes,
		Metrics:         subscribeMetrics,
	})
	tail, err := subscribe.New(subscribe.Config{
		Logger:      processLogger,
		Metrics:     subscribeMetrics,
		ReadBatch:   opts.SubscribeReadBatch,
		SlowWindow:  opts.SubscribeSlowWindow,
		SlowMinRate: opts.SubscribeSlowMinRate,

		ColdEventsPerSec: opts.SubscribeColdEventsPerSec,
	}, coldRd.Read, f.NextSeq)
	if err != nil {
		return fail(fmt.Errorf("serve: build subscribe tail: %w", err))
	}
	tail.SetReadLogSource(f.Log)
	rt.tail = tail

	onSteadyStateEvent := func(ev *segment.Event) {
		if opts.OnSteadyStateEvent != nil {
			opts.OnSteadyStateEvent(ev)
		}
	}
	onCompactionPass := func(result orchestrator.CompactionPassResult) {
		if opts.OnCompactionPass != nil {
			opts.OnCompactionPass(CompactionPassResult{Watermark: result.Watermark, Err: result.Err})
		}
	}
	rt.orchMetrics = orchestrator.NewMetrics(reg)
	rt.leaderMetrics = leader.NewMetrics(reg)
	rt.sessions = &sessionFactory{
		directory:        directory,
		syncClient:       atmossync.NewClient(atmossync.Options{Client: xrpcClient}),
		verifierMetrics:  verifierMetrics,
		logger:           processLogger,
		resyncInterval:   opts.effectiveResyncInterval(),
		unlimitedResyncs: opts.UnlimitedResyncs,
		orch: orchestrator.Config{
			RelayURL:                 opts.RelayURL,
			HTTPClient:               xrpcClient.HTTPClient.Val(),
			FailedRepoRetryScanStore: metaKV,
			Directory:                directory,
			Logger:                   processLogger,
			Metrics:                  rt.orchMetrics,
			IngestMetrics:            ingestMetrics,
			LiveMetrics:              liveMetrics,
			RepairMetrics:            repair.NewMetrics(reg),
			DropMetrics:              ingest.NewDropMetrics(reg),
			// Bootstrap and merge write in direct mode, which does its own
			// concurrent uploads, so BackfillAsyncFlushWorkers stays unset.
			BackfillMetrics:                backfill.NewMetrics(reg),
			BackfillNewHostClient:          backfillNewHostClient,
			BackfillGlobalDownloads:        opts.effectiveBackfillGlobalDownloads(),
			BackfillHostWorkers:            opts.effectiveBackfillHostWorkers(),
			BackfillMaxActiveHosts:         opts.effectiveBackfillMaxActiveHosts(),
			BackfillMaxHosts:               opts.effectiveBackfillMaxHosts(),
			BackfillWorkers:                opts.BackfillWorkers,
			BackfillBatchSize:              opts.effectiveBackfillBatchSize(),
			LiveBatchSize:                  opts.effectiveLiveBatchSize(),
			LiveBatchTimeout:               opts.effectiveLiveBatchTimeout(),
			BackfillRetryBaseDelay:         opts.BackfillRetryBaseDelay,
			BackfillRepos:                  opts.BackfillRepos,
			MaxBackfillRepos:               opts.MaxBackfillRepos,
			AfterRepoComplete:              opts.AfterRepoComplete,
			OnBootstrapLiveEvent:           opts.OnBootstrapLiveEvent,
			BootstrapLiveMaxSegmentBytes:   opts.BootstrapLiveMaxSegmentBytes,
			BootstrapLiveMaxEventsPerBlock: opts.BootstrapLiveMaxEventsPerBlock,
			SkipMergeDiscovery:             opts.SkipMergeDiscovery,
			BarrierBeforeCutover:           phaseBarrier(opts.BarrierBeforeCutover),
			BarrierAfterBootstrap:          phaseBarrier(opts.BarrierAfterBootstrap),
			BarrierAfterMerge:              phaseBarrier(opts.BarrierAfterMerge),
			SegmentMetrics:                 segmentMetrics,
			OnEvent:                        onSteadyStateEvent,
			// Subscribers read the follower's log. The writer's keeps only
			// events not yet committed, which PendingBytes bounds.
			ReadLogRetentionBytes:      0,
			SteadyMaxEventsPerBlock:    opts.SteadyMaxEventsPerBlock,
			FailedRepoRetryInterval:    opts.FailedRepoRetryInterval,
			FailedRepoRetryWorkers:     opts.FailedRepoRetryWorkers,
			PendingRepoPassWorkers:     opts.PendingRepoPassWorkers,
			FailedRepoRetryHostWorkers: opts.FailedRepoRetryHostWorkers,
			FailedRepoRetryMaxDelay:    opts.FailedRepoRetryMaxDelay,
			LiveReconnectBackoff:       opts.LiveReconnectBackoff,
			LiveDial:                   opts.LiveDial,
			CompactionInterval:         opts.CompactionInterval,
			CompactionTombstoneCap:     opts.CompactionTombstoneCap,
			CompactionRewriteWorkers:   opts.CompactionRewriteWorkers,
			OnCompactionPass:           onCompactionPass,
			OnBeforeCompactionPass:     opts.OnBeforeCompactionPass,
			CrashInjector:              opts.CrashInjector,
		},
	}

	statusCollector, err := status.New(status.Options{
		Store:                 metaKV,
		Archive:               f,
		ArchiveReady:          f.Ready,
		Manifest:              mft,
		CursorLookback:        opts.CursorLookback,
		IdentityResolver:      resolver,
		LastSeenUpstreamEvent: liveMetrics.LastSeenUpstreamEvent,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build status collector: %w", err))
	}
	repoArchive := repoexport.Archive{
		Catalog:  f,
		Fetcher:  f,
		Selector: repoexport.FooterSelector{Source: f, Primary: newManifestSelector(mft)},
		Ready:    f.Ready,
	}
	statusHandler, err := web.New(web.Options{
		Snapshotter:                statusCollector,
		RepoActions:                web.NewRepoActions(repoArchive, resolver, pendingEventsForDID(nil)),
		DisableRepoActionRateLimit: opts.DisableRepoActionRateLimits,
		Logger:                     processLogger,
	})
	if err != nil {
		return fail(fmt.Errorf("serve: build status handler: %w", err))
	}
	srv := server.New(server.Config{
		PublicAddr:      opts.PublicAddr,
		DebugAddr:       opts.DebugAddr,
		ShutdownTimeout: opts.ShutdownTimeout,
		StatusHandler:   statusHandler,
		PublicListener:  opts.PublicListener,
		DebugListener:   opts.DebugListener,
	}, processLogger, metrics)

	for _, route := range []struct {
		pattern string
		v2      bool
	}{
		{"GET /subscribe", false},
		{"GET /xrpc/network.bsky.jetstream.subscribeEvents", true},
	} {
		srv.RegisterPublicRoute(route.pattern, subscribe.NewHandler(subscribe.Subscription{
			Tail:     tail,
			Ready:    f,
			Manifest: mft,
			Catalog:  f,
			Fetcher:  f,
			Seqs:     f,
			Logger:   processLogger,
			Metrics:  subscribeMetrics,
			Lookback: opts.CursorLookback,
			V2:       route.v2,
		}))
	}
	xrpcSrv := xrpcapi.New(xrpcapi.Config{
		Src:                  mft,
		Opener:               xrpcapi.ObjectOpener{Gens: f, Objects: f.Objects()},
		Logger:               processLogger,
		Ready:                f,
		CompactionCacheGrace: opts.CompactionCacheGrace,
		CompactionDeadline:   f,
		Plan: xrpcapi.PlanConfig{
			MaxDIDs:               opts.PlanMaxDIDs,
			MaxCollections:        opts.PlanMaxCollections,
			MaxEntries:            opts.PlanMaxEntries,
			WholeSegmentThreshold: opts.PlanWholeSegmentThreshold,
		},
		Metrics:             xrpcapi.NewMetrics(reg),
		Tracer:              obs.Tracer("xrpcapi"),
		MaxResponseDuration: st.MaxArchiveResponseDuration,
		Sync:                f,
		Dictionary: xrpcapi.DictionaryConfig{
			ID:    subscribe.DictionaryV2ID,
			Bytes: subscribe.DictionaryV2(),
		},
	})
	srv.RegisterPublicRoute("HEAD /xrpc/network.bsky.jetstream.getSegment", xrpcSrv.HeadHandler("network.bsky.jetstream.getSegment"))
	srv.RegisterPublicRoute("HEAD /xrpc/network.bsky.jetstream.getBlock", xrpcSrv.HeadHandler("network.bsky.jetstream.getBlock"))
	srv.RegisterPublicRoute("/xrpc/", xrpcSrv.Handler())
	rt.server = srv
	return rt, nil
}

// runLeaderSession is the disaggregated leader.SessionFunc: a fenced
// metadata store and the orchestrator on the shared catalog (design
// §10.10). Bootstrap and merge write in direct mode; steady state opens the
// maintainer, rebuilds hot state (§10.9), and writes in hot mode.
func (r *Runtime) runLeaderSession(ctx context.Context, epoch uint64) error {
	d := r.disagg
	sess := catalog.NewSession(catalog.SessionConfig{
		DB:            d.backend.DB,
		Epoch:         epoch,
		Metrics:       d.catalogMetrics,
		LeaderMetrics: r.leaderMetrics,
	})
	// A catalog a migration is still building belongs to the migrator,
	// which may only be restarting. Nothing else in the session may run
	// first: without a phase, the orchestrator would start a bootstrap on
	// top of the import (migration plan §6.2).
	state, err := sess.ReadMigrationState(ctx)
	if err != nil {
		return sessionError(err, sess)
	}
	if state.BlocksLeader() {
		return fmt.Errorf("%w: migration/state is %q", leader.ErrStandby, state)
	}
	return sessionError(r.leaderSession(ctx, epoch, sess), sess)
}

// mayLead is the disaggregated leader loop's MayAcquire: a pod does not
// even try for the lease while its mirror says a migration owns the
// catalog, or before it has a mirror.
func (r *Runtime) mayLead(context.Context) bool {
	state, ok := r.disagg.follower.MigrationState()
	return ok && !state.BlocksLeader()
}

func (r *Runtime) leaderSession(ctx context.Context, epoch uint64, sess *catalog.Session) error {
	d := r.disagg
	st := r.opts.Storage
	var meta metastore.Store = &sessionStore{
		Store: d.backend.MetaStore(func(ctx context.Context, ops []metastore.Op) error {
			_, err := sess.CommitMeta(ctx, ops)
			return err
		}),
		sess: sess,
	}
	if r.opts.StoreFaultInjector != nil {
		meta = metastore.WithFaults(meta, r.opts.StoreFaultInjector)
	}

	// A failed writer or maintainer has already ended the session; the
	// cancel stops the rest of it, and sessionError reports why.
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	onFailure := func(error) { cancel() }

	direct := func(ctx context.Context, ns catalog.Namespace) (*ingest.DirectConfig, error) {
		seg := maintainer.SegmentConfig{
			Session:         sess,
			Namespace:       ns,
			Uploader:        d.uploader,
			Objects:         d.objects,
			Cache:           d.cache,
			MaxSegmentBytes: r.opts.BootstrapLiveMaxSegmentBytes,
			ReadConcurrency: st.S3.ReadConcurrency,
			Crash:           r.opts.CrashInjector,
		}
		if ns == catalog.Main {
			seg.MaxSegmentBytes = r.opts.SteadyMaxSegmentBytes
			seg.Metrics = d.maintMetrics
		}
		sealer, err := maintainer.OpenSegment(ctx, seg)
		if err != nil {
			return nil, err
		}
		return &ingest.DirectConfig{
			Session:          sess,
			Uploader:         d.uploader,
			Sealer:           sealer,
			MaxPendingBlocks: st.Direct.MaxPendingBlocks,
			Crash:            r.opts.CrashInjector,
			OnFailure:        onFailure,
		}, nil
	}

	// The maintainer opens only when steady state starts: a direct writer
	// owns main's active segment until then. The writer closes inside the
	// orchestrator's Run, before the maintainer, so an append blocked on
	// the unfolded cap is released first.
	var m *maintainer.Maintainer
	defer func() {
		if m == nil {
			return
		}
		if cerr := m.Close(); cerr != nil {
			r.logger.Warn("maintainer close", "epoch", epoch, "err", cerr)
		}
	}()
	hot := func(context.Context) (*ingest.HotConfig, error) {
		if m != nil {
			return nil, errors.New("serve: hot mode opened twice in one session")
		}
		var err error
		m, err = maintainer.Open(sctx, maintainer.Config{
			Session:           sess,
			Uploader:          d.uploader,
			Objects:           d.objects,
			Cache:             d.cache,
			MaxEventsPerBlock: r.opts.SteadyMaxEventsPerBlock,
			MaxSegmentBytes:   r.opts.SteadyMaxSegmentBytes,
			ReadConcurrency:   st.S3.ReadConcurrency,
			Logger:            r.processLogger,
			Metrics:           d.maintMetrics,
			Crash:             r.opts.CrashInjector,
			OnFailure:         onFailure,
		})
		if err != nil {
			return nil, fmt.Errorf("serve: open maintainer: %w", err)
		}
		resume, err := m.Rebuild(sctx, maintainer.RebuildConfig{BlockMaxAge: st.BlockMaxAge})
		if err != nil {
			return nil, fmt.Errorf("serve: rebuild hot state: %w", err)
		}
		return &ingest.HotConfig{
			Session:           sess,
			Uploader:          d.uploader,
			Sink:              m,
			Resume:            resume,
			BatchMaxAge:       st.Hot.BatchMaxAge,
			BlockMaxAge:       st.BlockMaxAge,
			UploadConcurrency: st.S3.UploadConcurrency,
			InlineBytesPerSec: st.Hot.InlineBytesPerSec,
			BulkPendingBytes:  st.Hot.BulkPendingBytes,
			PendingBytes:      st.Hot.PendingBytes,
			MaxUnfoldedEvents: int64(st.Hot.MaxUnfoldedEvents),
			// The doorbell makes this pod's own readers see a commit
			// without waiting for NOTIFY or the poll.
			OnCommit:  func(uint64) { d.follower.Doorbell() },
			Crash:     r.opts.CrashInjector,
			OnFailure: onFailure,
		}, nil
	}

	// GC's corruption can come from outside a catalog transaction, where
	// sess.Err does not see it, so it is reported here.
	gcDone := make(chan struct{})
	var gcErr error
	go func() {
		defer close(gcDone)
		gcErr = r.goroutineRoot("gc", func() error {
			return r.runGC(sctx, epoch, sess, onFailure)
		})()
	}()
	waitGC := func() error {
		cancel()
		<-gcDone
		return gcErr
	}
	defer func() { _ = waitGC() }()

	s, err := r.sessions.buildWith(meta, &orchestrator.Disaggregated{
		Session:               sess,
		Direct:                direct,
		Hot:                   hot,
		Objects:               d.objects,
		StageBlob:             d.backend.Blob,
		StagePrefix:           objstore.FormatUUID(d.archiveID) + "/repair/",
		Catalog:               d.follower,
		Uploader:              d.uploader,
		CompactionMemoryBytes: st.CompactionMemoryBytes,
	})
	if err != nil {
		return err
	}
	err = r.runWriterSession(sctx, epoch, s)
	if gerr := waitGC(); gerr != nil {
		if _, corrupt := catalog.IsCorruption(gerr); corrupt || err == nil {
			return gerr
		}
	}
	return err
}

// runGC runs design §13 GC every JETSTREAM_GC_INTERVAL until ctx ends. A
// failed catalog transaction has ended the session, and corruption must stop
// it, so either stops the rest of the session through onFailure and is
// returned. Any other failure, such as a delete the object store refused, is
// retried next interval.
func (r *Runtime) runGC(ctx context.Context, epoch uint64, sess *catalog.Session, onFailure func(error)) error {
	d := r.disagg
	interval := r.opts.Storage.GC.Interval
	if d.gcLastRun.IsZero() {
		d.gcLastRun = time.Now()
	}
	t := time.NewTimer(gcDelay(d.gcLastRun, time.Now(), interval))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		d.gcLastRun = time.Now()
		t.Reset(interval)
		res, err := d.gc.Run(ctx, sess, d.backend.DB)
		switch {
		case err == nil:
			if res.Claimed > 0 {
				r.logger.Debug("gc run", "epoch", epoch, "marked", res.Marked, "deleted", res.Deleted)
			}
			continue
		case ctx.Err() != nil:
			return nil
		}
		if _, corrupt := catalog.IsCorruption(err); corrupt || sess.Err() != nil {
			onFailure(err)
			return fmt.Errorf("serve: gc: %w", err)
		}
		r.logger.Warn("gc run failed; retrying next interval", "epoch", epoch, "err", err)
	}
}

// gcDelay is how long a new session waits for its first GC run: the rest of
// the interval since the last run, or no time at all once one is overdue.
func gcDelay(last, now time.Time, interval time.Duration) time.Duration {
	return max(last.Add(interval).Sub(now), 0)
}

// sessionError is what a leader session reports to the leader loop. When the
// catalog session ended first, its error is the cause and everything after
// it, often a cancellation, is fallout; corruption from elsewhere still
// wins so it stays fatal. An object store that stayed unreachable past its
// retry budget restarts the session (design §16): a new leader would hit
// the same outage, so exiting would only turn it into a crash loop.
func sessionError(err error, sess *catalog.Session) error {
	if err == nil {
		return nil
	}
	if _, ok := catalog.IsCorruption(err); ok {
		return err
	}
	if serr := sess.Err(); serr != nil {
		return serr
	}
	if errors.Is(err, objstore.ErrUnavailable) && !errors.Is(err, leader.ErrRestartSession) {
		return fmt.Errorf("%w: %w", leader.ErrRestartSession, err)
	}
	return err
}

// runDisaggregated starts disaggregated mode's goroutines: the catalog
// follower, and writer sessions under the PostgreSQL lease.
func (r *Runtime) runDisaggregated(gctx context.Context, g *errgroup.Group) {
	d := r.disagg
	g.Go(r.goroutineRoot("catalog_follower", func() error {
		if err := d.follower.Run(gctx); err != nil && !errors.Is(err, context.Canceled) {
			return fmt.Errorf("catalog follower: %w", err)
		}
		return nil
	}))

	st := r.opts.Storage
	g.Go(r.goroutineRoot("writer_sessions", func() error {
		return leader.Run(gctx, leader.Config{
			Locker:          d.backend.NewLease(),
			Lease:           st.Leader.Lease,
			RenewInterval:   st.Leader.RenewInterval,
			AcquireInterval: st.Leader.AcquireInterval,
			StandbyBackoff:  r.opts.Migration.StandbyBackoff,
			MayAcquire:      r.mayLead,
			Logger:          r.processLogger.With(slog.String("component", "leader")),
			Metrics:         r.leaderMetrics,
		}, r.runLeaderSession)
	}))
}

const (
	firstLoadRetryMin = 500 * time.Millisecond
	firstLoadRetryMax = 30 * time.Second
)

// firstCatalogLoad retries transient initial-load failures with bounded
// exponential backoff and equal jitter so a temporary DB timeout during a
// rollout does not put new pods into CrashLoopBackOff. Fatal follower errors
// (corruption, archive mismatch) and caller cancellation stop immediately.
func firstCatalogLoad(ctx context.Context, refresh func(context.Context) error, base, maxWait time.Duration, logger *slog.Logger) error {
	var attempt int
	for {
		err := refresh(ctx)
		if err == nil {
			return nil
		}
		if follower.IsFatal(err) || ctx.Err() != nil {
			return err
		}
		attempt++
		wait := firstLoadBackoff(base, maxWait, attempt)
		logger.Warn("first catalog load failed; retrying", "attempt", attempt, "retry_in", wait, "err", err)
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return fmt.Errorf("%w (last error: %w)", ctx.Err(), err)
		case <-t.C:
		}
	}
}

func firstLoadBackoff(base, ceiling time.Duration, attempt int) time.Duration {
	if base <= 0 {
		base = firstLoadRetryMin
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

// closeDisaggregated releases the backend once Run has drained, so no
// session or follower query is still using it.
func (r *Runtime) closeDisaggregated() {
	if r.disagg == nil || r.disagg.backend == nil {
		return
	}
	if r.disagg.backend.Close != nil {
		r.disagg.backend.Close()
	}
	r.disagg.backend = nil
}
