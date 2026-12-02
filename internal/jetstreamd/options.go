// Package jetstreamd builds and runs the jetstream service graph used by
// cmd/jetstream and integration tests.
package jetstreamd

import (
	"context"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/bluesky-social/jetstream/internal/crashpoint"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/backfill"
	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/streaming"
)

const (
	DefaultBackfillGlobalDownloads    = 256
	DefaultBackfillHostWorkers        = 32
	DefaultBackfillMaxActiveHosts     = 512
	DefaultBackfillMaxHosts           = 50_000
	DefaultBackfillBatchSize          = 5_000
	DefaultBackfillAsyncFlushWorkers  = 4
	DefaultLiveBatchSize              = live.DefaultBatchSize
	DefaultLiveBatchTimeout           = live.DefaultBatchTimeout
	DefaultFailedRepoRetryInterval    = backfill.DefaultFailedRepoRetryInterval
	DefaultFailedRepoRetryWorkers     = backfill.DefaultFailedRepoRetryWorkers
	DefaultPendingRepoPassWorkers     = backfill.DefaultPendingRepoPassWorkers
	DefaultFailedRepoRetryHostWorkers = backfill.DefaultFailedRepoRetryHostWorkers
	DefaultFailedRepoRetryMaxDelay    = backfill.DefaultFailedRepoRetryMaxDelay
	// DefaultResyncInterval is how often the verifier may full-repo resync
	// any one DID; see resyncBurst.
	DefaultResyncInterval = 10 * time.Minute
	// DefaultCompactionCacheGrace is a bounded freshness cushion for archive
	// responses already in a CDN while a scheduled rewrite pass runs.
	DefaultCompactionCacheGrace = 5 * time.Minute
)

// PhaseBarrier is a test hook that can pause execution after a major
// lifecycle phase before the daemon advances to the next phase.
type PhaseBarrier func(context.Context) error

type CompactionPassResult struct {
	Watermark uint64
	Err       error
}

// Options is the typed runtime configuration for one jetstream daemon
// instance, after CLI and environment inputs have been resolved.
type Options struct {
	PublicAddr string
	DebugAddr  string
	DataDir    string
	// Storage selects local or disaggregated storage. The zero value is
	// local mode.
	Storage StorageConfig
	// Migration configures the live migration from local to disaggregated
	// storage. The zero value disables the migrator.
	Migration MigrationConfig
	// StorageFS is the filesystem for Jetstream-owned durable storage under
	// DataDir (segments + Pebble). Nil uses the host OS filesystem.
	StorageFS          vfs.FS
	RelayURL           string
	PLCURL             string
	OTelServiceName    string
	LogLevel           string
	LogFormat          string
	LogOutput          io.Writer
	ShutdownTimeout    time.Duration
	ClientDrainTimeout time.Duration

	MaxBackfillRepos               int
	BackfillGlobalDownloads        int
	BackfillHostWorkers            int
	BackfillMaxActiveHosts         int
	BackfillMaxHosts               int
	BackfillBatchSize              int
	LiveBatchSize                  int
	LiveBatchTimeout               time.Duration
	BackfillWorkers                int // retired; non-zero is warned and ignored
	BackfillAsyncFlushWorkers      int
	BootstrapLiveMaxSegmentBytes   int64
	BootstrapLiveMaxEventsPerBlock int
	SteadyMaxEventsPerBlock        int   // test-only; zero is the ingest default
	SteadyMaxSegmentBytes          int64 // test-only; zero is the writer's or maintainer's default
	BackfillRepos                  []atmos.DID
	SkipMergeDiscovery             bool
	FailedRepoRetryInterval        time.Duration
	FailedRepoRetryWorkers         int
	PendingRepoPassWorkers         int
	FailedRepoRetryHostWorkers     int
	FailedRepoRetryMaxDelay        time.Duration
	// ResyncInterval is how often the verifier may full-repo resync any one
	// DID. Zero is DefaultResyncInterval.
	ResyncInterval time.Duration

	// GCDelayMargin is test-only: the clock-skew allowance JETSTREAM_GC_DELAY
	// must leave (xrpcapi.CheckGCDelay). Zero is the default. Only pods that
	// share one clock with the catalog, as in the oracle, may shrink it.
	GCDelayMargin time.Duration

	// DisableRepoActionRateLimits disables the per-source-IP limiter for
	// expensive operator-triggered repo actions on the status UI.
	DisableRepoActionRateLimits bool

	// BackfillRetryBaseDelay, when > 0, overrides the bootstrap backfill
	// engine's initial retry backoff (atmos default 1s). Used by the
	// oracle fault-injection harness to keep injected transient getRepo
	// faults fast; production leaves it 0.
	BackfillRetryBaseDelay time.Duration

	// LiveReconnectBackoff, when non-nil, overrides atmos's subscribeRepos
	// reconnect backoff for internal integration harnesses. Production
	// leaves it nil.
	LiveReconnectBackoff *streaming.BackoffPolicy

	// LiveDial, when non-nil, overrides atmos's websocket dial for the live
	// consumer. Production leaves it nil; deterministic harnesses feed the
	// firehose over an in-memory connection.
	LiveDial streaming.DialFunc

	// HTTPTransport, when non-nil, is the RoundTripper for every outbound
	// HTTP client (backfill getRepo/listRepos, identity/PLC resolution).
	// Production leaves it nil (real sockets); deterministic harnesses serve
	// the simulator in-process so no socket is involved.
	HTTPTransport http.RoundTripper

	// Headless, when true, skips the public/debug HTTP server (no TCP
	// listener). The ingestion path runs unchanged. Production leaves it
	// false; the synctest oracle tier uses it to run with no sockets.
	Headless bool

	// PublicListener and DebugListener, when non-nil, are served by the
	// public/debug HTTP servers instead of binding TCP. Production leaves
	// them nil; the in-process oracle harness passes pipe-backed listeners
	// so the full runtime (including its public surface) runs with no socket
	// inside a synctest bubble. Ignored when Headless is true.
	PublicListener net.Listener
	DebugListener  net.Listener

	CursorLookback                 time.Duration
	CompactionCacheGrace           time.Duration
	PlanMaxDIDs                    int
	PlanMaxCollections             int
	PlanMaxEntries                 int
	PlanWholeSegmentThreshold      float64
	SubscribeReadLogRetentionBytes int
	SubscribeBlockCacheBytes       int
	SubscribeReadBatch             int
	SubscribeSlowWindow            time.Duration
	SubscribeSlowMinRate           float64
	SubscribeColdEventsPerSec      float64
	CursorBlockIndexCacheSize      int
	CompactionInterval             time.Duration
	CompactionTombstoneCap         int
	CompactionRewriteWorkers       int

	BarrierBeforeCutover   PhaseBarrier
	BarrierAfterBootstrap  PhaseBarrier
	BarrierAfterMerge      PhaseBarrier
	OnCompactionPass       func(CompactionPassResult)
	OnBeforeCompactionPass func(targetWatermark uint64)
	AfterRepoComplete      func(context.Context, atmos.DID) error
	CrashInjector          crashpoint.Injector
	// StoreFaultInjector is a test-only deterministic metadata-store write
	// fault seam (metastore.FaultInjector). nil in production, where the
	// store is never wrapped, so the fault path is unreachable. Used by the
	// oracle store-fault tier to fail selected persistence ops by name and
	// ordinal and assert the system fails loud rather than swallowing the
	// error. Mirrors CrashInjector's nil-in-prod contract.
	StoreFaultInjector metastore.FaultInjector
	// StorageBackend, when non-nil, is the shared storage a disaggregated
	// pod runs on instead of the PostgreSQL and S3 that Storage names.
	// Tests pass storagefake and memblob; production leaves it nil.
	StorageBackend *StorageBackend
	// MemoryLimit, when > 0, stands in for GOMEMLIMIT in disaggregated
	// mode's budget check (design §17). Production leaves it 0.
	MemoryLimit int64
	// SegmentIOFaultInjector is a test-only deterministic segment-file I/O
	// fault seam (segment.IOFaultInjector), forwarded to the orchestrator so
	// every segment writer plus the compaction-rewrite path consults it
	// before each write/fsync/rename. nil in production. Used by the oracle
	// segment-fault tier to fail selected segment I/O ops by op kind and
	// ordinal and assert the system fails loud rather than swallowing the
	// error. Mirrors CrashInjector's nil-in-prod contract.
	SegmentIOFaultInjector segment.IOFaultInjector
	OnBootstrapLiveEvent   func(*segment.Event)
	OnSteadyStateEvent     func(*segment.Event)
	// SessionRestartDelay is how long the leader loop waits between writer
	// sessions. Zero is leader.DefaultAcquireInterval; tests shorten it.
	SessionRestartDelay time.Duration
	// OnSessionStart, if non-nil, is a test hook that fires as each writer
	// session starts, before its orchestrator runs.
	OnSessionStart func(epoch uint64)
	// UnlimitedResyncs lifts the verifier's per-DID resync budget
	// (ResyncInterval). Production leaves it false; oracle traffic resyncs
	// one DID many times within seconds and expects every resync to run.
	UnlimitedResyncs bool
}

func (o Options) effectiveResyncInterval() time.Duration {
	if o.ResyncInterval > 0 {
		return o.ResyncInterval
	}
	return DefaultResyncInterval
}

func (o Options) effectiveBackfillGlobalDownloads() int {
	if o.BackfillGlobalDownloads > 0 {
		return o.BackfillGlobalDownloads
	}
	return DefaultBackfillGlobalDownloads
}
func (o Options) effectiveBackfillHostWorkers() int {
	if o.BackfillHostWorkers > 0 {
		return o.BackfillHostWorkers
	}
	return DefaultBackfillHostWorkers
}
func (o Options) effectiveBackfillMaxActiveHosts() int {
	if o.BackfillMaxActiveHosts > 0 {
		return o.BackfillMaxActiveHosts
	}
	return DefaultBackfillMaxActiveHosts
}
func (o Options) effectiveBackfillMaxHosts() int {
	if o.BackfillMaxHosts > 0 {
		return o.BackfillMaxHosts
	}
	return DefaultBackfillMaxHosts
}

func (o Options) effectiveBackfillBatchSize() int {
	if o.BackfillBatchSize > 0 {
		return o.BackfillBatchSize
	}
	return DefaultBackfillBatchSize
}

func (o Options) effectiveLiveBatchSize() int {
	if o.LiveBatchSize > 0 {
		return o.LiveBatchSize
	}
	return DefaultLiveBatchSize
}

func (o Options) effectiveLiveBatchTimeout() time.Duration {
	if o.LiveBatchTimeout > 0 {
		return o.LiveBatchTimeout
	}
	return DefaultLiveBatchTimeout
}

func (o Options) effectiveSubscribeReadLogRetentionBytes() int {
	if o.SubscribeReadLogRetentionBytes > 0 {
		return o.SubscribeReadLogRetentionBytes
	}
	return int(ingest.DefaultReadLogRetentionBytes)
}
