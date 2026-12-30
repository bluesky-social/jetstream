package orchestrator

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/bluesky-social/jetstream/internal/crashpoint"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/backfill"
	"github.com/bluesky-social/jetstream/internal/ingest/live"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/identity"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
)

// PhaseBarrier is a nil-able hook that can pause between orchestrator
// lifecycle phases.
type PhaseBarrier func(context.Context) error

type CompactionPassResult struct {
	Watermark uint64
	Err       error
}

// Config controls Orchestrator behavior. cmd/jetstream constructs
// exactly one of these per process and hands it to New.
//
// Per-subsystem metrics (ingest, live, backfill) are passed through
// because both the bootstrap and steady-state phases reuse the same
// prometheus registry. The orchestrator-level Metrics covers
// transitions and per-state durations.
type Config struct {
	// DataDir is the root data directory. The orchestrator writes to
	// <DataDir>/segments and <DataDir>/backfill/live_segments.
	DataDir string

	// FS is the filesystem used for Jetstream-owned durable storage under
	// DataDir. Nil uses the host OS filesystem.
	FS vfs.FS

	// Store is the shared metadata store. Required.
	Store metastore.Store
	// FailedRepoRetryScanStore is the read handle for the optional steady-state
	// failed-repo scan. Nil uses Store. Disaggregated mode provides a read-only
	// handle outside the leader session so a scan failure cannot stop ingest.
	FailedRepoRetryScanStore metastore.Store

	// RelayURL is the upstream relay base URL (https or wss).
	RelayURL string

	// HTTPClient is the bulk-download-tuned client used by the backfill
	// engine for getRepo and by xrpc for listRepos. Required.
	HTTPClient *http.Client

	// Directory is the shared identity directory for both backfill
	// (sync.Client) and the live consumer (verifier).
	Directory *identity.Directory

	// Verifier is the Sync 1.1 verifier used by both bootstrap-time
	// and steady-state live consumers.
	Verifier *atmossync.Verifier

	// SyncStateStore is the verifier state store when it supports staged
	// durability. It is forwarded to live consumers so verifier state commits
	// atomically with the relay cursor after block fsync.
	SyncStateStore *syncstate.StateStore

	// Tombstones is the steady-state live tombstone set. Bootstrap leaves
	// live.Config.Tombstones nil because live_segments are re-sequenced at
	// merge.
	Tombstones *tombstone.Set

	// Logger is required.
	Logger *slog.Logger

	// Metrics is the orchestrator-level metrics handle. Optional;
	// nil means no /metrics counters incrementing.
	Metrics *Metrics

	// IngestMetrics is the canonical durable-archive writer metric
	// handle. It is used by the bootstrap backfill writer, merge
	// destination writer, and steady-state live writer. Bootstrap's
	// temporary live_segments writer deliberately leaves it nil because
	// that tree has a throwaway seq space. Optional.
	IngestMetrics *ingest.Metrics

	// LiveMetrics is shared between the bootstrap-time and
	// steady-state live consumers. Optional.
	LiveMetrics *live.Metrics
	// RepairMetrics is the Prometheus metric family for the unified per-DID
	// repair pipeline (per-DID gate, durable inbox, off-hot-path ClassBulk
	// resyncs and retries). Optional.
	RepairMetrics *repair.Metrics

	// BackfillMetrics is consumed by the backfill engine in the
	// bootstrap phase only. Optional.
	BackfillMetrics *backfill.Metrics

	// DropMetrics is the shared ingest validation-drop counter family,
	// labeled by (source, reason). Flows to both live consumers and
	// every backfill SegmentHandler. Optional.
	DropMetrics *ingest.DropMetrics

	// SegmentMetrics is shared by every *ingest.Writer the orchestrator
	// constructs (the bootstrap-time backfill writer, the bootstrap-time
	// live consumer's internal writer, and the bootstrap-seal reopen).
	// Optional. The same instance flows through to live.Config and
	// ingest.Config so all segment.Writer instances under the
	// orchestrator share the seal_duration histogram series.
	SegmentMetrics segment.SealObserver

	// OnEvent, if non-nil, is forwarded to the steady-state live.Consumer
	// so live events can be fanned out to /subscribe websocket clients.
	// Bootstrap-time consumers do NOT receive this hook because their
	// events go to backfill/live_segments and are not user-visible.
	OnEvent func(*segment.Event)

	// OnBootstrapLiveEvent, if non-nil, is forwarded to the bootstrap-time
	// live.Consumer after durable append. This is a validation hook for
	// oracle/restart tests that need deterministic cutover acknowledgements;
	// production leaves it nil so bootstrap events are not user-visible.
	OnBootstrapLiveEvent func(*segment.Event)

	// MaxBackfillRepos, when > 0, limits bootstrap to this many selected
	// listRepos entries and then advances to the merge phase. Debug-only
	// knob for fast local-dev iteration against a relay with millions of
	// users; leave 0 in production.
	// See backfill.Config.MaxRepos for the precise semantics.
	MaxBackfillRepos int

	// BackfillWorkers controls concurrent repo downloads during normal
	// whole-network bootstrap backfill. Zero leaves the backfill package on
	// its default; cmd/jetstream normally resolves zero to its production
	// default before constructing the orchestrator.
	BackfillGlobalDownloads int
	BackfillHostWorkers     int
	BackfillMaxActiveHosts  int
	BackfillMaxHosts        int
	BackfillWorkers         int // retired compatibility input
	BackfillNewHostClient   func(string) (*atmossync.Client, error)

	// BackfillBatchSize controls how many listRepos entries are accumulated
	// before atmos shuffles and dispatches a bootstrap backfill batch. Zero
	// leaves the backfill package on its default.
	BackfillBatchSize int

	// LiveBatchSize and LiveBatchTimeout control how many upstream firehose
	// events atmos collects into one live consumer delivery and how long a
	// partial batch waits before flushing. Zero leaves the live package on its
	// defaults.
	LiveBatchSize    int
	LiveBatchTimeout time.Duration

	// BackfillAsyncFlushWorkers enables async segment flush compression for
	// the bootstrap backfill writer only. Zero keeps synchronous flushing.
	BackfillAsyncFlushWorkers int

	// ReadLogRetentionBytes bounds the steady-state writer readable log's
	// durable retention window. Bootstrap writers leave this zero so they retain
	// only not-yet-durable pinned entries while no subscribers are admitted.
	ReadLogRetentionBytes int64

	// BootstrapLiveMaxSegmentBytes and BootstrapLiveMaxEventsPerBlock forward
	// to the bootstrap-time live_segments writer. Zero leaves ingest defaults.
	// Production leaves these unset; restart oracle tests use tiny limits to
	// force multiple merge source segments without large payloads.
	BootstrapLiveMaxSegmentBytes   int64
	BootstrapLiveMaxEventsPerBlock int

	// SteadyMaxEventsPerBlock forwards to the steady-state writer. Zero
	// leaves the ingest default. Production leaves it unset; oracle tests
	// use a tiny limit to make the steady writer fsync without thousands of
	// events.
	SteadyMaxEventsPerBlock int
	// SteadyMaxSegmentBytes forwards to the local steady-state writer's
	// rotation threshold. Zero is the ingest default. Test-only.
	SteadyMaxSegmentBytes int64

	// BackfillRepos, when non-empty, replaces bootstrap listRepos
	// discovery with this explicit DID list. Debug-only knob for
	// targeted production smoke tests; leave empty in production.
	BackfillRepos []atmos.DID

	// SkipMergeDiscovery, a debug-only flag that skips the discovery
	// portion of the merge phase for fast feedback loops in local
	// development while running against production.
	SkipMergeDiscovery bool

	// BackfillRetryBaseDelay, when > 0, overrides the bootstrap backfill
	// engine's initial retry backoff (atmos default 1s). The oracle
	// fault-injection harness sets this to a sub-millisecond value so
	// injected transient getRepo 503s recover without paying the
	// production backoff per fault. Production leaves it 0.
	BackfillRetryBaseDelay time.Duration

	// MergeDiscoveryRetryBaseDelay, when > 0, overrides the merge discovery
	// host-retry backoff base. Production leaves this zero for the 2s base;
	// integration tests set it small while retaining all three attempts.
	MergeDiscoveryRetryBaseDelay time.Duration

	// FailedRepoRetryInterval controls steady-state retry scans for repos that
	// exhausted bootstrap retry and remain StatusFailed. Zero disables the
	// background retry loop; merge still runs its one-shot pending pass for
	// bootstrap crash recovery.
	FailedRepoRetryInterval    time.Duration
	FailedRepoRetryWorkers     int
	FailedRepoRetryHostWorkers int
	FailedRepoRetryMaxDelay    time.Duration
	// PendingRepoPassWorkers is merge's pending pass's worker count; zero
	// is backfill.DefaultPendingRepoPassWorkers. FailedRepoRetryHostWorkers
	// bounds each host.
	PendingRepoPassWorkers int

	// LiveReconnectBackoff, when non-nil, overrides atmos's subscribeRepos
	// reconnect backoff for both bootstrap-time and steady-state live
	// consumers. Production leaves it nil.
	LiveReconnectBackoff *streaming.BackoffPolicy

	// LiveDial, when non-nil, overrides atmos's websocket dial for both
	// bootstrap-time and steady-state live consumers. Production leaves it
	// nil; deterministic harnesses feed the firehose in-memory.
	LiveDial streaming.DialFunc

	// Catalog holds the archive: every ingest writer publishes to it, each
	// with its namespace (catalog.Main for <DataDir>/segments and
	// catalog.BootstrapLive for <DataDir>/backfill/live_segments), and merge
	// and compaction read and rewrite segments through it. It must describe
	// DataDir. cmd/jetstream wires the local catalog, which feeds the
	// manifest. Nil uses a private local catalog over DataDir.
	Catalog SegmentCatalog

	// Disaggregated, when set, runs the lifecycle on the shared catalog
	// (design §10.10), and DataDir, FS, and Catalog are unused. Store must
	// be the leader session's fenced metadata store.
	Disaggregated *Disaggregated

	// OnSegmentCompacted refreshes serving metadata after a sealed segment is
	// rewritten by compaction. cmd/jetstream wires this to the manifest refresh
	// path (which verifies the rewritten file's checksum as an integrity gate).
	// Optional before steady state; required for live serving freshness.
	OnSegmentCompacted func(idx uint64, path string) error

	// SegmentManifestChecksums returns the manifest's resident header
	// checksums keyed by segment index, as one snapshot. The compactor's
	// reconcile step compares these against on-disk headers and re-fires
	// OnSegmentCompacted only on mismatch, keeping no-op passes cheap.
	// Optional; nil makes reconcile refresh every sealed segment.
	SegmentManifestChecksums func() map[uint64]uint64

	// CompactionBloomNarrowMaxDIDs bounds the candidate-DID set handed to the
	// segment-level bloom prefilter; larger tombstone sets skip narrowing
	// (probing would cost more than it saves — spec §5). Zero selects the
	// default of 100k.
	CompactionBloomNarrowMaxDIDs int

	// CompactionInterval controls steady-state periodic delete/update
	// compaction. Zero disables compaction scheduling and the merge-tail pass.
	CompactionInterval time.Duration

	// CompactionSchedule publishes the next steady-state compaction timestamp
	// to the archive serving layer. It is optional for callers that do not
	// expose archive downloads.
	CompactionSchedule *CompactionScheduleState

	// CompactionGate, when non-nil, can pause steady-state compaction
	// passes. It outlives sessions; nil never pauses.
	CompactionGate *CompactionGate

	// CompactionTombstoneCap is the operator cap for tombstone entries. The
	// first implementation exposes the knob and uses it for trigger accounting;
	// chunking lands with the live tombstone set integration.
	CompactionTombstoneCap int

	// CompactionRewriteWorkers bounds per-segment rewrite parallelism during a
	// compaction chunk. Zero selects the default min(runtime.NumCPU(), 8).
	CompactionRewriteWorkers int

	// OnCompactionPass, if non-nil, fires after each enabled compaction pass
	// attempt, including no-op and failed passes. Test/oracle hook only;
	// production leaves it nil.
	OnCompactionPass func(CompactionPassResult)

	// OnBeforeCompactionPass, if non-nil, fires once per pass that will advance
	// the committed watermark (target watermark strictly above the committed
	// one — note a watermark-advancing pass over a tombstone-free window does no
	// physical rewrite, and the hook still fires, which is what the over-drop
	// oracle wants: it proves a zero-drop pass dropped nothing), after the
	// active segment is force-rotated and sealed but before any rewrite, with
	// the target watermark the pass will compact up to. The
	// oracle uses it to snapshot the pre-compaction on-disk stream so it can
	// metamorphically prove the pass did not over-drop a surviving row.
	// Fires synchronously on the compactor goroutine, so the callback must
	// not block long. Test/oracle hook only; production leaves it nil.
	OnBeforeCompactionPass func(targetWatermark uint64)

	// OnSteadyStateWriter, if non-nil, fires once the steady-state
	// live consumer's ingest.Writer is constructed and registered.
	// Used by cmd/jetstream to publish the writer pointer for the
	// cursor-replay handler. Called exactly once per orchestrator
	// run; nil-safe.
	OnSteadyStateWriter func(*ingest.Writer)

	// BarrierBeforeCutover, if non-nil, runs inside runBootstrap after the
	// backfill engine drains but BEFORE the bootstrap-live consumer's context is
	// cancelled — i.e. while the bootstrap-live consumer is still delivering.
	// Intended for deterministic validation harnesses that inject live traffic
	// during bootstrap and need it fully archived before the cutover tears the
	// consumer down (production re-fetches any in-flight live events from the
	// persisted cursor in steady-state, so production leaves this nil and the
	// cutover proceeds immediately).
	BarrierBeforeCutover PhaseBarrier

	// BarrierAfterBootstrap, if non-nil, runs after bootstrap has durably
	// written PhaseMerging and before merge begins. Intended for deterministic
	// validation harnesses; production leaves it nil.
	BarrierAfterBootstrap PhaseBarrier

	// BarrierAfterMerge, if non-nil, runs after merge has durably written
	// PhaseSteadyState and before the steady-state live consumer starts.
	// Intended for deterministic validation harnesses; production leaves it nil.
	BarrierAfterMerge PhaseBarrier

	// AfterRepoComplete is forwarded to the backfill store after a repo
	// completion row is durable; test-only restart hook; production leaves nil.
	AfterRepoComplete func(context.Context, atmos.DID) error

	// CrashInjector is a test-only deterministic crash simulator. Production
	// leaves it nil, making every simulateCrash checkpoint a no-op.
	CrashInjector crashpoint.Injector

	// SegmentIOFaultInjector is a test-only deterministic segment-file I/O
	// fault seam, forwarded to every segment writer the orchestrator opens
	// (backfill, bootstrap-live, merge, steady-state) and to the
	// compaction-rewrite call sites. Production leaves it nil, mirroring
	// CrashInjector.
	SegmentIOFaultInjector segment.IOFaultInjector
}

func (c *Config) validate() error {
	if d := c.Disaggregated; d != nil {
		switch {
		case d.Session == nil || d.Direct == nil || d.Hot == nil || d.Objects == nil:
			return fmt.Errorf("%w: Disaggregated needs Session, Direct, Hot, and Objects", ErrInvalidConfig)
		case c.CompactionInterval != 0 && (d.Catalog == nil || d.Uploader == nil):
			return fmt.Errorf("%w: Disaggregated compaction needs Catalog and Uploader", ErrInvalidConfig)
		case d.CompactionMemoryBytes < 0:
			return fmt.Errorf("%w: Disaggregated CompactionMemoryBytes must not be negative", ErrInvalidConfig)
		case c.Catalog != nil || c.BackfillAsyncFlushWorkers != 0:
			return fmt.Errorf("%w: Disaggregated takes neither Catalog nor BackfillAsyncFlushWorkers", ErrInvalidConfig)
		}
	} else if c.DataDir == "" {
		return fmt.Errorf("%w: DataDir is required", ErrInvalidConfig)
	}
	if c.Store == nil {
		return fmt.Errorf("%w: Store is required", ErrInvalidConfig)
	}
	if c.RelayURL == "" {
		return fmt.Errorf("%w: RelayURL is required", ErrInvalidConfig)
	}
	for name, value := range map[string]int{"BackfillGlobalDownloads": c.BackfillGlobalDownloads, "BackfillHostWorkers": c.BackfillHostWorkers, "BackfillMaxActiveHosts": c.BackfillMaxActiveHosts, "BackfillMaxHosts": c.BackfillMaxHosts} {
		if value < 0 {
			return fmt.Errorf("%w: %s must be >= 0", ErrInvalidConfig, name)
		}
	}
	if c.BackfillBatchSize < 0 {
		return fmt.Errorf("%w: BackfillBatchSize must be >= 0", ErrInvalidConfig)
	}
	if c.LiveBatchSize < 0 {
		return fmt.Errorf("%w: LiveBatchSize must be >= 0", ErrInvalidConfig)
	}
	if c.LiveBatchTimeout < 0 {
		return fmt.Errorf("%w: LiveBatchTimeout must be >= 0", ErrInvalidConfig)
	}
	if c.BackfillAsyncFlushWorkers < 0 {
		return fmt.Errorf("%w: BackfillAsyncFlushWorkers must be >= 0", ErrInvalidConfig)
	}
	if c.BootstrapLiveMaxSegmentBytes < 0 {
		return fmt.Errorf("%w: BootstrapLiveMaxSegmentBytes must be >= 0", ErrInvalidConfig)
	}
	if c.BootstrapLiveMaxEventsPerBlock < 0 {
		return fmt.Errorf("%w: BootstrapLiveMaxEventsPerBlock must be >= 0", ErrInvalidConfig)
	}
	if c.SteadyMaxEventsPerBlock < 0 {
		return fmt.Errorf("%w: SteadyMaxEventsPerBlock must be >= 0", ErrInvalidConfig)
	}
	if c.FailedRepoRetryInterval < 0 {
		return fmt.Errorf("%w: FailedRepoRetryInterval must be >= 0", ErrInvalidConfig)
	}
	if c.FailedRepoRetryWorkers < 0 {
		return fmt.Errorf("%w: FailedRepoRetryWorkers must be >= 0", ErrInvalidConfig)
	}
	if c.PendingRepoPassWorkers < 0 {
		return fmt.Errorf("%w: PendingRepoPassWorkers must be >= 0", ErrInvalidConfig)
	}
	if c.FailedRepoRetryHostWorkers < 0 {
		return fmt.Errorf("%w: FailedRepoRetryHostWorkers must be >= 0", ErrInvalidConfig)
	}
	if c.FailedRepoRetryMaxDelay < 0 {
		return fmt.Errorf("%w: FailedRepoRetryMaxDelay must be >= 0", ErrInvalidConfig)
	}
	if c.MergeDiscoveryRetryBaseDelay < 0 {
		return fmt.Errorf("%w: MergeDiscoveryRetryBaseDelay must be >= 0", ErrInvalidConfig)
	}
	if c.HTTPClient == nil {
		return fmt.Errorf("%w: HTTPClient is required", ErrInvalidConfig)
	}
	if c.Directory == nil {
		return fmt.Errorf("%w: Directory is required", ErrInvalidConfig)
	}
	if c.Verifier == nil {
		return fmt.Errorf("%w: Verifier is required", ErrInvalidConfig)
	}
	if c.Logger == nil {
		return fmt.Errorf("%w: Logger is required", ErrInvalidConfig)
	}
	return nil
}
