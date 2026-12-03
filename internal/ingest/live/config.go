package live

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/tombstone"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/jcalabro/atmos/streaming"
	atmossync "github.com/jcalabro/atmos/sync"
)

// Pebble keys used by the live consumer. Exported so the orchestrator
// can wire bootstrap-time and steady-state consumers to the right
// counters without duplicating the literals.
const (
	// BootstrapSeqKey holds the throwaway seq counter for the
	// live_segments/ tree written during bootstrap. Disjoint from
	// SteadySeqKey so the bootstrap-time consumer cannot collide
	// with the backfill writer's seq allocator on the segments/ tree.
	BootstrapSeqKey = "live_segments/seq/next"

	// SteadySeqKey is the seq counter for segments/. Shared with the
	// backfill writer; the steady-state consumer resumes from where
	// backfill left off.
	SteadySeqKey = "seq/next"

	// CursorKey is the persisted upstream relay firehose cursor.
	// Shared across phases: bootstrap writes into it, steady-state
	// resumes from it, and the merge step will not rewrite it.
	CursorKey = "relay/cursor"
)

// Config controls Consumer behavior.
type Config struct {
	// DataDir is the root jetstream data directory. Optional outside the
	// production orchestrator; forwarded to ingest.Writer for fatal
	// persistence error context.
	DataDir string

	// SegmentsDir is where the consumer writes seg_*.jss files.
	// For bootstrap phase this is "<data-dir>/backfill/live_segments".
	// Once the merge step lands, steady-state callers point this at
	// "<data-dir>/segments".
	SegmentsDir string

	// FS is the filesystem used for segment I/O. Nil uses the host OS
	// filesystem.
	FS vfs.FS

	// Store is the shared metadata store.
	Store metastore.Store

	// SeqKey is the metadata key used by the underlying ingest.Writer
	// for its seq counter. Bootstrap uses "live_segments/seq/next";
	// steady state uses "seq/next".
	SeqKey string

	// ReserveClientVisibleSeqs enables the canonical writer's write-ahead seq
	// lease. Bootstrap live_segments leaves it false because serving is gated.
	ReserveClientVisibleSeqs bool

	// CursorKey is the metadata key for the upstream relay cursor.
	// Both phases use "relay/cursor" (the merge step will hand
	// cursor ownership over without renaming the key).
	CursorKey string

	// RelayURL is the upstream relay HTTP base URL — the same value
	// the operator passes via --relay-url. The consumer derives the
	// WebSocket URL from this internally.
	RelayURL string

	// Logger is required.
	Logger *slog.Logger

	// Metrics is optional; nil means no /metrics counters incrementing.
	Metrics *Metrics

	// DropMetrics is the shared ingest drop counter family, labeled
	// by (source, reason). Optional; nil skips counting.
	DropMetrics *ingest.DropMetrics

	// WriterMetrics flows through to the consumer's internal ingest.Writer.
	// Steady-state callers pass the canonical ingest metrics for the durable
	// archive; bootstrap-time live_segments callers leave it nil because that
	// writer has a throwaway seq space.
	WriterMetrics *ingest.Metrics

	// Verifier runs Sync 1.1 verification on every #commit and #sync
	// before the consumer's Operations() iterator yields ops to the
	// converter. Required.
	//
	// Construct via sync.NewVerifier in the cmd boundary; livestream
	// does not own verifier lifecycle (the verifier's resync worker
	// pool is a process-wide resource and is reusable across a
	// future steady-state consumer).
	Verifier *atmossync.Verifier

	// SyncStateStore is the verifier state store when it supports staged
	// durability. If set, Consumer commits its staged chain/hosting writes in
	// the same pebble batch as the relay cursor after a segment block fsyncs.
	SyncStateStore *syncstate.StateStore

	// Repair, when set, moves automatic Sync 1.1 resyncs off Consumer.Run onto
	// an off-hot-path ClassBulk worker behind a per-DID gate and durable inbox
	// committed atomically with relay/cursor. Steady-state consumers share one
	// Coordinator with RunFailedRepoRetry so no DID ever has concurrent
	// ClassLive and ClassBulk writes in flight.
	Repair *repair.Coordinator

	// Tombstones, when set, is updated after each event is durably appended
	// and assigned a seq. Steady-state passes use it as their live in-memory
	// tombstone source; bootstrap leaves it nil because live_segments are
	// re-sequenced during merge.
	Tombstones *tombstone.Set

	// TombstoneCap triggers an early compaction signal when Tombstones reaches
	// or exceeds the cap. Zero disables cap-triggered signaling.
	TombstoneCap int

	// CompactionTrigger receives a non-blocking signal when the tombstone cap
	// is crossed. The receiver should use a size-1 channel to coalesce bursts.
	CompactionTrigger chan<- struct{}

	// OnCompactionTriggerCoalesced is called when CompactionTrigger is already
	// full and an additional cap-triggered compaction signal is coalesced.
	OnCompactionTriggerCoalesced func()

	// MaxSegmentBytes / MaxEventsPerBlock forward to ingest.Config.
	// Zero means use ingest defaults.
	MaxSegmentBytes       int64
	MaxEventsPerBlock     int
	ReadLogRetentionBytes int64

	// SegmentMetrics flows through the consumer's internal *ingest.Writer
	// to every segment.New it makes. Optional.
	SegmentMetrics segment.SealObserver

	// SegmentIOFaultInjector is a test-only seam forwarded to segment.Writer.
	// Nil in production.
	SegmentIOFaultInjector segment.IOFaultInjector

	// OnEvent is called once per segment.Event after it has been
	// durably appended to the writer. The event passed in carries
	// its assigned Seq.
	//
	// Optional. If nil, Consumer is a pure archive-only sink. If set,
	// OnEvent must be non-blocking and goroutine-safe; the caller is
	// expected to be a fan-out broadcaster that protects itself with
	// bounded buffers.
	//
	// OnEvent runs synchronously in the per-batch loop, so a slow
	// OnEvent will throttle the upstream firehose. Don't block here.
	//
	// Aliasing: the *segment.Event passed in points into processBatch's
	// local slice. The hook MUST NOT retain the pointer past return —
	// it must dereference and forward a fresh value (or copy) to any
	// longer-lived consumer.
	OnEvent func(*segment.Event)

	// OnUpstreamEventSeen is called when this consumer observes a normal
	// upstream subscribeRepos event. The orchestrator wires this only for the
	// steady-state live consumer; bootstrap-live capture deliberately leaves it
	// nil so freshness metrics reflect normal relay interaction only.
	//
	// Synthetic verifier resync events and upstream #sync resync deliveries do
	// not trigger this hook.
	OnUpstreamEventSeen func(time.Time)

	// OnUpstreamEventTime is called at most once per batch with the parsed
	// upstream RFC3339 Time carried by the last normal subscribeRepos event in
	// that batch, alongside the local witness time. Like OnUpstreamEventSeen,
	// only steady-state live ingest wires this; resyncs do not trigger it.
	OnUpstreamEventTime func(eventTime, now time.Time)

	// Catalog and Namespace are forwarded to the inner ingest.Writer. See
	// internal/ingest.Config.Catalog for the contract. Optional.
	Catalog   ingest.SegmentCatalog
	Namespace catalog.Namespace

	// Hot, when set, runs the inner writer in hot mode (design §10.1): each
	// hot batch commits in the leader session with the relay cursor sampled
	// when that batch froze, so the cursor never covers rows in a later
	// batch (§10.4). SegmentsDir is unused and SeqKey must be "seq/next";
	// Store only reads the committed cursor at Run.
	Hot *ingest.HotConfig

	// Direct, when set, runs the inner writer in direct mode (design §10.6):
	// each block commits in the leader session with the relay cursor sampled
	// when that block froze. Bootstrap uses it for bootstrap_live.
	// SegmentsDir is unused and SeqKey must be Namespace's catalog.SeqKey.
	Direct *ingest.DirectConfig

	// BatchSize is the maximum number of upstream events atmos collects into
	// one delivery before invoking processBatch. Zero uses DefaultBatchSize.
	BatchSize int

	// BatchTimeout bounds how long atmos holds a partial batch before
	// delivering it. Zero uses DefaultBatchTimeout.
	BatchTimeout time.Duration

	// now is overridable for tests; production uses time.Now.
	now func() time.Time

	// ReconnectBackoff overrides atmos's subscribeRepos reconnect backoff.
	// Nil preserves atmos defaults. This is intended for deterministic
	// integration harnesses that inject disconnects without paying
	// production-scale sleeps.
	ReconnectBackoff *streaming.BackoffPolicy

	// Dial overrides atmos's websocket dial. Nil uses the real socket.
	// Intended for deterministic harnesses that feed the firehose over an
	// in-memory connection.
	Dial streaming.DialFunc
}

func (c *Config) validate() error {
	if c.SegmentsDir == "" && c.Hot == nil && c.Direct == nil {
		return fmt.Errorf("%w: SegmentsDir is required", ErrInvalidConfig)
	}
	if c.Store == nil {
		return fmt.Errorf("%w: Store is required", ErrInvalidConfig)
	}
	if c.SeqKey == "" {
		return fmt.Errorf("%w: SeqKey is required", ErrInvalidConfig)
	}
	if c.CursorKey == "" {
		return fmt.Errorf("%w: CursorKey is required", ErrInvalidConfig)
	}
	if c.RelayURL == "" {
		return fmt.Errorf("%w: RelayURL is required", ErrInvalidConfig)
	}
	if c.Logger == nil {
		return fmt.Errorf("%w: Logger is required", ErrInvalidConfig)
	}
	if c.Verifier == nil {
		return fmt.Errorf("%w: Verifier is required", ErrInvalidConfig)
	}
	if c.BatchSize < 0 {
		return fmt.Errorf("%w: BatchSize must be non-negative", ErrInvalidConfig)
	}
	if c.BatchTimeout < 0 {
		return fmt.Errorf("%w: BatchTimeout must be non-negative", ErrInvalidConfig)
	}
	return nil
}

const (
	// DefaultBatchSize is the default maximum number of upstream events atmos
	// collects into one delivery before invoking processBatch.
	DefaultBatchSize = 256

	// DefaultBatchTimeout is the default maximum time atmos holds a partial
	// batch before delivering it.
	DefaultBatchTimeout = 10 * time.Millisecond
)

func (c *Config) applyDefaults() {
	if c.BatchSize == 0 {
		c.BatchSize = DefaultBatchSize
	}
	if c.BatchTimeout == 0 {
		c.BatchTimeout = DefaultBatchTimeout
	}
	if c.now == nil {
		c.now = time.Now
	}
}
