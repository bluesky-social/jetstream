// package live: consumer.go owns Consumer, the firehose-to-
// segments pump. Open builds the underlying *ingest.Writer with
// the live-cursor advance hook wired in. Run subscribes to the
// upstream firehose and pushes events through ConvertEvent into
// the writer. Close flushes and tears everything down.
package live

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/bluesky-social/jetstream/internal/obs"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/streaming"
	"github.com/jcalabro/gt"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Consumer drives the upstream firehose into a directory of
// segment files. Goroutine-safe to construct; Run is a
// single-producer loop.
type Consumer struct {
	cfg Config

	// logger is cfg.Logger pre-attributed with
	// component=livestream/consumer for the consumer's own log
	// lines. cfg.Logger itself is left bare so child constructors
	// (ingest.Open) can set their own `component` without slog
	// stacking duplicate keys.
	logger *slog.Logger
	writer *ingest.Writer

	// lastUpstream is the highest upstream seq witnessed by
	// processBatch. Under atmos's default Parallelism>1 the seqs in
	// a single batch are in completion order, not seq order, so we
	// take a max here. This is the value persisted to relay/cursor
	// when no streaming.Client is attached yet (test paths that
	// drive processBatch directly, or the very first Close before
	// the client has yielded any events).
	//
	// In Run, we install `client` below and prefer client.Cursor()
	// over lastUpstream, because atmos's watermark is the only
	// safe-to-persist value: it stays behind any seq still being
	// verified in another worker. Persisting lastUpstream from
	// inside Run would risk skipping a still-in-flight smaller seq
	// across a crash, dropping it from the archive permanently.
	lastUpstream atomic.Int64

	// client is set once at the top of Run after NewClient succeeds, and
	// consulted by the durable-batch cursor sampler to read the
	// watermark-correct cursor. nil before Run starts, after a Run failure
	// that never reached client construction, and in tests that exercise
	// processBatch in isolation.
	client atomic.Pointer[streaming.Client]

	// promoteAt names the row whose append promotes its upstream event's
	// verifier state; see promoteSyncState.
	promoteAt atomic.Pointer[promoteMark]

	closeMu sync.Mutex
	closed  bool
}

type promoteMark struct {
	row   *segment.Event
	group []segment.Event
}

// Open initializes the consumer's writer and validates config.
// Does not subscribe to the firehose; that happens in Run.
func Open(cfg Config) (*Consumer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	cfg.applyDefaults()

	c := &Consumer{
		cfg:    cfg,
		logger: cfg.Logger.With(slog.String("component", "livestream/consumer")),
	}

	// Tombstone observation runs as the writer's OnAppend hook —
	// under the writer mutex, after seq assignment, before the block
	// can flush or the segment seal — NOT after Append returns. The
	// steady-state compactor discovers sealed segments by directory
	// scan from its own goroutine; observing post-Append would open a
	// window where a freshly sealed header's MaxSeq covers a
	// tombstone the set does not yet contain, and the pass would
	// durably advance the watermark past it, evicting it unapplied.
	//
	// The #identity and #account applied-seq ratchets record here for
	// the same before-any-flush reason: Append can synchronously flush
	// a full block, and that flush commits the cursor + StageFlush
	// durable batch. Recording post-Append would open a crash window
	// where the row and cursor batch are durable but the ratchet is not
	// — a restart redelivery would then re-archive the row as a
	// permanent duplicate, the exact bug the guards exist to prevent.
	var onAppend func(ev *segment.Event) error
	if cfg.Tombstones != nil || cfg.SyncStateStore != nil || cfg.Repair != nil {
		ts := cfg.Tombstones
		ss := cfg.SyncStateStore
		rep := cfg.Repair
		onAppend = func(ev *segment.Event) error {
			if ts != nil {
				if err := ts.Observe(ev); err != nil {
					return err
				}
			}
			if rep != nil {
				if err := rep.OnAppend(ev); err != nil {
					return err
				}
			}
			if ss != nil {
				switch ev.Kind {
				case segment.KindAccount:
					ss.RecordAccountSeq(atmos.DID(ev.DID), ev.UpstreamRelayCursor)
				case segment.KindIdentity:
					ss.RecordIdentitySeq(atmos.DID(ev.DID), ev.UpstreamRelayCursor)
				}
				if m := c.promoteAt.Load(); m != nil && m.row == ev {
					c.promoteSyncState(m.group)
				}
			}
			return nil
		}
	}
	w, err := ingest.Open(ingest.Config{
		SegmentsDir:              cfg.SegmentsDir,
		FS:                       cfg.FS,
		DataDir:                  cfg.DataDir,
		Store:                    cfg.Store,
		SeqKey:                   cfg.SeqKey,
		ReserveClientVisibleSeqs: cfg.ReserveClientVisibleSeqs,
		MaxSegmentBytes:          cfg.MaxSegmentBytes,
		MaxEventsPerBlock:        cfg.MaxEventsPerBlock,
		ReadLogRetentionBytes:    cfg.ReadLogRetentionBytes,
		OnAppend:                 onAppend,

		// Bare cfg.Logger; ingest.Open sets its own
		// component=ingest/writer attribute.
		Logger: cfg.Logger,

		// WriterMetrics is nil for bootstrap live_segments and shared
		// with the canonical ingest metrics in steady-state.
		Metrics:                  cfg.WriterMetrics,
		DurableBatchPrepareValue: c.cursorValueForDurableBatch,
		OnDurableBatch:           c.onDurableBatch,
		Catalog:                  cfg.Catalog,
		Namespace:                cfg.Namespace,
		Hot:                      cfg.Hot,
		Direct:                   cfg.Direct,
		SegmentMetrics:           cfg.SegmentMetrics,
		SegmentIOFaultInjector:   cfg.SegmentIOFaultInjector,
	})
	if err != nil {
		return nil, fmt.Errorf("livestream: open writer: %w", err)
	}
	c.writer = w
	if cfg.Repair != nil {
		cfg.Repair.AttachWriter(w)
	}

	return c, nil
}

// Close flushes any pending block, persists the cursor, and closes
// the underlying writer. Idempotent.
func (c *Consumer) Close() error {
	c.closeMu.Lock()
	defer c.closeMu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.writer == nil {
		return nil
	}
	// Flush the active segment and persist the next-seq counter plus the
	// prepare-time cursor/sync-state metadata in one synced durable batch.
	if err := c.writer.Close(); err != nil {
		return fmt.Errorf("livestream: close: %w", err)
	}
	return nil
}

// promoteSyncState marks the verifier chain/hosting state staged for
// one upstream event as durable-eligible, after every row of that
// event's group has been appended to the writer. Until promotion, the
// state stays pending in memory and is never flushed to pebble — so a
// crash mid-group leaves durable chain state at the previous rev, the
// event is redelivered (or the next commit chain-breaks and triggers a
// fresh resync), and a durable KindSync tombstone can never sit above
// a partially-archived replacement set (compaction spec §2.2).
//
// It runs from the OnAppend hook of the group's last row, under the
// writer mutex, so the promotion lands in exactly the durable batch that
// holds that row: each batch snapshots promoted state when it is cut
// (durablePrepare). Promoting after Append returned would let a cut fall
// between the two, and a crash before the next batch commits would leave
// the event's rows durable without its state; its redelivery (its seq can
// be past a watermark held back by a slower parallel event) would then be
// archived twice.
func (c *Consumer) promoteSyncState(segEvts []segment.Event) {
	if c.cfg.SyncStateStore == nil || len(segEvts) == 0 {
		return
	}
	did := atmos.DID(segEvts[0].DID)
	var maxRev string
	for i := range segEvts {
		if segEvts[i].Rev > maxRev {
			maxRev = segEvts[i].Rev
		}
		if segEvts[i].Kind == segment.KindAccount {
			c.cfg.SyncStateStore.PromoteHosting(atmos.DID(segEvts[i].DID), segEvts[i].UpstreamRelayCursor)
		}
		// The #identity applied-seq ratchet (#234) is NOT recorded here:
		// it records in the writer's OnAppend hook (Open), before any
		// full-block flush can commit the cursor batch without it.
	}
	if maxRev != "" {
		c.cfg.SyncStateStore.PromoteChain(did, maxRev)
	}
}

// settleSyncState drops pending verifier state that evt's receipt makes
// unpromotable. It runs before any drop path, so an event that verified but
// is never appended still settles the entries behind it. Async resyncs are
// skipped: atmos delivers them out of order, so later events' entries can be
// behind them and still in flight.
func (c *Consumer) settleSyncState(evt streaming.Event) {
	if c.cfg.SyncStateStore == nil || evt.Resync == streaming.ResyncAsync {
		return
	}
	var did, rev string
	switch {
	case evt.Commit != nil:
		did, rev = evt.Commit.Repo, evt.Commit.Rev
	case evt.Sync != nil:
		did, rev = evt.Sync.DID, evt.Sync.Rev
	case evt.Account != nil:
		did = evt.Account.DID
	case evt.Identity != nil:
		did = evt.Identity.DID
	default:
		return
	}
	c.cfg.SyncStateStore.Settle(atmos.DID(did), rev, evt.Seq)
}

// dropStaleOrderedAsyncResync guards against atmos's async-resync
// delivery race: the synthetic resync event travels on a separate
// channel from the ordered result stream, so a post-resync #commit for
// the same DID can be yielded — and archived — BEFORE the resync's
// KindSync row. Archiving the KindSync row then would give the DID
// tombstone a seq ABOVE the newer commit's rows and compaction would
// permanently erase them. When the persisted/staged chain rev is
// already past the resync's rev, the resync is stale-ordered (or
// pipelined verification has simply run ahead — indistinguishable);
// drop the whole event. Cost of a false positive is bounded staleness
// (this resync's tombstone coverage waits for the next divergence);
// cost of archiving a stale-ordered one is permanent data destruction.
// The root fix is ordered delivery in atmos (compaction spec §12).
func (c *Consumer) dropStaleOrderedAsyncResync(ctx context.Context, evt streaming.Event, segEvts []segment.Event) (bool, error) {
	if evt.Resync != streaming.ResyncAsync || c.cfg.SyncStateStore == nil {
		return false, nil
	}
	if len(segEvts) == 0 || segEvts[0].Kind != segment.KindSync {
		return false, nil
	}
	state, err := c.cfg.SyncStateStore.LoadChain(ctx, atmos.DID(segEvts[0].DID))
	if err != nil {
		return false, fmt.Errorf("livestream: async resync ordering guard: %w", err)
	}
	if state == nil || state.Rev <= segEvts[0].Rev {
		return false, nil
	}
	c.cfg.Metrics.incStaleResyncsDropped()
	c.logger.WarnContext(ctx, "dropped stale-ordered async resync",
		"did", segEvts[0].DID,
		"resync_rev", segEvts[0].Rev,
		"chain_rev", state.Rev,
	)
	return true, nil
}

func (c *Consumer) dropStaleOrderedAsyncResyncHeader(ctx context.Context, evt streaming.Event) (bool, error) {
	if evt.Resync != streaming.ResyncAsync || c.cfg.SyncStateStore == nil || evt.Sync == nil {
		return false, nil
	}
	state, err := c.cfg.SyncStateStore.LoadChain(ctx, atmos.DID(evt.Sync.DID))
	if err != nil {
		return false, fmt.Errorf("livestream: async resync ordering guard: %w", err)
	}
	if state == nil || state.Rev <= evt.Sync.Rev {
		return false, nil
	}
	c.cfg.Metrics.incStaleResyncsDropped()
	c.logger.WarnContext(ctx, "dropped stale-ordered async resync",
		"did", evt.Sync.DID,
		"resync_rev", evt.Sync.Rev,
		"chain_rev", state.Rev,
	)
	return true, nil
}

// dropReplayedAccountEvent guards against relay seq replays of #account
// events. atmos's verifier replay-drops duplicate #commit/#sync deliveries
// (rev-replay protection), but OnAccountEvent's seq guard only suppresses
// verifier STATE updates — the event still flows to the consumer. Without
// this check a relay regression (e.g. restored from backup) re-archives the
// #account row at a fresh jetstream seq, and a replayed account-delete
// landing ABOVE a later reactivate+recreate makes every fold (oracle
// reconstruct, tombstone set, compaction) erase live records permanently.
// The primary comparison uses Jetstream's append-owned applied account seq
// ratchet, recorded in the writer's OnAppend hook. Applied hosting state is
// only a backward-compatible fallback: pending hosting state cannot be used
// because a later pipelined event can stage it before its own rows land, and
// consulting it would drop a legitimate intermediate event.
func (c *Consumer) dropReplayedAccountEvent(ctx context.Context, segEvts []segment.Event, appliedSeqs map[atmos.DID]int64) bool {
	if c.cfg.SyncStateStore == nil || len(segEvts) != 1 || segEvts[0].Kind != segment.KindAccount {
		return false
	}
	appliedSeq := appliedSeqs[atmos.DID(segEvts[0].DID)]
	if appliedSeq == 0 || segEvts[0].UpstreamRelayCursor > appliedSeq {
		return false
	}
	c.cfg.Metrics.incReplayedAccountEventsDropped()
	c.logger.WarnContext(ctx, "dropped replayed account event",
		"did", segEvts[0].DID,
		"seq", segEvts[0].UpstreamRelayCursor,
		"applied_seq", appliedSeq,
	)
	return true
}

// dropReplayedIdentityEvent prevents duplicate identity rows on relay replay
// (#234). Atmos does not track identity revs or verifier state. The writer's
// OnAppend hook records the per-DID applied upstream seq before a block can
// flush; the cursor batch persists it after segment fsync.
//
// The check drops seq <= applied rather than maintaining an unbounded
// membership set. This also drops a previously missing event if it reappears
// below a newer applied seq; relay gaps are counted and logged when observed.
// Zero means no identity row has been applied.
func (c *Consumer) dropReplayedIdentityEvent(ctx context.Context, segEvts []segment.Event, appliedSeqs map[atmos.DID]int64) bool {
	if c.cfg.SyncStateStore == nil || len(segEvts) != 1 || segEvts[0].Kind != segment.KindIdentity {
		return false
	}
	applied := appliedSeqs[atmos.DID(segEvts[0].DID)]
	if applied == 0 || segEvts[0].UpstreamRelayCursor > applied {
		return false
	}
	c.cfg.Metrics.incReplayedIdentityEventsDropped()
	c.logger.WarnContext(ctx, "dropped replayed identity event",
		"did", segEvts[0].DID,
		"seq", segEvts[0].UpstreamRelayCursor,
		"applied_seq", applied,
	)
	return true
}

// cursorValue returns the safe-to-persist upstream cursor: atmos's
// watermark when a streaming.Client is attached, falling back to
// lastUpstream otherwise (tests + early shutdown before any events
// flow). The watermark is always <= the highest seq we've buffered,
// so persisting it can never skip a still-in-flight smaller seq.
func (c *Consumer) cursorValue() int64 {
	if cl := c.client.Load(); cl != nil {
		return cl.Cursor()
	}
	return c.lastUpstream.Load()
}

// durablePrepare is what one durable batch persists besides its rows,
// sampled together under the writer mutex when the batch is cut. The
// cursor comes first: every event at or below it was promoted before
// returning, so the snapshot covers it, and every promotion in the
// snapshot is for rows already in this batch or an earlier one.
type durablePrepare struct {
	cursor int64
	sync   *syncstate.Snapshot
	repair *repair.MetaSnapshot
}

func (c *Consumer) cursorValueForDurableBatch() any {
	return c.prepareDurable(c.cursorValue())
}

func (c *Consumer) prepareDurable(cur int64) durablePrepare {
	p := durablePrepare{cursor: cur}
	if c.cfg.SyncStateStore != nil {
		p.sync = c.cfg.SyncStateStore.Snapshot()
	}
	if c.cfg.Repair != nil {
		p.repair = c.cfg.Repair.SnapshotMeta()
	}
	return p
}

// LastUpstreamSeq returns the highest upstream seq whose ops have
// all been buffered into the active segment. This is the in-memory
// value, NOT the persisted relay/cursor — the persisted cursor
// lags by at most one in-flight block.
//
// Used only by tests to assert how far the consumer has progressed.
func (c *Consumer) LastUpstreamSeq() int64 {
	return c.lastUpstream.Load()
}

// onDurableBatch stages the block-specific relay cursor and verifier sync
// state into the writer's seq/next durable batch. Both are sampled when the
// block is cut, so async commits cannot persist a cursor or verifier state
// that covers events in a later, not-yet-durable prepared block.
func (c *Consumer) onDurableBatch(ctx context.Context, b metastore.Batch, _ uint64, _ bool, prepareValue any) (func(), func(error), error) {
	prep, ok := prepareValue.(durablePrepare)
	if !ok {
		return nil, nil, fmt.Errorf("livestream: durable batch prepare sample has type %T", prepareValue)
	}
	cur := prep.cursor
	if cur < 0 {
		return nil, nil, fmt.Errorf("livestream: refuse to save negative cursor %d to %s", cur, c.cfg.CursorKey)
	}
	if cur > 0 {
		b.Set([]byte(c.cfg.CursorKey), metastore.EncodeVersionedUint64LE(cursorV1, uint64(cur)))
	}
	syncStaged := false
	if prep.sync != nil {
		c.cfg.SyncStateStore.StageSnapshot(b, prep.sync)
		syncStaged = true
	}
	repairStaged := false
	if c.cfg.Repair != nil {
		repairStaged = c.cfg.Repair.StageMetaSnapshot(b, prep.repair)
	}
	if cur == 0 && !syncStaged && !repairStaged {
		return nil, nil, nil
	}
	var afterDone func(error)
	if syncStaged || repairStaged {
		afterDone = func(err error) {
			if err != nil {
				if syncStaged {
					c.cfg.SyncStateStore.AbortStaged()
				}
				if repairStaged {
					c.cfg.Repair.AbortMetaStaged()
				}
			}
		}
	}
	return func() {
		if syncStaged {
			c.cfg.SyncStateStore.CommitStaged()
		}
		if repairStaged {
			c.cfg.Repair.CommitMetaStaged()
		}
		if cur > 0 {
			c.cfg.Metrics.setUpstreamCursor(cur)
		}
	}, afterDone, nil
}

func (c *Consumer) saveCursorAndSyncState(cur int64) error {
	if cur < 0 {
		return fmt.Errorf("livestream: refuse to save negative cursor %d to %s", cur, c.cfg.CursorKey)
	}
	b := c.cfg.Store.NewBatch()
	afterCommit, afterDone, err := c.onDurableBatch(context.Background(), b, 0, true, c.prepareDurable(cur))
	if err != nil {
		return err
	}
	err = b.Commit(context.Background())
	if afterDone != nil {
		afterDone(err)
	}
	if err != nil {
		return fmt.Errorf("livestream: save %s: %w", c.cfg.CursorKey, err)
	}
	if afterCommit != nil {
		afterCommit()
	}
	return nil
}

// Run subscribes to the upstream relay's subscribeRepos firehose
// and pumps events into the underlying writer. Returns nil on
// clean context cancellation; returns the underlying error on a
// fatal write or pebble failure (so the errgroup can tear the
// process down).
//
// Reconnects with exponential backoff are handled internally by
// atmos's streaming.Client; Run does not see transient network
// errors as terminal. Run only returns once ctx is done or on a
// fatal local error: a relay that rejects the dial is retried
// forever, never surfaced as a return.
func (c *Consumer) Run(ctx context.Context) error {
	ctx = ingest.WithClass(ctx, ingest.ClassLive)
	c.closeMu.Lock()
	closed := c.closed
	c.closeMu.Unlock()
	if closed {
		return ErrClosed
	}

	wsURL, err := deriveSubscribeReposURL(c.cfg.RelayURL)
	if err != nil {
		return fmt.Errorf("livestream: %w", err)
	}

	startCursor, err := LoadUpstreamCursor(c.cfg.Store, c.cfg.CursorKey)
	if err != nil {
		return fmt.Errorf("livestream: load start cursor: %w", err)
	}

	c.logger.InfoContext(ctx, "subscribing",
		"url", wsURL,
		"start_cursor", startCursor,
	)

	opts := streaming.Options{
		URL:    wsURL,
		Cursor: gt.Some(startCursor),
		// Collect up to BatchSize events per delivery while bounding idle
		// latency with BatchTimeout (instead of atmos's 500ms default).
		// Under backlog, atmos fills BatchSize directly from its verified
		// queue without waiting for the timer.
		BatchSize:    gt.Some(c.cfg.BatchSize),
		BatchTimeout: gt.Some(c.cfg.BatchTimeout),
		// Verifier is supplied by the caller via livestream.Config; the
		// streaming layer would otherwise auto-attach an in-memory verifier
		// that doesn't survive restart. cmd/jetstream constructs ours with
		// a pebble-backed StateStore + identity cache.
		Verifier: gt.Some(c.cfg.Verifier),
		OnReconnect: gt.Some(func(attempt int, delay time.Duration) {
			c.cfg.Metrics.incReconnects()
			c.logger.WarnContext(ctx, "reconnecting",
				"attempt", attempt,
				"delay", delay,
			)
		}),
	}
	if c.cfg.ReconnectBackoff != nil {
		opts.Backoff = gt.Some(*c.cfg.ReconnectBackoff)
	}
	if c.cfg.Dial != nil {
		opts.Dial = gt.Some(c.cfg.Dial)
	}

	client, err := streaming.NewClient(opts)
	if err != nil {
		return fmt.Errorf("livestream: new client: %w", err)
	}
	c.client.Store(client)
	defer func() {
		// On a clean ctx-cancel shutdown atmos's Events iterator has
		// already torn the socket down (consumeLoop calls conn.CloseNow
		// when its read loop exits), so this client.Close races that and
		// finds the connection already closed, returning a wrapped
		// net.ErrClosed. That's the expected steady-state shutdown path,
		// not a fault — suppress it. We still call Close because on the
		// error-return path (a fatal write/pebble failure surfaced from
		// processBatch) the iterator has NOT cancelled, so Close is what
		// releases the live socket; any non-already-closed error there is
		// genuine and worth a warning.
		cerr := client.Close()
		if cerr != nil && !errors.Is(cerr, net.ErrClosed) {
			c.logger.WarnContext(ctx, "client close", "err", cerr)
		}
	}()

	// atmos ends its iterator on a *DialError: a dial the relay answered
	// with an HTTP rejection instead of an upgrade (atmos <= v0.7.2 also
	// did this for 502/503/429 from a relay under load). For a long-lived
	// ingester that is never terminal: returning would leave the caller's
	// errgroup running everything except the firehose (pop3, 2026-09-29),
	// so resubscribe with backoff until ctx is cancelled. The client keeps
	// its watermark cursor across Events calls.
	for attempt := 0; ; attempt++ {
		for batch, err := range client.Events(ctx) {
			if err != nil {
				// Stream-level errors flow through here; atmos has
				// already flushed the partial batch as nil + err.
				// Classify, log, and continue — the next iteration
				// will either reconnect or yield the next batch.
				c.noteStreamError(ctx, err)
				continue
			}
			attempt = 0

			if perr := c.processBatch(ctx, batch); perr != nil {
				return perr
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		d := resubscribeDelay(c.cfg.ReconnectBackoff, attempt)
		c.cfg.Metrics.incReconnects()
		c.logger.ErrorContext(ctx, "upstream stream ended; resubscribing",
			"attempt", attempt,
			"delay", d,
			"cursor", client.Cursor(),
		)
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
	}
}

// resubscribeMaxDelay caps the default resubscribe backoff. atmos
// already retries overload statuses (5xx/429) itself, so an ended
// iterator means a rejection that looks deterministic (404, 403, a bad
// handshake) — usually a relay misconfiguration or deploy that an
// operator has to fix. Keep probing, but slowly enough not to hammer it.
const resubscribeMaxDelay = 5 * time.Minute

// resubscribeDelay is the wait before re-entering client.Events after
// atmos ended it: exponential with full jitter, like atmos's reconnect
// backoff (whose delay computation is unexported), but with a longer
// default cap. p overrides the policy for test harnesses.
func resubscribeDelay(p *streaming.BackoffPolicy, attempt int) time.Duration {
	var b streaming.BackoffPolicy
	if p != nil {
		b = *p
	}
	initial := b.InitialDelay.ValOr(time.Second)
	maxDelay := b.MaxDelay.ValOr(resubscribeMaxDelay)
	d := float64(initial) * math.Pow(b.Multiplier.ValOr(2), float64(attempt))
	if d > float64(maxDelay) {
		d = float64(maxDelay)
	}
	if b.Jitter.ValOr(true) {
		d *= rand.Float64()
	}
	return time.Duration(d)
}

// noteStreamError counts stream errors by operator response: GapError reports
// upstream loss; UnknownFrameError may require an upgrade; StreamError
// records the relay's code (persistent FutureCursor requires intervention);
// DialError counts relay dial rejections (Run resubscribes after them);
// DropError counts verifier queue losses, including coalesced drops. Other
// errors count as decode failures. Queue drops are permanent local archive
// loss because the cursor advances past the unarchived event.
func (c *Consumer) noteStreamError(ctx context.Context, err error) {
	if gap, ok := errors.AsType[*streaming.GapError](err); ok {
		c.cfg.Metrics.noteSequenceGap(gap.Got - gap.Expected)
		c.logger.WarnContext(ctx, "upstream sequence gap",
			"expected", gap.Expected,
			"got", gap.Got,
			"missed", gap.Got-gap.Expected,
		)
		return
	}
	if uf, ok := errors.AsType[*streaming.UnknownFrameError](err); ok {
		c.cfg.Metrics.incUnknownEvents()
		c.logger.WarnContext(ctx, "unknown frame from relay",
			"t", uf.T,
			"op", uf.Op,
			"seq", uf.Seq,
		)
		return
	}
	if se, ok := errors.AsType[*streaming.StreamError](err); ok {
		c.cfg.Metrics.incStreamErrorFrames(se.Code)
		c.logger.WarnContext(ctx, "error frame from relay",
			"code", se.Code,
			"message", se.Message,
		)
		return
	}
	if de, ok := errors.AsType[*streaming.DialError](err); ok {
		c.cfg.Metrics.incDialRejections()
		c.logger.ErrorContext(ctx, "relay rejected subscribe dial",
			"status", de.StatusCode,
			"err", de.Err,
		)
		return
	}
	if de, ok := errors.AsType[*streaming.DropError](err); ok {
		c.cfg.Metrics.noteVerifyQueueDrops(de.AdditionalDropsSuppressed + 1)
		c.logger.WarnContext(ctx, "verify queue overflow dropped event",
			"did", de.DID,
			"seq", de.Seq,
			"queue_len", de.QueueLen,
			"additional_drops_suppressed", de.AdditionalDropsSuppressed,
		)
		return
	}
	c.cfg.Metrics.incDecodeErrors()
	c.logger.WarnContext(ctx, "stream error", "err", err)
}

// processBatch writes one batch of decoded events into the writer.
func (c *Consumer) processBatch(ctx context.Context, batch []streaming.Event) error {
	return obs.Span(ctx, func(ctx context.Context) error {
		var baselines syncstate.ReplayBaselines
		if ss := c.cfg.SyncStateStore; ss != nil {
			var identDIDs, acctDIDs []atmos.DID
			for _, evt := range batch {
				// Match ConvertEvent's envelope precedence so we only
				// look up DIDs that can reach the replay guards.
				switch {
				case evt.Resync != streaming.ResyncNone && evt.Sync == nil:
				case evt.Commit != nil:
				case evt.Identity != nil:
					identDIDs = append(identDIDs, atmos.DID(evt.Identity.DID))
				case evt.Account != nil:
					acctDIDs = append(acctDIDs, atmos.DID(evt.Account.DID))
				}
			}
			if len(identDIDs) > 0 || len(acctDIDs) > 0 {
				var err error
				baselines, err = ss.LoadReplayBaselines(ctx, identDIDs, acctDIDs)
				if err != nil {
					return fmt.Errorf("livestream: replay guard: %w", err)
				}
			}
		}
		var (
			lastUpstreamTime string
			lastUpstreamNow  time.Time
		)

		for _, evt := range batch {
			c.cfg.Metrics.incEventsReceived()
			c.settleSyncState(evt)

			// Sample after LoadReplayBaselines so slow metadata reads do
			// not stamp stale timestamps and large batches do not flatten
			// every event onto a single time_us plateau.
			witnessed := c.cfg.now()
			witnessedAt := witnessed.UnixMicro()

			// When the unified repair pipeline is wired, move automatic
			// Sync 1.1 resyncs off Consumer.Run BEFORE ConvertEvent clones
			// every record payload or touches ClassBulk. The per-DID gate and
			// durable repair job are staged atomically with relay/cursor.
			if c.cfg.Repair != nil && evt.Resync != streaming.ResyncNone && evt.Sync != nil {
				if stale, err := c.dropStaleOrderedAsyncResyncHeader(ctx, evt); err != nil {
					return err
				} else if stale {
					continue
				}
				if err := c.cfg.Repair.EnqueueLiveResync(evt, witnessedAt); err != nil {
					if errors.Is(err, repair.ErrInvalidRev) {
						c.cfg.DropMetrics.IncDropped(ingest.DropSourceLive, ingest.DropReasonInvalidRev)
						c.noteUpstreamSeq(evt.Seq)
						continue
					}
					return fmt.Errorf("livestream: enqueue repair resync: %w", err)
				}
				c.noteUpstreamSeq(evt.Seq)
				continue
			}

			segEvts, err := ConvertEvent(evt, witnessedAt)
			dme, isDropped := errors.AsType[*DroppedOpsError](err)
			ive, isInvalid := errors.AsType[*InvalidEventError](err)
			switch {
			case errors.Is(err, ErrUnknownEventKind):
				// Forward-compat hole: atmos decoded the frame but
				// yielded an event with no envelope we can archive.
				// (Wire-level unknown frame types never get this far —
				// atmos surfaces those as *UnknownFrameError on the
				// error slot, handled in noteStreamError; both paths
				// land on the same unknown_events_total counter.)
				// Count and log; the cursor we persist to relay/cursor
				// comes from atmos's watermark, which advances past
				// unknown kinds either way. A later build that learns
				// this kind will re-fetch from cursor and any events
				// at-or-after the last persisted watermark — under
				// Parallelism>1 the watermark trails the highest
				// yielded seq, so most near-real-time unknowns are
				// still recoverable on restart, but events that fall
				// behind the watermark before a restart are
				// unreachable. Acceptable trade for cross-DID
				// throughput; revisit if the unknown-event rate ever
				// becomes non-trivial.
				c.cfg.Metrics.incUnknownEvents()
				c.logger.WarnContext(ctx, "unknown event kind",
					"seq", evt.Seq,
				)
				continue
			case isInvalid:
				// Whole-event validation drop (e.g. non-TID rev): the
				// event is recognized but spec-invalid, so no later
				// build can archive it — count it and advance the
				// cursor past it. No log line: hostile upstream input
				// must not be able to drive our log volume; the
				// labeled counter is the operator signal.
				c.cfg.DropMetrics.IncDropped(ingest.DropSourceLive, ive.Reason)
				span := trace.SpanFromContext(ctx)
				if span.IsRecording() {
					span.AddEvent("dropped_invalid_event", trace.WithAttributes(
						attribute.String("reason", string(ive.Reason)),
						attribute.String("did", ive.DID),
						attribute.Int64("seq", evt.Seq),
					))
				}
				c.noteUpstreamSeq(evt.Seq)
				continue
			case isDropped:
				// Per-op drops: missing record blocks (partial-CAR
				// commit from a non-canonical PDS) or spec-invalid op
				// paths. Bump the labeled counters and fall through to
				// archive the surviving ops (segEvts is non-nil and
				// contains the well-formed events). A misbehaving
				// upstream must NOT take the firehose down — a single
				// partial-CAR commit took down a multi-hour bootstrap
				// backfill before this arm was added.
				missingBlocks := 0
				for reason, n := range dme.CountByReason() {
					c.cfg.DropMetrics.AddDropped(ingest.DropSourceLive, reason, n)
					if reason == ingest.DropReasonMissingBlock {
						missingBlocks = n
					}
				}
				// One log line per affected event — for missing-block
				// drops only — keeps volume bounded under a misbehaving
				// PDS spamming the firehose; per-op detail is on
				// dme.Dropped for a future flag that wants it.
				// Validation drops are counter-only by contract.
				if missingBlocks > 0 {
					c.logger.WarnContext(ctx, "dropped ops with missing record blocks",
						"seq", evt.Seq,
						"count", missingBlocks,
						"did", dme.Dropped[0].DID,
					)
				}
			case err != nil:
				c.cfg.Metrics.incDecodeErrors()
				// Bad shape from upstream is invalid external input,
				// not local corruption. Count, log, and advance past
				// this recognized-but-malformed event so one bad repo
				// cannot wedge the firehose consumer forever. Internal
				// append/flush/pebble failures still return below.
				c.logger.WarnContext(ctx, "malformed upstream event",
					"seq", evt.Seq,
					"err", err,
				)
				c.noteUpstreamSeq(evt.Seq)
				continue
			}

			if stale, err := c.dropStaleOrderedAsyncResync(ctx, evt, segEvts); err != nil {
				return err
			} else if stale {
				continue
			}

			if evt.Resync == streaming.ResyncNone && len(segEvts) > 0 {
				if c.cfg.OnUpstreamEventSeen != nil {
					c.cfg.OnUpstreamEventSeen(witnessed)
				}
				if c.cfg.OnUpstreamEventTime != nil {
					if raw := rawUpstreamEventTime(evt); raw != "" {
						lastUpstreamTime = raw
						lastUpstreamNow = witnessed
					}
				}
			}

			if c.dropReplayedAccountEvent(ctx, segEvts, baselines.Account) {
				c.noteUpstreamSeq(evt.Seq)
				continue
			}

			if c.dropReplayedIdentityEvent(ctx, segEvts, baselines.Identity) {
				c.noteUpstreamSeq(evt.Seq)
				continue
			}

			// A resync replaces a whole repo: its rows go through bulk
			// admission, as backfill does, so a large repo cannot stall
			// the live tail (design §10.5).
			appendCtx := ctx
			if evt.Resync != streaming.ResyncNone {
				appendCtx = ingest.WithClass(ctx, ingest.ClassBulk)
			}

			// When a repair coordinator is active, filter validated rows first
			// so gated DIDs capture only validated groups into their durable
			// inbox and never mix ClassLive with an in-flight ClassBulk repair.
			if c.cfg.Repair != nil && evt.Resync == streaming.ResyncNone && len(segEvts) > 0 {
				validated := make([]segment.Event, 0, len(segEvts))
				for i := range segEvts {
					if err := segment.ValidateEvent(segEvts[i]); err != nil {
						if errors.Is(err, segment.ErrFieldTooLong) {
							c.cfg.DropMetrics.IncDropped(ingest.DropSourceLive, ingest.DropReasonFieldTooLong)
							c.logger.WarnContext(ctx, "dropped unarchivable upstream event",
								"seq", evt.Seq,
								"kind", segEvts[i].Kind,
								"did_len", len(segEvts[i].DID),
								"collection_len", len(segEvts[i].Collection),
								"rkey_len", len(segEvts[i].Rkey),
								"rev_len", len(segEvts[i].Rev),
								"payload_len", len(segEvts[i].Payload),
								"err", err,
							)
							continue
						}
						return fmt.Errorf("livestream: invalid segment event: %w", err)
					}
					validated = append(validated, segEvts[i])
				}
				if len(validated) == 0 {
					c.promoteSyncState(segEvts)
					c.noteUpstreamSeq(evt.Seq)
					continue
				}
				handled, err := c.cfg.Repair.InterceptLiveGroup(evt.Seq, validated)
				if err != nil {
					return fmt.Errorf("livestream: repair gate: %w", err)
				}
				if handled {
					c.noteUpstreamSeq(evt.Seq)
					continue
				}
				segEvts = validated
			}

			// The last row that will be appended carries the promotion.
			lastKept := -1
			for i := range segEvts {
				if segment.ValidateEvent(segEvts[i]) == nil {
					lastKept = i
				}
			}
			for i := range segEvts {
				if err := segment.ValidateEvent(segEvts[i]); err != nil {
					if errors.Is(err, segment.ErrFieldTooLong) {
						// Spec-valid but unrepresentable (e.g. a legal
						// 256–512 byte rkey exceeds our 255-byte
						// column): distinct reason so operators can
						// tell "garbage" from "we chose not to
						// represent". The log stays — these are rare
						// and each one is a deliberate archival gap.
						c.cfg.DropMetrics.IncDropped(ingest.DropSourceLive, ingest.DropReasonFieldTooLong)
						c.logger.WarnContext(ctx, "dropped unarchivable upstream event",
							"seq", evt.Seq,
							"kind", segEvts[i].Kind,
							"did_len", len(segEvts[i].DID),
							"collection_len", len(segEvts[i].Collection),
							"rkey_len", len(segEvts[i].Rkey),
							"rev_len", len(segEvts[i].Rev),
							"payload_len", len(segEvts[i].Payload),
							"err", err,
						)
						continue
					}
					return fmt.Errorf("livestream: invalid segment event: %w", err)
				}
				// Append runs the tombstone Observe hook internally
				// (ingest.Config.OnAppend) before any flush/seal.
				if i == lastKept {
					c.promoteAt.Store(&promoteMark{row: &segEvts[i], group: segEvts})
				}
				err := c.writer.Append(appendCtx, &segEvts[i])
				if i == lastKept {
					c.promoteAt.Store(nil)
				}
				if err != nil {
					return fmt.Errorf("livestream: append: %w", err)
				}
				var applied map[atmos.DID]int64
				switch segEvts[i].Kind {
				case segment.KindIdentity:
					applied = baselines.Identity
				case segment.KindAccount:
					applied = baselines.Account
				}
				if applied != nil {
					// Retain this append even if its durable commit clears
					// promoted state before a later event in this batch.
					did := atmos.DID(segEvts[i].DID)
					applied[did] = max(applied[did], segEvts[i].UpstreamRelayCursor)
				}
				c.maybeTriggerCompaction()

				// Forward to downstream subscribers AFTER durable append.
				// segEvts[i].Seq has been populated by Append.
				if c.cfg.OnEvent != nil {
					c.cfg.OnEvent(&segEvts[i])
				}
			}

			if lastKept < 0 {
				// No row to carry it: nothing of this event can be
				// durable, so the promotion's timing does not matter.
				c.promoteSyncState(segEvts)
			}

			// Track the highest seq we've witnessed. Under
			// Parallelism>1 the seqs in this batch are in
			// completion order, so we max rather than store
			// blindly. lastUpstream is informational; the
			// cursor we persist comes from cursorValue() which
			// prefers atmos's watermark.
			c.noteUpstreamSeq(evt.Seq)
		}

		if lastUpstreamTime != "" {
			if ts, err := time.Parse(time.RFC3339Nano, lastUpstreamTime); err == nil {
				c.cfg.OnUpstreamEventTime(ts, lastUpstreamNow)
			}
		}
		return nil
	})
}

// rawUpstreamEventTime returns the raw RFC3339 Time string carried by a normal
// subscribeRepos event envelope, following ConvertEvent's envelope precedence.
func rawUpstreamEventTime(evt streaming.Event) string {
	switch {
	case evt.Commit != nil:
		return evt.Commit.Time
	case evt.Identity != nil:
		return evt.Identity.Time
	case evt.Account != nil:
		return evt.Account.Time
	case evt.Sync != nil:
		return evt.Sync.Time
	default:
		return ""
	}
}

func (c *Consumer) maybeTriggerCompaction() {
	if c.cfg.TombstoneCap <= 0 || c.cfg.CompactionTrigger == nil || c.cfg.Tombstones == nil {
		return
	}
	if c.cfg.Tombstones.Len() < c.cfg.TombstoneCap {
		return
	}
	select {
	case c.cfg.CompactionTrigger <- struct{}{}:
	default:
		if c.cfg.OnCompactionTriggerCoalesced != nil {
			c.cfg.OnCompactionTriggerCoalesced()
		}
	}
}

func (c *Consumer) noteUpstreamSeq(seq int64) {
	if seq <= 0 {
		return
	}
	for {
		prev := c.lastUpstream.Load()
		if seq <= prev || c.lastUpstream.CompareAndSwap(prev, seq) {
			return
		}
	}
}

// Writer returns the live consumer's ingest writer. May be nil before
// Open completes; after Open returns successfully, this is stable
// until Close. Used by callers (cmd/jetstream) that need a writer
// reference for cursor-replay handler wiring.
func (c *Consumer) Writer() *ingest.Writer {
	return c.writer
}
