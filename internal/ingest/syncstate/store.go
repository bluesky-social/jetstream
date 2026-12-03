package syncstate

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"

	"github.com/bluesky-social/jetstream/internal/metastore"
	"github.com/jcalabro/atmos"
	atmossync "github.com/jcalabro/atmos/sync"
)

const (
	chainPrefix = "sync/chain/"
	hostPrefix  = "sync/host/"
	identPrefix = "sync/ident/"
	acctPrefix  = "sync/acct/"
)

// StateStore implements sync.StateStore over the metadata store. One instance
// serves one writer session.
//
// SaveChain and SaveHosting first update pending maps. The verifier can read
// these writes, but they cannot reach the metadata store before the corresponding event
// rows are appended and fsynced.
//
// The live consumer promotes state after appending every row of its event.
// Each durable batch snapshots the promoted entries when it samples its relay
// cursor and stages them into the relay/cursor batch after segment fsync. A crash during resync therefore leaves the old verifier
// state, allowing redelivery or a chain break to archive the full replacement
// set.
//
// Chain promotion is keyed by rev (lexicographically ordered TIDs); hosting
// promotion uses the source account event's upstream seq. A later pipelined
// event stays pending until its own rows are appended, and a replayed account
// row cannot promote newer state.
//
// The verifier runs ahead of the appends, so a DID can have several verified
// events in flight. Each keeps its own pending entry: an event's promotion
// must make exactly its own state durable. With one entry per DID, a later
// event's save hid the earlier event's state, so a batch could commit the
// earlier event's rows and a cursor past it with the DID's state still older.
// After a crash, redelivery then archived the event twice, or the next commit
// chain-broke into a needless resync.
type StateStore struct {
	s  metastore.Store
	mu sync.Mutex

	pendingChain   map[atmos.DID][]pending[string]
	pendingHosting map[atmos.DID][]pending[int64]

	promotedChain   map[atmos.DID][]byte
	promotedHosting map[atmos.DID][]byte

	// committedChain holds chain states this StateStore committed, which
	// are exactly what the metadata store holds for those DIDs: nothing
	// else writes sync/chain/ keys, a StateStore lives for one writer
	// session, and a failed commit ends the session. Without it every
	// commit after a DID's first missed both maps above and read the
	// metadata store, which on a shared backend is a round trip to the
	// catalog before the event is witnessed (about 400 a second in pop2,
	// and the ceiling on how fast the verifier workers could go).
	committedChain recentCache

	// promotedIdent is the per-DID applied #identity seq ratchet
	// (#234). Unlike chain/hosting it is jetstream-owned, not verifier
	// state — atmos does not process #identity events, so there is no
	// pending phase: the consumer records the seq from the writer's
	// OnAppend hook (under the writer mutex, before the row's block can
	// flush), and StageFlush persists it with the cursor batch. Values
	// only ratchet upward.
	promotedIdent map[atmos.DID]int64

	// promotedAccount is the per-DID applied #account seq ratchet. It is
	// intentionally separate from verifier hosting state: hosting promotion
	// is gated by the pending event that produced it, but archival replay
	// dedupe only needs to know that this account row was appended.
	promotedAccount map[atmos.DID]int64

	// unsnapped* are the promotions since the last Snapshot, a subset of
	// promoted*. A snapshot takes them rather than cloning promoted*: its
	// batch commits after every earlier snapshot's batch, which carried the
	// rest. Cloning all of promoted* made every pipelined hot batch restage
	// every uncommitted entry, so a commit backlog (bulk recovery) grew each
	// batch and slowed commits further (design §22.2).
	unsnappedChain   map[atmos.DID][]byte
	unsnappedHosting map[atmos.DID][]byte
	unsnappedIdent   map[atmos.DID]int64
	unsnappedAccount map[atmos.DID]int64

	// staged records exactly which promoted values each StageSnapshot wrote
	// into its batch, oldest first, for batches that have neither committed
	// nor failed. CommitStaged clears only the oldest's, so a promotion that
	// lands between StageSnapshot and CommitStaged is never silently
	// discarded (it flushes with the next batch). Several can be staged at
	// once: a group commit stages each of its batches before committing
	// them in one transaction.
	staged []*Snapshot
	// failed merges what AbortStaged took from staged; the next
	// StageSnapshot carries the entries that are still current.
	failed *Snapshot
}

// pending is one verified but unpromoted state: the chain state after a
// commit (key is its rev) or the hosting state after an account event (key is
// its upstream seq). A DID's entries are oldest first with increasing keys.
type pending[K cmp.Ordered] struct {
	buf []byte
	key K
}

// savePending queues e as did's newest pending state. Entries at or above
// e's key are superseded: the verifier's view of the DID moved back.
//
// Nothing here bounds the queue. Its entries past the consumer's current event
// belong to events still in flight, which the verifier's pipeline depth bounds,
// and each must stay until its own event promotes it. Settle drops the ones
// behind the consumer.
func savePending[K cmp.Ordered](m map[atmos.DID][]pending[K], did atmos.DID, e pending[K]) {
	q := m[did]
	for len(q) > 0 && q[len(q)-1].key >= e.key {
		q = q[:len(q)-1]
	}
	m[did] = append(q, e)
}

// settlePending drops did's entries whose key is below key, except the newest,
// which is the verifier's current view.
func settlePending[K cmp.Ordered](m map[atmos.DID][]pending[K], did atmos.DID, key K) {
	q := m[did]
	i := 0
	for i < len(q)-1 && q[i].key < key {
		i++
	}
	if i > 0 {
		m[did] = append(q[:0], q[i:]...)
	}
}

// latestPending returns did's newest pending state.
func latestPending[K cmp.Ordered](m map[atmos.DID][]pending[K], did atmos.DID) ([]byte, bool) {
	q := m[did]
	if len(q) == 0 {
		return nil, false
	}
	return q[len(q)-1].buf, true
}

// takePending removes and returns did's newest pending state whose key is at
// most max, with every older one, which it supersedes.
func takePending[K cmp.Ordered](m map[atmos.DID][]pending[K], did atmos.DID, max K) ([]byte, bool) {
	q := m[did]
	i := len(q) - 1
	for i >= 0 && q[i].key > max {
		i--
	}
	if i < 0 {
		return nil, false
	}
	buf := q[i].buf
	if i == len(q)-1 {
		delete(m, did)
	} else {
		m[did] = q[i+1:]
	}
	return buf, true
}

// peekPending returns a copy of did's newest pending state whose key is at most
// max without removing it from the pending queue.
func peekPending[K cmp.Ordered](m map[atmos.DID][]pending[K], did atmos.DID, max K) ([]byte, bool) {
	q := m[did]
	for i := len(q) - 1; i >= 0; i-- {
		if q[i].key <= max {
			return append([]byte(nil), q[i].buf...), true
		}
	}
	return nil, false
}

// committedChainCap bounds StateStore.committedChain. An entry is about 200
// bytes, so the cache stays near 50 MB.
const committedChainCap = 1 << 18

// recentCache is a map bounded to about limit entries that keeps the recently
// used ones: when the current generation fills, it becomes the previous one
// and the one before is dropped, and a hit in the previous generation moves
// into the current one.
type recentCache struct {
	limit     int
	cur, prev map[atmos.DID][]byte
}

func newRecentCache(limit int) recentCache {
	return recentCache{limit: limit, cur: make(map[atmos.DID][]byte)}
}

func (c *recentCache) get(did atmos.DID) ([]byte, bool) {
	if v, ok := c.cur[did]; ok {
		return v, true
	}
	v, ok := c.prev[did]
	if ok {
		delete(c.prev, did)
		c.put(did, v)
	}
	return v, ok
}

func (c *recentCache) put(did atmos.DID, v []byte) {
	if _, ok := c.cur[did]; !ok && len(c.cur) >= c.limit/2 {
		c.prev, c.cur = c.cur, make(map[atmos.DID][]byte, len(c.cur))
	}
	delete(c.prev, did)
	c.cur[did] = v
}

func (c *recentCache) delete(did atmos.DID) {
	delete(c.cur, did)
	delete(c.prev, did)
}

// New returns a StateStore that stores chain and hosting state in s under the
// keyspaces "sync/chain/<did>" and "sync/host/<did>".
func New(s metastore.Store) *StateStore {
	return newStateStore(s, committedChainCap)
}

func newStateStore(s metastore.Store, chainCap int) *StateStore {
	p := &StateStore{
		s:               s,
		committedChain:  newRecentCache(chainCap),
		pendingChain:    make(map[atmos.DID][]pending[string]),
		pendingHosting:  make(map[atmos.DID][]pending[int64]),
		promotedChain:   make(map[atmos.DID][]byte),
		promotedHosting: make(map[atmos.DID][]byte),
		promotedIdent:   make(map[atmos.DID]int64),
		promotedAccount: make(map[atmos.DID]int64),
	}
	p.resetUnsnappedLocked()
	return p
}

func (p *StateStore) resetUnsnappedLocked() {
	s := newSnapshot()
	p.unsnappedChain, p.unsnappedHosting = s.chain, s.hosting
	p.unsnappedIdent, p.unsnappedAccount = s.ident, s.account
}

func newSnapshot() *Snapshot {
	return &Snapshot{
		chain:   make(map[atmos.DID][]byte),
		hosting: make(map[atmos.DID][]byte),
		ident:   make(map[atmos.DID]int64),
		account: make(map[atmos.DID]int64),
	}
}

func chainKey(did atmos.DID) []byte {
	return []byte(chainPrefix + string(did))
}

func hostKey(did atmos.DID) []byte {
	return []byte(hostPrefix + string(did))
}

func identKey(did atmos.DID) []byte {
	return []byte(identPrefix + string(did))
}

func acctKey(did atmos.DID) []byte {
	return []byte(acctPrefix + string(did))
}

func (p *StateStore) LoadChain(ctx context.Context, did atmos.DID) (*atmossync.ChainState, error) {
	p.mu.Lock()
	var buf []byte
	if pending, ok := latestPending(p.pendingChain, did); ok {
		buf = append([]byte(nil), pending...)
	} else if promoted, ok := p.promotedChain[did]; ok {
		buf = append([]byte(nil), promoted...)
	} else if committed, ok := p.committedChain.get(did); ok {
		buf = append([]byte(nil), committed...)
	}
	p.mu.Unlock()
	if buf != nil {
		state, err := decodeChainState(buf)
		if err != nil {
			return nil, fmt.Errorf("syncstate: load staged chain %s: %w", did, err)
		}
		return &state, nil
	}

	val, err := p.s.Get(ctx, chainKey(did))
	if errors.Is(err, metastore.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("syncstate: load chain %s: %w", did, err)
	}

	state, err := decodeChainState(val)
	if err != nil {
		return nil, fmt.Errorf("syncstate: load chain %s: %w", did, err)
	}
	return &state, nil
}

// LoadAppliedChain returns the chain state for did EXCLUDING pending entries:
// promoted-but-unflushed state first, then committed cache, then the metadata
// store. Used by the per-DID repair gate to determine the applied archive head
// without being misled by pipelined verifier writes that have not landed yet.
func (p *StateStore) LoadAppliedChain(ctx context.Context, did atmos.DID) (*atmossync.ChainState, error) {
	p.mu.Lock()
	var buf []byte
	if promoted, ok := p.promotedChain[did]; ok {
		buf = append([]byte(nil), promoted...)
	} else if committed, ok := p.committedChain.get(did); ok {
		buf = append([]byte(nil), committed...)
	}
	p.mu.Unlock()
	if buf == nil {
		val, err := p.s.Get(ctx, chainKey(did))
		if errors.Is(err, metastore.ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("syncstate: load applied chain %s: %w", did, err)
		}
		buf = val
	}
	state, err := decodeChainState(buf)
	if err != nil {
		return nil, fmt.Errorf("syncstate: load applied chain %s: %w", did, err)
	}
	return &state, nil
}

func (p *StateStore) SaveChain(_ context.Context, did atmos.DID, state atmossync.ChainState) error {
	buf, err := encodeChainState(state)
	if err != nil {
		return fmt.Errorf("syncstate: save chain %s: %w", did, err)
	}
	p.mu.Lock()
	savePending(p.pendingChain, did, pending[string]{buf: append([]byte(nil), buf...), key: state.Rev})
	p.mu.Unlock()
	return nil
}

func (p *StateStore) LoadHosting(ctx context.Context, did atmos.DID) (*atmossync.HostingState, error) {
	p.mu.Lock()
	var buf []byte
	if pending, ok := latestPending(p.pendingHosting, did); ok {
		buf = append([]byte(nil), pending...)
	} else if promoted, ok := p.promotedHosting[did]; ok {
		buf = append([]byte(nil), promoted...)
	}
	p.mu.Unlock()
	if buf != nil {
		state, err := decodeHostingState(buf)
		if err != nil {
			return nil, fmt.Errorf("syncstate: load staged hosting %s: %w", did, err)
		}
		return &state, nil
	}

	val, err := p.s.Get(ctx, hostKey(did))
	if errors.Is(err, metastore.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("syncstate: load hosting %s: %w", did, err)
	}

	state, err := decodeHostingState(val)
	if err != nil {
		return nil, fmt.Errorf("syncstate: load hosting %s: %w", did, err)
	}
	return &state, nil
}

// LoadAppliedHosting returns the hosting state for did EXCLUDING pending
// entries: promoted-but-unflushed state first, then the metadata store.
// Pending state is staged at verification time, possibly by a later
// pipelined event whose rows have not been appended yet, so it must not
// inform decisions about what has already been applied to the archive. The live consumer
// uses this view to detect relay-replayed #account events: an event whose
// seq is at or below this seq has already had its row appended (per-DID
// delivery is seq-ordered and promotion happens synchronously after
// append), so a second delivery is a relay duplicate, not new data.
func (p *StateStore) LoadAppliedHosting(ctx context.Context, did atmos.DID) (*atmossync.HostingState, error) {
	p.mu.Lock()
	var buf []byte
	if promoted, ok := p.promotedHosting[did]; ok {
		buf = append([]byte(nil), promoted...)
	}
	p.mu.Unlock()
	if buf == nil {
		val, err := p.s.Get(ctx, hostKey(did))
		if errors.Is(err, metastore.ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("syncstate: load applied hosting %s: %w", did, err)
		}
		buf = val
	}
	state, err := decodeHostingState(buf)
	if err != nil {
		return nil, fmt.Errorf("syncstate: load applied hosting %s: %w", did, err)
	}
	return &state, nil
}

func (p *StateStore) SaveHosting(_ context.Context, did atmos.DID, state atmossync.HostingState) error {
	buf, err := encodeHostingState(state)
	if err != nil {
		return fmt.Errorf("syncstate: save hosting %s: %w", did, err)
	}
	p.mu.Lock()
	savePending(p.pendingHosting, did, pending[int64]{buf: append([]byte(nil), buf...), key: state.Seq})
	p.mu.Unlock()
	return nil
}

// LoadAppliedIdentitySeq returns the highest #identity seq whose row
// has been appended for did (promoted-but-unflushed first, then the
// metadata store), or 0 when the DID has never had an identity row. The live
// consumer uses it to detect relay-replayed #identity events (#234) —
// the exact analogue of LoadAppliedHosting for a kind atmos does not
// verify, so jetstream owns the whole lifecycle.
func (p *StateStore) LoadAppliedIdentitySeq(ctx context.Context, did atmos.DID) (int64, error) {
	p.mu.Lock()
	seq, ok := p.promotedIdent[did]
	p.mu.Unlock()
	if ok {
		return seq, nil
	}

	val, err := p.s.Get(ctx, identKey(did))
	if errors.Is(err, metastore.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("syncstate: load applied identity seq %s: %w", did, err)
	}
	got, err := decodeIdentitySeq(val)
	if err != nil {
		return 0, fmt.Errorf("syncstate: load applied identity seq %s: %w", did, err)
	}
	return got, nil
}

// ReplayBaselines holds the per-DID applied upstream seqs loaded for one
// consumer batch: Identity for #identity events and Account for #account
// events (the max of the archive-owned account ratchet and the legacy applied
// hosting state). Maps are non-nil whenever the corresponding input is
// non-empty so callers can ratchet them in place after each appended row.
type ReplayBaselines struct {
	Identity map[atmos.DID]int64
	Account  map[atmos.DID]int64
}

type replayLookupKind uint8

const (
	replayLookupIdent replayLookupKind = iota
	replayLookupAccount
	replayLookupHosting
)

type replayLookup struct {
	did  atmos.DID
	kind replayLookupKind
}

// LoadReplayBaselines loads a batch's #identity and #account replay baselines
// in at most one metadata GetMany round trip, deduplicating DIDs and retaining
// absent keys as zero. Promoted state takes precedence and needs no metadata
// read; for #account DIDs, both the account ratchet and the legacy applied
// hosting key are consulted so neither can miss a higher durable seq. The
// consumer must serialize this call with appends and Delete, then ratchet the
// returned maps after each successful append: commits can clear promoted state
// while the batch is being processed. No future event's seq may enter the maps
// early.
func (p *StateStore) LoadReplayBaselines(ctx context.Context, identDIDs, acctDIDs []atmos.DID) (ReplayBaselines, error) {
	baselines := ReplayBaselines{
		Identity: make(map[atmos.DID]int64, len(identDIDs)),
		Account:  make(map[atmos.DID]int64, len(acctDIDs)),
	}
	if len(identDIDs) == 0 && len(acctDIDs) == 0 {
		return baselines, nil
	}

	type promotedHost struct {
		did atmos.DID
		buf []byte
	}
	var (
		keys          [][]byte
		lookups       []replayLookup
		promotedHosts []promotedHost
	)

	p.mu.Lock()
	for _, did := range identDIDs {
		if _, ok := baselines.Identity[did]; ok {
			continue
		}
		seq, ok := p.promotedIdent[did]
		baselines.Identity[did] = seq
		if !ok {
			keys = append(keys, identKey(did))
			lookups = append(lookups, replayLookup{did: did, kind: replayLookupIdent})
		}
	}
	for _, did := range acctDIDs {
		if _, ok := baselines.Account[did]; ok {
			continue
		}
		seq, ok := p.promotedAccount[did]
		baselines.Account[did] = seq
		if !ok {
			keys = append(keys, acctKey(did))
			lookups = append(lookups, replayLookup{did: did, kind: replayLookupAccount})
		}
		if buf, ok := p.promotedHosting[did]; ok {
			promotedHosts = append(promotedHosts, promotedHost{did: did, buf: buf})
		} else {
			keys = append(keys, hostKey(did))
			lookups = append(lookups, replayLookup{did: did, kind: replayLookupHosting})
		}
	}
	p.mu.Unlock()

	for _, h := range promotedHosts {
		state, err := decodeHostingState(h.buf)
		if err != nil {
			return ReplayBaselines{}, fmt.Errorf("syncstate: load applied hosting %s: %w", h.did, err)
		}
		if state.Seq > baselines.Account[h.did] {
			baselines.Account[h.did] = state.Seq
		}
	}

	if len(keys) == 0 {
		return baselines, nil
	}

	values, err := p.s.GetMany(ctx, keys)
	if err != nil {
		return ReplayBaselines{}, fmt.Errorf("syncstate: load replay baselines: %w", err)
	}
	if len(values) != len(lookups) {
		return ReplayBaselines{}, fmt.Errorf("syncstate: load replay baselines: got %d values for %d keys", len(values), len(lookups))
	}

	for i, val := range values {
		if val == nil {
			continue
		}
		lk := lookups[i]
		switch lk.kind {
		case replayLookupIdent:
			seq, err := decodeIdentitySeq(val)
			if err != nil {
				return ReplayBaselines{}, fmt.Errorf("syncstate: load applied identity seq %s: %w", lk.did, err)
			}
			baselines.Identity[lk.did] = seq
		case replayLookupAccount:
			seq, err := decodeIdentitySeq(val)
			if err != nil {
				return ReplayBaselines{}, fmt.Errorf("syncstate: load applied account seq %s: %w", lk.did, err)
			}
			if seq > baselines.Account[lk.did] {
				baselines.Account[lk.did] = seq
			}
		case replayLookupHosting:
			state, err := decodeHostingState(val)
			if err != nil {
				return ReplayBaselines{}, fmt.Errorf("syncstate: load applied hosting %s: %w", lk.did, err)
			}
			if state.Seq > baselines.Account[lk.did] {
				baselines.Account[lk.did] = state.Seq
			}
		}
	}
	return baselines, nil
}

// LoadAppliedAccountSeq returns the highest #account seq whose row has
// been appended for did (promoted-but-unflushed first, then the metadata
// store), or 0 when the DID has never had an account row. This is Jetstream's
// archive-owned replay ratchet; it deliberately does not consult verifier
// hosting state, whose pending/promotion lifecycle has a different contract.
func (p *StateStore) LoadAppliedAccountSeq(ctx context.Context, did atmos.DID) (int64, error) {
	p.mu.Lock()
	seq, ok := p.promotedAccount[did]
	p.mu.Unlock()
	if ok {
		return seq, nil
	}

	val, err := p.s.Get(ctx, acctKey(did))
	if errors.Is(err, metastore.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("syncstate: load applied account seq %s: %w", did, err)
	}
	got, err := decodeIdentitySeq(val)
	if err != nil {
		return 0, fmt.Errorf("syncstate: load applied account seq %s: %w", did, err)
	}
	return got, nil
}

// RecordIdentitySeq stages the applied #identity seq for did, to be
// flushed by the next StageFlush batch. Ratchet-only: a seq at or
// below the staged value is ignored, so out-of-order calls can never
// move the guard backwards. Callers must invoke it from the writer's
// OnAppend hook — after the row is buffered, before its block can
// flush. That ordering guarantees the ratchet is staged before ANY
// cursor batch that could cover the row commits (a full-block flush inside
// Append stages the durable batch synchronously), so a durable identity row
// always has a durable ratchet, and the flush batch commits after the segment
// fsync, so a durable ratchet value always has its row durable too.
func (p *StateStore) RecordIdentitySeq(did atmos.DID, seq int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.promotedIdent[did]; ok && cur >= seq {
		return
	}
	p.promotedIdent[did] = seq
	p.unsnappedIdent[did] = seq
}

// RecordAccountSeq stages the applied #account seq for did, to be flushed
// by the next StageFlush batch. Ratchet-only, with the same append-before-
// flush ordering requirement as RecordIdentitySeq.
func (p *StateStore) RecordAccountSeq(did atmos.DID, seq int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.promotedAccount[did]; ok && cur >= seq {
		return
	}
	p.promotedAccount[did] = seq
	p.unsnappedAccount[did] = seq
}

// PromoteChain marks the newest pending chain entry for did with rev <=
// maxRev as flushable — the one produced by the upstream event whose rows
// the caller just finished appending (or an earlier one) — and drops the
// older entries it supersedes. Entries with a newer rev belong to later
// pipelined events whose rows have not landed yet; they stay pending.
func (p *StateStore) PromoteChain(did atmos.DID, maxRev string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	buf, ok := takePending(p.pendingChain, did, maxRev)
	if !ok {
		return
	}
	p.promotedChain[did] = buf
	p.unsnappedChain[did] = buf
}

// PromoteHosting marks the newest pending hosting entry for did whose
// source #account event seq is <= maxSeq as flushable — i.e. the archived
// KindAccount row the caller just appended (UpstreamRelayCursor) is
// the event that produced it, or a later one. A redelivered account
// row (which the verifier replay-drops without re-staging) carries an
// older seq and can never promote a newer event's pending state.
func (p *StateStore) PromoteHosting(did atmos.DID, maxSeq int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	buf, ok := takePending(p.pendingHosting, did, maxSeq)
	if !ok {
		return
	}
	p.promotedHosting[did] = buf
	p.unsnappedHosting[did] = buf
}

// PeekPendingChain returns an encoded copy of the newest pending chain entry
// for did with rev <= maxRev without removing it. Used when capturing a live
// group into a gated DID's durable inbox so the verifier keeps seeing the
// in-session checkpoint while the inbox preserves it for restart recovery.
func (p *StateStore) PeekPendingChain(did atmos.DID, maxRev string) ([]byte, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return peekPending(p.pendingChain, did, maxRev)
}

// PeekPendingHosting returns an encoded copy of the newest pending hosting
// entry for did with seq <= maxSeq without removing it.
func (p *StateStore) PeekPendingHosting(did atmos.DID, maxSeq int64) ([]byte, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return peekPending(p.pendingHosting, did, maxSeq)
}

// RestorePendingChain seeds an encoded chain checkpoint from a durable repair
// inbox into the verifier's pending map before the verifier starts after a
// restart. It deliberately does not promote the checkpoint to applied state.
func (p *StateStore) RestorePendingChain(did atmos.DID, encoded []byte) error {
	state, err := decodeChainState(encoded)
	if err != nil {
		return fmt.Errorf("syncstate: restore pending chain %s: %w", did, err)
	}
	p.mu.Lock()
	savePending(p.pendingChain, did, pending[string]{buf: append([]byte(nil), encoded...), key: state.Rev})
	p.mu.Unlock()
	return nil
}

// RestorePendingHosting seeds an encoded hosting checkpoint from a durable
// repair inbox into the verifier's pending map before the verifier starts after
// a restart. It deliberately does not promote the checkpoint to applied state.
func (p *StateStore) RestorePendingHosting(did atmos.DID, encoded []byte) error {
	state, err := decodeHostingState(encoded)
	if err != nil {
		return fmt.Errorf("syncstate: restore pending hosting %s: %w", did, err)
	}
	p.mu.Lock()
	savePending(p.pendingHosting, did, pending[int64]{buf: append([]byte(nil), encoded...), key: state.Seq})
	p.mu.Unlock()
	return nil
}

// PromoteChainBytes promotes a previously captured encoded chain checkpoint
// directly to durable-eligible state (used from OnAppend when draining a repair
// inbox group whose rows are now appended to the main archive) and drops any
// pending entries at or below its rev.
func (p *StateStore) PromoteChainBytes(did atmos.DID, encoded []byte) error {
	state, err := decodeChainState(encoded)
	if err != nil {
		return fmt.Errorf("syncstate: promote chain bytes %s: %w", did, err)
	}
	cp := append([]byte(nil), encoded...)
	p.mu.Lock()
	defer p.mu.Unlock()
	_, _ = takePending(p.pendingChain, did, state.Rev)
	p.promotedChain[did] = cp
	p.unsnappedChain[did] = cp
	return nil
}

// PromoteHostingBytes promotes a previously captured encoded hosting checkpoint
// directly to durable-eligible state and drops any pending entries at or below
// its seq.
func (p *StateStore) PromoteHostingBytes(did atmos.DID, encoded []byte) error {
	state, err := decodeHostingState(encoded)
	if err != nil {
		return fmt.Errorf("syncstate: promote hosting bytes %s: %w", did, err)
	}
	cp := append([]byte(nil), encoded...)
	p.mu.Lock()
	defer p.mu.Unlock()
	_, _ = takePending(p.pendingHosting, did, state.Seq)
	p.promotedHosting[did] = cp
	p.unsnappedHosting[did] = cp
	return nil
}

// PromoteSnapshotChain encodes and promotes a verified repair snapshot's chain
// state to durable-eligible state when the snapshot's last row is appended.
func (p *StateStore) PromoteSnapshotChain(did atmos.DID, state atmossync.ChainState) error {
	buf, err := encodeChainState(state)
	if err != nil {
		return fmt.Errorf("syncstate: promote snapshot chain %s: %w", did, err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	_, _ = takePending(p.pendingChain, did, state.Rev)
	p.promotedChain[did] = buf
	p.unsnappedChain[did] = buf
	return nil
}

// Settle records that the consumer has received did's upstream event with
// chain rev rev (empty when the event carries none) and relay seq seq, and
// drops the pending entries of earlier events. The consumer handles events one
// at a time in per-DID verification order, so every earlier event has already
// appended and promoted its entry or been dropped, and an entry below this
// event's keys can never promote again. Without this, a DID whose events keep
// verifying but never appending would grow its queue without bound.
//
// Settle keeps the newest entry even when it is older: loads read it, and
// dropping it would move the verifier's view back. It must not be called for
// events delivered out of verification order (atmos's async resyncs).
func (p *StateStore) Settle(did atmos.DID, rev string, seq int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if rev != "" {
		settlePending(p.pendingChain, did, rev)
	}
	settlePending(p.pendingHosting, did, seq)
}

// Snapshot is the state promoted between two instants, for a later
// StageSnapshot.
type Snapshot struct {
	chain, hosting map[atmos.DID][]byte
	ident, account map[atmos.DID]int64
}

func (s *Snapshot) forget(did atmos.DID) {
	delete(s.chain, did)
	delete(s.hosting, did)
	delete(s.ident, did)
	delete(s.account, did)
}

// Snapshot captures the state promoted since the previous Snapshot. A
// durable batch whose writes are prepared before they commit (async flush,
// pipelined hot batches) must snapshot when it samples its relay cursor,
// under the writer mutex: an entry promoted later can belong to an event
// whose rows are in a later batch, and persisting it with this one lets a
// crash between the two commits leave state newer than the archive, so the
// verifier drops the redelivered event as a rev replay.
//
// Staging only the delta relies on snapshots' batches committing in the
// order they were taken, which the writer guarantees: it commits in seq
// order, and a failed commit ends the writer and its session's StateStore.
// Were a later batch to commit after an earlier one failed, the failed
// batch's entries would be missing, which leaves durable state older than
// the archive: the verifier then sees a chain break and resyncs, rather than
// dropping an event.
func (p *StateStore) Snapshot() *Snapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	snap := &Snapshot{
		chain:   p.unsnappedChain,
		hosting: p.unsnappedHosting,
		ident:   p.unsnappedIdent,
		account: p.unsnappedAccount,
	}
	p.resetUnsnappedLocked()
	return snap
}

// StageFlush stages the state promoted now; see StageSnapshot.
func (p *StateStore) StageFlush(b metastore.Batch) {
	p.StageSnapshot(b, p.Snapshot())
}

// StageSnapshot adds snap's verifier state writes to b and records them so
// CommitStaged can clear exactly them. Pending (not yet promoted) entries
// are never flushed: their event rows are not durable yet.
//
// Each staged batch must end in CommitStaged or AbortStaged, in staging
// order.
func (p *StateStore) StageSnapshot(b metastore.Batch, snap *Snapshot) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Entries staged into a batch that failed to commit and still current
	// ride with this batch, as they would have in a full snapshot.
	if f := p.failed; f != nil {
		carry(snap.chain, f.chain, p.promotedChain, bytes.Equal)
		carry(snap.hosting, f.hosting, p.promotedHosting, bytes.Equal)
		carry(snap.ident, f.ident, p.promotedIdent, func(a, b int64) bool { return a == b })
		carry(snap.account, f.account, p.promotedAccount, func(a, b int64) bool { return a == b })
		p.failed = nil
	}
	p.staged = append(p.staged, snap)
	for did, val := range snap.chain {
		b.Set(chainKey(did), val)
	}
	for did, val := range snap.hosting {
		b.Set(hostKey(did), val)
	}
	for did, seq := range snap.ident {
		b.Set(identKey(did), encodeIdentitySeq(seq))
	}
	for did, seq := range snap.account {
		b.Set(acctKey(did), encodeIdentitySeq(seq))
	}
}

// carry adds to dst each failed capture that is still the promoted value
// and that dst does not supersede.
func carry[V any](dst, failed, promoted map[atmos.DID]V, equal func(a, b V) bool) {
	for did, v := range failed {
		if _, ok := dst[did]; ok {
			continue
		}
		if cur, ok := promoted[did]; ok && equal(cur, v) {
			dst[did] = v
		}
	}
}

// CommitStaged clears the promoted entries the oldest staged batch
// captured, after that batch commits successfully, and caches its chain
// states for LoadChain. Entries promoted
// (or re-saved) after the capture are left in place for the next flush
// — clearing the whole map here would silently discard a write that
// was never in the batch.
func (p *StateStore) CommitStaged() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.staged) == 0 {
		return
	}
	s := p.staged[0]
	p.staged[0] = nil
	p.staged = p.staged[1:]
	for did, captured := range s.chain {
		if cur, ok := p.promotedChain[did]; ok && bytes.Equal(cur, captured) {
			delete(p.promotedChain, did)
		}
		// Even when a newer promotion superseded it: this is what the
		// metadata store now holds, and the promotion still shadows it.
		p.committedChain.put(did, captured)
	}
	for did, captured := range s.hosting {
		if cur, ok := p.promotedHosting[did]; ok && bytes.Equal(cur, captured) {
			delete(p.promotedHosting, did)
		}
	}
	for did, captured := range s.ident {
		if cur, ok := p.promotedIdent[did]; ok && cur == captured {
			delete(p.promotedIdent, did)
		}
	}
	for did, captured := range s.account {
		if cur, ok := p.promotedAccount[did]; ok && cur == captured {
			delete(p.promotedAccount, did)
		}
	}
}

// AbortStaged records that every staged batch not yet committed failed.
// Writers commit in order and nothing after a failure, so a failed batch
// takes every later staged batch with it. The next StageSnapshot restages
// what they held that is still current.
func (p *StateStore) AbortStaged() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.staged) == 0 {
		return
	}
	if p.failed == nil {
		p.failed = newSnapshot()
	}
	// Oldest first, so a later capture of the same DID wins.
	for _, s := range p.staged {
		maps.Copy(p.failed.chain, s.chain)
		maps.Copy(p.failed.hosting, s.hosting)
		maps.Copy(p.failed.ident, s.ident)
		maps.Copy(p.failed.account, s.account)
	}
	p.staged = nil
}

// Delete atomically removes both chain and hosting state for did in one
// metadata batch. Atomicity is required by the sync.StateStore contract, which
// is also the only reason Delete exists.
//
// Delete must not race the consumer's StageFlush/CommitStaged window:
// today nothing calls it (atmos documents it for operator tooling), but
// a future caller must run it on the consumer goroutine or while the
// consumer is stopped, or a captured promoted entry could be re-written
// by the in-flight cursor batch after this delete commits.
func (p *StateStore) Delete(ctx context.Context, did atmos.DID) error {
	p.mu.Lock()
	delete(p.pendingChain, did)
	delete(p.pendingHosting, did)
	delete(p.promotedChain, did)
	p.committedChain.delete(did)
	delete(p.promotedHosting, did)
	delete(p.promotedIdent, did)
	delete(p.promotedAccount, did)
	delete(p.unsnappedChain, did)
	delete(p.unsnappedHosting, did)
	delete(p.unsnappedIdent, did)
	delete(p.unsnappedAccount, did)
	for _, s := range p.staged {
		s.forget(did)
	}
	if p.failed != nil {
		p.failed.forget(did)
	}
	p.mu.Unlock()

	b := p.s.NewBatch()
	b.Delete(chainKey(did))
	b.Delete(hostKey(did))
	b.Delete(identKey(did))
	b.Delete(acctKey(did))
	if err := b.Commit(ctx); err != nil {
		return fmt.Errorf("syncstate: delete %s: %w", did, err)
	}
	return nil
}
