package follower

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/bluesky-social/jetstream/internal/catalog"
	"github.com/bluesky-social/jetstream/segment"
)

// maxGenBlockCache bounds how many sealed generations keep their per-block
// object IDs and ObjectRows resident in memory. At ~680 blocks per generation,
// 256 generations cap lazy sealed-block metadata at ~175k object rows (~25 MiB)
// regardless of total archive size.
const maxGenBlockCache = 256

// genBlockData holds the immutable per-block object mapping of one sealed
// generation, loaded lazily on first block/segment read (or populated directly
// when an incremental ReadChanges tick seals a new generation).
type genBlockData struct {
	blockIDs  []uint64
	blockLens []int64
	objects   map[uint64]catalog.ObjectRow
}

// validateGenBlocks checks that gbs and objects match g's header and footer
// block index, returning the validated immutable genBlockData.
func validateGenBlocks(
	g *generation,
	gbs []catalog.GenerationBlockRow,
	lookup func(uint64) (catalog.ObjectRow, bool),
) (*genBlockData, error) {
	bad := func(format string, args ...any) error {
		return catalog.Corruptf(catalog.SourceGeneration, "%s segment %d generation %d: %s",
			g.ns, g.idx, g.id, fmt.Sprintf(format, args...))
	}
	if len(g.blocks) != len(gbs) || uint64(g.header.BlockCount) != uint64(len(gbs)) {
		return nil, bad("footer lists %d blocks, header %d, generation_blocks %d", len(g.blocks), g.header.BlockCount, len(gbs))
	}
	bd := &genBlockData{
		blockIDs:  make([]uint64, len(gbs)),
		blockLens: make([]int64, len(gbs)),
		objects:   make(map[uint64]catalog.ObjectRow, len(gbs)),
	}
	off := uint64(segment.ReservedHeaderBytes)
	for i, gb := range gbs {
		if gb.Ordinal != i {
			return nil, bad("generation block %d has ordinal %d", i, gb.Ordinal)
		}
		if g.blocks[i].Offset != off || int64(g.blocks[i].CompressedSize) != gb.CompressedLength {
			return nil, bad("block %d at offset %d with %d bytes; generation_blocks put it at %d with %d",
				i, g.blocks[i].Offset, g.blocks[i].CompressedSize, off, gb.CompressedLength)
		}
		if o, ok := lookup(gb.ObjectID); ok {
			if o.Length != gb.CompressedLength {
				return nil, bad("block %d object %d is %d bytes, want %d", i, gb.ObjectID, o.Length, gb.CompressedLength)
			}
			bd.objects[gb.ObjectID] = o
		}
		bd.blockIDs[i], bd.blockLens[i] = gb.ObjectID, gb.CompressedLength
		off += 8 + uint64(gb.CompressedLength)
	}
	if g.header.FooterOffset != off {
		return nil, bad("footer_offset %d, blocks end at %d", g.header.FooterOffset, off)
	}
	return bd, nil
}

type genCacheEntry struct {
	genID uint64
	data  *genBlockData
}

func genEntryOf(el *list.Element) *genCacheEntry {
	e, _ := el.Value.(*genCacheEntry)
	return e
}

type genLoadCall struct {
	done chan struct{}
	data *genBlockData
	err  error
}

// genBlockCache is a bounded LRU cache of sealed generation block mappings
// with per-generation single-flight loading and reference-counted object lookup
// so Reader.Get/GetRange hits RAM for all ~680 blocks of a segment after one
// PostgreSQL read.
type genBlockCache struct {
	mu       sync.Mutex
	maxGens  int
	ll       *list.List
	entries  map[uint64]*list.Element
	objects  map[uint64]catalog.ObjectRow
	objRefs  map[uint64]int
	inflight map[uint64]*genLoadCall
}

func newGenBlockCache(maxGens int) *genBlockCache {
	if maxGens <= 0 {
		maxGens = maxGenBlockCache
	}
	return &genBlockCache{
		maxGens:  maxGens,
		ll:       list.New(),
		entries:  make(map[uint64]*list.Element),
		objects:  make(map[uint64]catalog.ObjectRow),
		objRefs:  make(map[uint64]int),
		inflight: make(map[uint64]*genLoadCall),
	}
}

func (c *genBlockCache) get(genID uint64) (*genBlockData, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[genID]
	if !ok {
		return nil, false
	}
	c.ll.MoveToFront(el)
	return genEntryOf(el).data, true
}

func (c *genBlockCache) object(id uint64) (catalog.ObjectRow, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.objects[id]
	return r, ok
}

func (c *genBlockCache) put(genID uint64, data *genBlockData) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(genID, data)
}

func (c *genBlockCache) putLocked(genID uint64, data *genBlockData) {
	if el, ok := c.entries[genID]; ok {
		e := genEntryOf(el)
		c.decObjectsLocked(e.data)
		e.data = data
		c.incObjectsLocked(data)
		c.ll.MoveToFront(el)
		return
	}
	el := c.ll.PushFront(&genCacheEntry{genID: genID, data: data})
	c.entries[genID] = el
	c.incObjectsLocked(data)
	for c.ll.Len() > c.maxGens {
		back := c.ll.Back()
		c.ll.Remove(back)
		ev := genEntryOf(back)
		delete(c.entries, ev.genID)
		c.decObjectsLocked(ev.data)
	}
}

func (c *genBlockCache) incObjectsLocked(data *genBlockData) {
	for id, row := range data.objects {
		c.objects[id] = row
		c.objRefs[id]++
	}
}

func (c *genBlockCache) decObjectsLocked(data *genBlockData) {
	for id := range data.objects {
		if n := c.objRefs[id] - 1; n <= 0 {
			delete(c.objRefs, id)
			delete(c.objects, id)
		} else {
			c.objRefs[id] = n
		}
	}
}

// getOrLoad returns the cached genBlockData for genID, or runs load once per
// concurrent caller group. Waiters honor their own ctx without cancelling the
// loader; if the loader fails because its own ctx was cancelled, surviving
// waiters retry cleanly.
func (c *genBlockCache) getOrLoad(ctx context.Context, genID uint64, load func(context.Context) (*genBlockData, error)) (*genBlockData, error) {
	for {
		c.mu.Lock()
		if el, ok := c.entries[genID]; ok {
			c.ll.MoveToFront(el)
			data := genEntryOf(el).data
			c.mu.Unlock()
			return data, nil
		}
		if call, ok := c.inflight[genID]; ok {
			c.mu.Unlock()
			select {
			case <-call.done:
				if call.err == nil {
					return call.data, nil
				}
				// If the leader call failed only because its own ctx ended
				// while ours is still live, retry as a fresh load.
				if ctx.Err() == nil && errIsContext(call.err) {
					continue
				}
				return nil, call.err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		call := &genLoadCall{done: make(chan struct{})}
		c.inflight[genID] = call
		c.mu.Unlock()

		data, err := load(ctx)

		c.mu.Lock()
		if err == nil {
			c.putLocked(genID, data)
		}
		call.data, call.err = data, err
		delete(c.inflight, genID)
		close(call.done)
		c.mu.Unlock()
		return data, err
	}
}

func errIsContext(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// loadGenBlocks ensures g's generation_blocks and block ObjectRows are loaded,
// validated, and cached. If g was retired by compaction/GC before the read,
// loadGenBlocks returns catalog.ErrStaleRef rather than corruption.
func (f *Follower) loadGenBlocks(ctx context.Context, g *generation) (*genBlockData, error) {
	return f.genBlocks.getOrLoad(ctx, g.id, func(ctx context.Context) (*genBlockData, error) {
		rtx, err := f.cfg.DB.BeginRead(ctx)
		if err != nil {
			return nil, fmt.Errorf("follower: load generation %d blocks: %w", g.id, err)
		}
		defer func() { _ = rtx.Close(ctx) }()

		gbs, err := rtx.GenerationBlocks(ctx, []uint64{g.id})
		if err != nil {
			return nil, fmt.Errorf("follower: load generation %d blocks: %w", g.id, err)
		}
		if len(gbs) != len(g.blocks) {
			// Compaction + GC may have deleted this generation between the
			// caller's mirror snapshot and this read. Check whether the
			// generation row itself still exists before blaming corruption.
			gens, gerr := rtx.Generations(ctx, []uint64{g.id})
			if gerr != nil {
				return nil, fmt.Errorf("follower: verify generation %d: %w", g.id, gerr)
			}
			if len(gens) == 0 {
				return nil, fmt.Errorf("%w: %s segment %d generation %d", catalog.ErrStaleRef, g.ns, g.idx, g.id)
			}
		}

		objIDs := make([]uint64, 0, len(gbs))
		for _, gb := range gbs {
			objIDs = append(objIDs, gb.ObjectID)
		}
		slices.Sort(objIDs)
		objIDs = slices.Compact(objIDs)

		objMap := make(map[uint64]catalog.ObjectRow, len(objIDs))
		if len(objIDs) > 0 {
			objs, err := rtx.Objects(ctx, objIDs)
			if err != nil {
				return nil, fmt.Errorf("follower: load generation %d objects: %w", g.id, err)
			}
			for _, o := range objs {
				objMap[o.ID] = o
			}
		}
		return validateGenBlocks(g, gbs, func(id uint64) (catalog.ObjectRow, bool) {
			o, ok := objMap[id]
			return o, ok
		})
	})
}
