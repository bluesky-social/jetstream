package live

import (
	"context"
	"iter"
	"sync"

	"github.com/jcalabro/atmos/streaming"
)

type eventSource interface {
	Events(context.Context) iter.Seq2[[]streaming.Event, error]
	Cursor() int64
}

type delivery struct {
	events []streaming.Event
	err    error
}

// eventStream reads ahead without treating receipt as archival progress.
// Atmos advances its watermark after each yield returns; a delivery must
// enter pending before that return and stay until all its rows are appended.
// Its seqs then fence the watermark even while the reader runs ahead.
type eventStream struct {
	source    eventSource
	mu        sync.Mutex
	pending   map[*delivery]int64
	watermark int64
}

func newEventStream(source eventSource) *eventStream {
	return &eventStream{source: source, pending: make(map[*delivery]int64), watermark: source.Cursor()}
}

func (s *eventStream) add(d *delivery) {
	var minSeq int64
	for _, evt := range d.events {
		if evt.Seq > 0 && (minSeq == 0 || evt.Seq < minSeq) {
			minSeq = evt.Seq
		}
	}
	s.mu.Lock()
	s.pending[d] = minSeq
	s.mu.Unlock()
}

func (s *eventStream) acknowledge(ds []*delivery) {
	s.mu.Lock()
	for _, d := range ds {
		delete(s.pending, d)
	}
	s.mu.Unlock()
}

func (s *eventStream) cursor() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur := s.source.Cursor()
	for _, seq := range s.pending {
		if seq > 0 {
			cur = min(cur, seq-1)
		}
	}
	// Relay replay can introduce seqs below an already applied watermark;
	// it must not move the durable cursor backwards.
	s.watermark = max(s.watermark, cur)
	return s.watermark
}

// consumeEvents delivers immediately when caught up and drains only already
// queued deliveries into each bulk replay lookup. The queue and processing
// group each hold at most replayBatchSize one-event deliveries; the reader
// may hold one additional delivery waiting to enqueue. Errors keep their
// place in delivery order. Cancellation joins the reader before returning.
func (c *Consumer) consumeEvents(ctx context.Context, stream *eventStream) (bool, error) {
	readCtx, cancel := context.WithCancel(ctx)
	queue := make(chan *delivery, replayBatchSize)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(queue)
		for events, err := range stream.source.Events(readCtx) {
			d := &delivery{events: events, err: err}
			stream.add(d)
			select {
			case queue <- d:
			case <-readCtx.Done():
				// Keep the abandoned delivery pending: Close must not
				// persist a watermark covering its unappended rows.
				return
			}
		}
	}()
	defer func() {
		cancel()
		<-done
	}()

	received := false
	for first := range queue {
		if ctx.Err() != nil {
			// Unprocessed deliveries remain pending through Close.
			return received, nil
		}
		group := []*delivery{first}
	drain:
		for len(group) < replayBatchSize {
			select {
			case next, ok := <-queue:
				if !ok {
					break drain
				}
				group = append(group, next)
			default:
				break drain
			}
		}

		for len(group) > 0 {
			if ctx.Err() != nil {
				return received, nil
			}
			if group[0].err != nil {
				c.noteStreamError(ctx, group[0].err)
				stream.acknowledge(group[:1])
				group = group[1:]
				continue
			}
			var events []streaming.Event
			n := 0
			for n < len(group) && group[n].err == nil {
				events = append(events, group[n].events...)
				n++
			}
			received = true
			if err := c.processBatch(ctx, events); err != nil {
				return received, err
			}
			stream.acknowledge(group[:n])
			group = group[n:]
		}
	}
	return received, nil
}
