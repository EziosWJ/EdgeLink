package event

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/EziosWJ/EdgeLink/internal/point"
)

type Bus struct {
	mu          sync.Mutex
	subscribers map[*subscription]struct{}
	done        chan struct{}
	workers     sync.WaitGroup
	logger      *slog.Logger
	dropped     atomic.Uint64
}

type subscription struct {
	ctx       context.Context
	out       chan PointBatchEvent
	wake      chan struct{}
	snapshots *snapshotQueue // Nil for a rule subscriber, whose queue is out.
	dropped   atomic.Uint64
}

// snapshotQueue is guarded by Bus.mu. While sending, the head remains reserved
// in the queue so its capacity includes the batch waiting on the consumer.
type snapshotQueue struct {
	batches [SnapshotCapacity]PointBatchEvent
	head    int
	size    int
	sending bool
}

func NewBus(logger *slog.Logger) *Bus {
	if logger == nil {
		logger = slog.Default()
	}
	return &Bus{
		subscribers: make(map[*subscription]struct{}),
		done:        make(chan struct{}),
		logger:      logger,
	}
}

// SubscribeSnapshots delivers batches in FIFO order. On overflow, undelivered
// points superseded by the incoming batch can be removed. If space is still
// needed, the oldest batch available for eviction is dropped. The buffer is
// internal to the subscription.
func (b *Bus) SubscribeSnapshots(ctx context.Context) <-chan PointBatchEvent {
	return b.subscribe(ctx, &snapshotQueue{}, 0)
}

// SubscribeRules delivers intact batches in FIFO order and rejects incoming
// deliveries when this subscriber's buffer is full.
func (b *Bus) SubscribeRules(ctx context.Context) <-chan PointBatchEvent {
	return b.subscribe(ctx, nil, RuleCapacity)
}

func (b *Bus) subscribe(ctx context.Context, snapshots *snapshotQueue, capacity int) <-chan PointBatchEvent {
	s := &subscription{
		ctx: ctx, out: make(chan PointBatchEvent, capacity),
		wake: make(chan struct{}, 1), snapshots: snapshots,
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.subscribers == nil || ctx.Err() != nil {
		close(s.out)
		return s.out
	}
	b.subscribers[s] = struct{}{}
	b.workers.Add(1)
	go b.run(s)
	return s.out
}

func (b *Bus) run(s *subscription) {
	defer b.workers.Done()
	defer func() {
		b.mu.Lock()
		delete(b.subscribers, s)
		close(s.out)
		b.mu.Unlock()
		b.warnDropped(s)
	}()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-b.done:
			return
		case <-s.wake:
			if s.snapshots != nil {
				if !b.sendSnapshots(s) {
					return
				}
			} else {
				b.warnDropped(s)
			}
		}
	}
}

func (b *Bus) sendSnapshots(s *subscription) bool {
	q := s.snapshots
	for {
		b.mu.Lock()
		if q.size == 0 {
			b.mu.Unlock()
			return true
		}
		q.sending = true
		batch := q.batches[q.head]
		b.mu.Unlock()
		select {
		case <-s.ctx.Done():
			return false
		case <-b.done:
			return false
		case s.out <- batch:
		}
		b.mu.Lock()
		q.batches[q.head] = PointBatchEvent{}
		q.head = q.index(1)
		q.size--
		q.sending = false
		b.mu.Unlock()
	}
}

func (b *Bus) warnDropped(s *subscription) {
	if count := s.dropped.Swap(0); count != 0 {
		b.logger.Warn("rule subscriber queue full", "dropped_rule_events", count)
	}
}

// Publish enqueues a committed batch without waiting for subscribers or logging.
// Concurrent calls are serialized. A producer requiring acquisition order must
// call Publish in that order.
func (b *Bus) Publish(batch PointBatchEvent) {
	if len(batch.Values) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for s := range b.subscribers {
		if s.ctx.Err() != nil {
			continue
		}
		if s.snapshots != nil {
			s.snapshots.push(copyBatch(batch))
			s.signal()
			continue
		}
		// The bus is the only sender and is holding the lock. A consumer can
		// only free space, so an available slot cannot disappear here.
		if len(s.out) < cap(s.out) {
			s.out <- copyBatch(batch)
			continue
		}
		b.dropped.Add(1)
		s.dropped.Add(1)
		s.signal()
	}
}

func copyBatch(batch PointBatchEvent) PointBatchEvent {
	batch.Values = slices.Clone(batch.Values)
	batch.ScriptOrigins = slices.Clone(batch.ScriptOrigins)
	return batch
}

func (s *subscription) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (q *snapshotQueue) index(offset int) int {
	return (q.head + offset) % len(q.batches)
}

func (q *snapshotQueue) push(batch PointBatchEvent) {
	if q.size == len(q.batches) {
		q.makeRoom(batch.Values)
	}
	q.batches[q.index(q.size)] = batch
	q.size++
}

func (q *snapshotQueue) makeRoom(values []point.PointValue) {
	type key struct{ device, point string }
	latest := make(map[key]struct{}, len(values))
	for _, v := range values {
		latest[key{v.DeviceID, v.PointID}] = struct{}{}
	}
	first := 0
	if q.sending {
		first = 1
	}
	write := first
	for read := first; read < q.size; read++ {
		batch := q.batches[q.index(read)]
		batch.Values = slices.DeleteFunc(batch.Values, func(v point.PointValue) bool {
			_, superseded := latest[key{v.DeviceID, v.PointID}]
			return superseded
		})
		if len(batch.Values) != 0 {
			q.batches[q.index(write)] = batch
			write++
		}
	}
	if write == q.size {
		for i := first; i+1 < write; i++ {
			q.batches[q.index(i)] = q.batches[q.index(i+1)]
		}
		write--
	}
	for i := write; i < q.size; i++ {
		q.batches[q.index(i)] = PointBatchEvent{}
	}
	q.size = write
}

func (b *Bus) Metrics() Metrics {
	return Metrics{DroppedRuleEvents: b.dropped.Load()}
}

// Close stops publishing and closes subscriber channels. Rules can read their
// buffered batches after closure. Pending snapshot deliveries can be discarded.
func (b *Bus) Close() {
	b.mu.Lock()
	if b.subscribers != nil {
		b.subscribers = nil
		close(b.done)
	}
	b.mu.Unlock()
	b.workers.Wait()
}
