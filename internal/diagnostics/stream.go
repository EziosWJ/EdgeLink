package diagnostics

import (
	"context"
	"sync"
)

const (
	DefaultStreamCapacity = 128
	MaxStreamCapacity     = 4096
)

// StreamEvent is one item delivered to a StreamSubscription. Frame is nil for
// a drop-only notice. Dropped reports how many frames were discarded from this
// subscription since its previous delivered event because the subscriber could
// not keep up.
type StreamEvent struct {
	Frame   *Frame `json:"frame,omitempty"`
	Dropped uint64 `json:"dropped_count,omitempty"`
}

// Subscribe registers a live frame subscription. Every frame recorded after
// registration that matches filter is queued for the subscription. A slow
// consumer never blocks Record: once its bounded buffer is full, the oldest
// queued frame is discarded, the newest is kept, and the accumulated drop
// count is attached to the next delivered event.
//
// capacity defaults to DefaultStreamCapacity for nonpositive values and is
// clamped to MaxStreamCapacity. The subscription ends when ctx is canceled or
// Close is called; callers should always do one of those to release it.
func (r *RingBuffer) Subscribe(ctx context.Context, filter Filter, capacity int) *StreamSubscription {
	if capacity <= 0 {
		capacity = DefaultStreamCapacity
	}
	if capacity > MaxStreamCapacity {
		capacity = MaxStreamCapacity
	}
	s := &StreamSubscription{
		ring:     r,
		filter:   filter,
		out:      make(chan StreamEvent),
		queue:    make([]Frame, capacity),
		notify:   make(chan struct{}, 1),
		done:     make(chan struct{}),
		finished: make(chan struct{}),
	}
	r.addSubscription(s)
	go s.run(ctx)
	return s
}

// StreamSubscription delivers filtered frames to one consumer. It is safe for
// concurrent use. Read from C and call Close when finished.
type StreamSubscription struct {
	ring   *RingBuffer
	filter Filter
	out    chan StreamEvent

	mu      sync.Mutex
	queue   []Frame
	head    int
	size    int
	dropped uint64
	closed  bool

	notify    chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	finished  chan struct{}
}

// C returns the stream of events. The channel is closed after the subscription
// ends, either because its context was canceled or Close was called.
func (s *StreamSubscription) C() <-chan StreamEvent { return s.out }

// Close stops the subscription and waits for its goroutine to exit. It is
// idempotent and safe to call concurrently with the context being canceled.
func (s *StreamSubscription) Close() {
	s.closeOnce.Do(func() { close(s.done) })
	<-s.finished
}

func (s *StreamSubscription) run(ctx context.Context) {
	defer func() {
		s.mu.Lock()
		s.closed = true
		s.queue = nil
		s.mu.Unlock()
		s.ring.removeSubscription(s)
		close(s.out)
		close(s.finished)
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.done:
			return
		case <-s.notify:
		}
		for {
			event, ok := s.next()
			if !ok {
				break
			}
			select {
			case s.out <- event:
			case <-ctx.Done():
				return
			case <-s.done:
				return
			}
		}
	}
}

// push enqueues one frame without ever blocking on the consumer. Callers hold
// no shared locks: the queue is private to the subscription.
func (s *StreamSubscription) push(frame Frame) {
	if !s.filter.matches(frame) {
		return
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if s.size == len(s.queue) {
		// Discard the oldest queued frame, keeping the newest data.
		s.queue[s.head] = Frame{}
		s.head = (s.head + 1) % len(s.queue)
		s.size--
		s.dropped++
	}
	tail := (s.head + s.size) % len(s.queue)
	s.queue[tail] = frame
	s.size++
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *StreamSubscription) next() (StreamEvent, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.size == 0 {
		return StreamEvent{}, false
	}
	frame := s.queue[s.head]
	s.queue[s.head] = Frame{}
	s.head = (s.head + 1) % len(s.queue)
	s.size--
	event := StreamEvent{Frame: &frame}
	if s.dropped != 0 {
		event.Dropped = s.dropped
		s.dropped = 0
	}
	return event, true
}

func (r *RingBuffer) addSubscription(s *StreamSubscription) {
	r.subMu.Lock()
	defer r.subMu.Unlock()
	var next []*StreamSubscription
	if current := r.subs.Load(); current != nil {
		next = append(next, *current...)
	}
	next = append(next, s)
	r.subs.Store(&next)
}

func (r *RingBuffer) removeSubscription(s *StreamSubscription) {
	r.subMu.Lock()
	defer r.subMu.Unlock()
	current := r.subs.Load()
	if current == nil {
		return
	}
	next := make([]*StreamSubscription, 0, len(*current))
	for _, candidate := range *current {
		if candidate != s {
			next = append(next, candidate)
		}
	}
	r.subs.Store(&next)
}

// publish hands each frame to every subscriber. It never waits for a
// subscriber's consumer and holds no lock across subscriber callbacks.
func (r *RingBuffer) publish(frames []Frame) {
	if len(frames) == 0 {
		return
	}
	subs := r.subs.Load()
	if subs == nil {
		return
	}
	for _, sub := range *subs {
		for _, frame := range frames {
			sub.push(frame)
		}
	}
}

func (f Filter) matches(frame Frame) bool {
	return (f.ChannelID == "" || f.ChannelID == frame.ChannelID) &&
		(f.DeviceID == "" || f.DeviceID == frame.DeviceID) &&
		(f.Result == "" || f.Result == frame.Result)
}
