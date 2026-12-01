// Package diagnostics retains a bounded history of Modbus traffic and attempts.
package diagnostics

import (
	"encoding/hex"
	"sync"
	"sync/atomic"
	"time"
)

const DefaultCapacity = 2000

type Direction string

const (
	DirectionTX Direction = "tx"
	DirectionRX Direction = "rx"
)

type Result string

const (
	ResultOK        Result = "ok"
	ResultTimeout   Result = "timeout"
	ResultCRCError  Result = "crc_err"
	ResultException Result = "exception"
	ResultIOError   Result = "io_err"
)

// Attempt describes one completed Modbus exchange, including a failed attempt
// that may be retried. TX and RX are the captured bytes, when available.
type Attempt struct {
	Timestamp time.Time // Completion time. Zero uses the time of Record.
	ChannelID string
	DeviceID  string
	TaskID    string
	Mode      string
	TX        []byte
	RX        []byte
	Duration  time.Duration
	Result    Result
	ErrorMsg  string
}

type Frame struct {
	Seq        uint64    `json:"seq"`
	Timestamp  time.Time `json:"timestamp"`
	ChannelID  string    `json:"channel_id"`
	DeviceID   string    `json:"device_id"`
	TaskID     string    `json:"task_id"`
	Direction  Direction `json:"direction"`
	Mode       string    `json:"mode"`
	Hex        string    `json:"hex"`
	DurationMS float64   `json:"duration_ms"`
	Result     Result    `json:"result"`
	ErrorMsg   string    `json:"error_msg"`
}

// Filter matches all of its nonempty fields.
type Filter struct {
	ChannelID string
	DeviceID  string
	Result    Result
}

// RingBuffer is safe for concurrent use. Construct it with NewRingBuffer.
type RingBuffer struct {
	state atomic.Pointer[ringSnapshot]
	// subs is an immutable snapshot of live stream subscribers. Record loads
	// it without locking; registration and removal serialize on subMu.
	subs  atomic.Pointer[[]*StreamSubscription]
	subMu sync.Mutex
}

type ringSnapshot struct {
	seq      uint64
	frames   history[Frame]
	attempts history[attemptSample]
}

// NewRingBuffer retains up to capacity frames and, independently, up to
// capacity attempt samples for statistics. Nonpositive capacity uses the default.
func NewRingBuffer(capacity int) *RingBuffer {
	if capacity <= 0 {
		capacity = DefaultCapacity
	}
	r := &RingBuffer{}
	r.state.Store(&ringSnapshot{frames: newHistory[Frame](capacity), attempts: newHistory[attemptSample](capacity)})
	return r
}

// Record commits the attempt and its available frames together. Frames are
// assigned monotonically increasing sequence numbers, TX first. This method
// publishes an immutable snapshot without waiting for readers or doing I/O.
func (r *RingBuffer) Record(attempt Attempt) {
	if attempt.Timestamp.IsZero() {
		attempt.Timestamp = time.Now()
	}
	frame := Frame{
		Timestamp: attempt.Timestamp, ChannelID: attempt.ChannelID,
		DeviceID: attempt.DeviceID, TaskID: attempt.TaskID, Mode: attempt.Mode,
		DurationMS: float64(attempt.Duration) / float64(time.Millisecond),
		Result:     attempt.Result, ErrorMsg: attempt.ErrorMsg,
	}
	tx, rx := hex.EncodeToString(attempt.TX), hex.EncodeToString(attempt.RX)

	sample := attemptSample{attempt.ChannelID, attempt.Result, attempt.Duration}
	for {
		previous := r.state.Load()
		next := *previous
		next.attempts.add(sample)
		var published [2]Frame
		count := 0
		if tx != "" {
			next.seq++
			frame.Seq, frame.Direction, frame.Hex = next.seq, DirectionTX, tx
			next.frames.add(frame)
			published[count] = frame
			count++
		}
		if rx != "" {
			next.seq++
			frame.Seq, frame.Direction, frame.Hex = next.seq, DirectionRX, rx
			next.frames.add(frame)
			published[count] = frame
			count++
		}
		if r.state.CompareAndSwap(previous, &next) {
			r.publish(published[:count])
			return
		}
	}
}

// Query returns a snapshot of matching frames in ascending sequence order.
func (r *RingBuffer) Query(filter Filter) []Frame {
	history := r.state.Load().frames
	frames := make([]Frame, 0, history.size)
	for i := range history.size {
		frame := history.at(i)
		if (filter.ChannelID == "" || filter.ChannelID == frame.ChannelID) &&
			(filter.DeviceID == "" || filter.DeviceID == frame.DeviceID) &&
			(filter.Result == "" || filter.Result == frame.Result) {
			frames = append(frames, frame)
		}
	}
	return frames
}

type history[T any] struct {
	root     *historyNode[T]
	capacity int
	shift    uint
	next     int
	size     int
}

// The ring indexes slots through fixed-size pages. A write copies only the
// path to the edited page so readers can keep scanning an older snapshot.
const historyPageBits = 3
const historyPageSize = 1 << historyPageBits
const historyPageMask = historyPageSize - 1

type historyNode[T any] struct {
	children [historyPageSize]*historyNode[T]
	page     *[historyPageSize]T
}

func newHistory[T any](capacity int) history[T] {
	h := history[T]{capacity: capacity}
	for pages := (capacity - 1) >> historyPageBits; pages > 0; pages >>= historyPageBits {
		h.shift += historyPageBits
	}
	return h
}

func (n *historyNode[T]) replace(index int, shift uint, item T) *historyNode[T] {
	var copyNode historyNode[T]
	if n != nil {
		copyNode = *n
	}
	slot := (index >> shift) & historyPageMask
	if shift == 0 {
		var page [historyPageSize]T
		if copyNode.page != nil {
			page = *copyNode.page
		}
		page[slot] = item
		copyNode.page = &page
	} else {
		copyNode.children[slot] = copyNode.children[slot].replace(index, shift-historyPageBits, item)
	}
	return &copyNode
}

func (h *history[T]) add(item T) {
	h.root = h.root.replace(h.next, h.shift, item)
	h.next = (h.next + 1) % h.capacity
	h.size = min(h.size+1, h.capacity)
}

func (h *history[T]) at(i int) T {
	index := h.next - h.size + i
	if index < 0 {
		index += h.capacity
	} else if index >= h.capacity {
		index -= h.capacity
	}
	node := h.root
	for shift := h.shift; shift > 0; shift -= historyPageBits {
		node = node.children[(index>>shift)&historyPageMask]
	}
	return node.page[index&historyPageMask]
}
