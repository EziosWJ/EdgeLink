package diagnostics

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	// MaxCaptureDurationSec is the enforced upper bound for a disk capture.
	MaxCaptureDurationSec = 300
	// MaxCaptureSizeMB is the enforced upper bound for a disk capture.
	MaxCaptureSizeMB = 10

	captureFlushInterval = 100 * time.Millisecond
	captureQueueCapacity = 256
	captureWriteBuffer   = 64 << 10
)

var (
	// ErrCaptureActive reports that a capture is already running.
	ErrCaptureActive = errors.New("diagnostics: a capture is already active")
	// ErrCaptureInvalid reports an invalid capture request.
	ErrCaptureInvalid = errors.New("diagnostics: invalid capture request")
	// ErrCaptureUnavailable reports that capturing cannot start, for example
	// because its directory or frame source is missing.
	ErrCaptureUnavailable = errors.New("diagnostics: capture unavailable")
)

// CaptureRequest selects the frames to persist and the capture limits.
// Nonpositive limits use the enforced defaults; values above the maximum are
// clamped. Negative values are rejected.
type CaptureRequest struct {
	MaxDurationSec int    `json:"max_duration_sec"`
	MaxSizeMB      int    `json:"max_size_mb"`
	ChannelID      string `json:"channel_id,omitempty"`
	DeviceID       string `json:"device_id,omitempty"`
	Result         Result `json:"result,omitempty"`
}

// CaptureStatus describes the active or most recently finished capture.
type CaptureStatus struct {
	Active        bool      `json:"active"`
	File          string    `json:"file,omitempty"`
	StartedAt     time.Time `json:"started_at"`
	Frames        uint64    `json:"frames"`
	Bytes         int64     `json:"bytes"`
	Dropped       uint64    `json:"dropped"`
	StoppedReason string    `json:"stopped_reason,omitempty"`
}

// CaptureManager writes a filtered frame stream to newline-delimited JSON on
// demand. Only one capture may be active at a time. It is safe for concurrent
// use and never blocks the diagnostics ring's record path.
type CaptureManager struct {
	dir     string
	initErr error

	mu     sync.Mutex
	ring   *RingBuffer
	active *captureSession
	last   CaptureStatus
	closed bool

	// testDuration and testMaxBytes shorten limits for deterministic tests.
	testDuration time.Duration
	testMaxBytes int64
}

// NewCaptureManager creates a capture manager rooted at dir, creating the
// directory when needed. The optional ring supplies frames to capture; without
// one the manager reports ErrCaptureUnavailable when a capture starts.
func NewCaptureManager(dir string, ring ...*RingBuffer) *CaptureManager {
	m := &CaptureManager{dir: dir}
	switch {
	case dir == "":
		m.initErr = fmt.Errorf("%w: capture directory is required", ErrCaptureInvalid)
	default:
		if err := os.MkdirAll(dir, 0o755); err != nil {
			m.initErr = fmt.Errorf("%w: create capture directory: %v", ErrCaptureUnavailable, err)
		}
	}
	if len(ring) != 0 {
		m.ring = ring[0]
	}
	return m
}

// SetRing attaches the frame source. It must be called before Start.
func (m *CaptureManager) SetRing(ring *RingBuffer) {
	m.mu.Lock()
	m.ring = ring
	m.mu.Unlock()
}

// Start begins a new capture. It fails with ErrCaptureActive while another
// capture is running.
func (m *CaptureManager) Start(req CaptureRequest) (CaptureStatus, error) {
	durationSec := req.MaxDurationSec
	if durationSec < 0 {
		return CaptureStatus{}, fmt.Errorf("%w: max_duration_sec must not be negative", ErrCaptureInvalid)
	}
	if durationSec == 0 || durationSec > MaxCaptureDurationSec {
		durationSec = MaxCaptureDurationSec
	}
	sizeMB := req.MaxSizeMB
	if sizeMB < 0 {
		return CaptureStatus{}, fmt.Errorf("%w: max_size_mb must not be negative", ErrCaptureInvalid)
	}
	if sizeMB == 0 || sizeMB > MaxCaptureSizeMB {
		sizeMB = MaxCaptureSizeMB
	}
	switch req.Result {
	case "", ResultOK, ResultTimeout, ResultCRCError, ResultException, ResultIOError:
	default:
		return CaptureStatus{}, fmt.Errorf("%w: unknown result %q", ErrCaptureInvalid, req.Result)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.initErr != nil {
		return CaptureStatus{}, m.initErr
	}
	if m.closed {
		return CaptureStatus{}, fmt.Errorf("%w: manager closed", ErrCaptureUnavailable)
	}
	if m.active != nil {
		return m.active.snapshot(), ErrCaptureActive
	}
	if m.ring == nil {
		return CaptureStatus{}, fmt.Errorf("%w: no frame source", ErrCaptureUnavailable)
	}

	name, err := captureFileName()
	if err != nil {
		return CaptureStatus{}, fmt.Errorf("%w: %v", ErrCaptureUnavailable, err)
	}
	path := filepath.Join(m.dir, name)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return CaptureStatus{}, fmt.Errorf("%w: create capture file: %v", ErrCaptureUnavailable, err)
	}
	maxDuration := time.Duration(durationSec) * time.Second
	if m.testDuration > 0 {
		maxDuration = m.testDuration
	}
	maxBytes := int64(sizeMB) << 20
	if m.testMaxBytes > 0 {
		maxBytes = m.testMaxBytes
	}

	ctx, cancel := context.WithCancel(context.Background())
	session := &captureSession{
		manager: m, cancel: cancel, file: file, writer: bufio.NewWriterSize(file, captureWriteBuffer),
		path: path, startedAt: time.Now().UTC(), maxDuration: maxDuration, maxBytes: maxBytes,
		filter: Filter{ChannelID: req.ChannelID, DeviceID: req.DeviceID, Result: req.Result},
		stopCh: make(chan struct{}), finished: make(chan struct{}),
	}
	session.sub = m.ring.Subscribe(ctx, session.filter, captureQueueCapacity)
	m.active = session
	status := session.snapshot()
	go session.run()
	return status, nil
}

// Stop finishes the active capture, if any, and returns its final status. It
// is idempotent: when no capture is active it returns the last status.
func (m *CaptureManager) Stop() (CaptureStatus, error) {
	m.mu.Lock()
	session := m.active
	m.mu.Unlock()
	if session == nil {
		m.mu.Lock()
		status := m.last
		m.mu.Unlock()
		return status, nil
	}
	session.requestStop("stopped")
	<-session.finished
	return session.snapshot(), nil
}

// Close stops any active capture and prevents new ones from starting.
func (m *CaptureManager) Close() error {
	m.mu.Lock()
	m.closed = true
	session := m.active
	m.mu.Unlock()
	if session != nil {
		session.requestStop("shutdown")
		<-session.finished
	}
	return nil
}

// Status returns a snapshot of the active capture or the last finished one.
func (m *CaptureManager) Status() CaptureStatus {
	m.mu.Lock()
	session, last := m.active, m.last
	m.mu.Unlock()
	if session != nil {
		return session.snapshot()
	}
	return last
}

func captureFileName() (string, error) {
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", err
	}
	stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	return fmt.Sprintf("capture-%s-%s.ndjson", stamp, hex.EncodeToString(suffix[:])), nil
}

type captureSession struct {
	manager *CaptureManager
	cancel  context.CancelFunc
	sub     *StreamSubscription
	file    *os.File
	writer  *bufio.Writer

	path        string
	filter      Filter
	startedAt   time.Time
	maxDuration time.Duration
	maxBytes    int64

	stopCh   chan struct{}
	stopOnce sync.Once
	finished chan struct{}

	mu      sync.Mutex
	frames  uint64
	bytes   int64
	dropped uint64
	reason  string
	done    bool
	final   CaptureStatus
}

func (s *captureSession) run() {
	timer := time.NewTimer(s.maxDuration)
	ticker := time.NewTicker(captureFlushInterval)
	defer timer.Stop()
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			s.finish()
			return
		case <-timer.C:
			s.requestStop("duration_limit")
			s.finish()
			return
		case <-ticker.C:
			if err := s.writer.Flush(); err != nil {
				s.requestStop("write_error")
				s.finish()
				return
			}
		case event, ok := <-s.sub.C():
			if !ok {
				s.requestStop("closed")
				s.finish()
				return
			}
			if event.Dropped != 0 {
				s.mu.Lock()
				s.dropped += event.Dropped
				s.mu.Unlock()
			}
			if event.Frame == nil {
				continue
			}
			line, err := json.Marshal(event.Frame)
			if err != nil {
				continue // Frame contains only JSON-encodable fields.
			}
			line = append(line, '\n')
			written, err := s.writer.Write(line)
			if err != nil {
				s.requestStop("write_error")
				s.finish()
				return
			}
			s.mu.Lock()
			s.frames++
			s.bytes += int64(written)
			reachedLimit := s.bytes >= s.maxBytes
			s.mu.Unlock()
			if reachedLimit {
				s.requestStop("size_limit")
				s.finish()
				return
			}
		}
	}
}

// requestStop records the first stop reason and wakes the writer. It never
// blocks, so Stop can race with an automatic duration or size stop.
func (s *captureSession) requestStop(reason string) {
	s.mu.Lock()
	if s.reason == "" {
		s.reason = reason
	}
	s.mu.Unlock()
	s.stopOnce.Do(func() { close(s.stopCh) })
}

func (s *captureSession) finish() {
	s.sub.Close()
	_ = s.writer.Flush()
	_ = s.file.Close()
	s.cancel()

	s.mu.Lock()
	reason := s.reason
	if reason == "" {
		reason = "stopped"
	}
	status := CaptureStatus{
		Active: false, File: s.path, StartedAt: s.startedAt,
		Frames: s.frames, Bytes: s.bytes, Dropped: s.dropped, StoppedReason: reason,
	}
	s.reason = reason
	s.done = true
	s.final = status
	s.mu.Unlock()

	s.manager.complete(s, status)
	close(s.finished)
}

func (s *captureSession) snapshot() CaptureStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return s.final
	}
	return CaptureStatus{
		Active: true, File: s.path, StartedAt: s.startedAt,
		Frames: s.frames, Bytes: s.bytes, Dropped: s.dropped, StoppedReason: s.reason,
	}
}

func (m *CaptureManager) complete(s *captureSession, status CaptureStatus) {
	m.mu.Lock()
	if m.active == s {
		m.active = nil
	}
	m.last = status
	m.mu.Unlock()
}
