package diagnostics

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStreamSubscriptionFiltersFrames(t *testing.T) {
	ring := NewRingBuffer(16)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := ring.Subscribe(ctx, Filter{ChannelID: "ch_a", Result: ResultOK}, 8)
	defer sub.Close()

	ring.Record(Attempt{ChannelID: "ch_b", DeviceID: "dev", TX: []byte{1}, Result: ResultOK})
	ring.Record(Attempt{ChannelID: "ch_a", DeviceID: "dev", TX: []byte{2}, RX: []byte{3}, Result: ResultOK})
	ring.Record(Attempt{ChannelID: "ch_a", DeviceID: "dev", TX: []byte{4}, Result: ResultTimeout})

	first := nextStreamEvent(t, sub)
	second := nextStreamEvent(t, sub)
	if first.Frame == nil || second.Frame == nil {
		t.Fatalf("frames missing from events: %+v %+v", first, second)
	}
	if first.Frame.Seq != 2 || first.Frame.Direction != DirectionTX || first.Frame.Hex != "02" {
		t.Fatalf("first event = %+v", first.Frame)
	}
	if second.Frame.Seq != 3 || second.Frame.Direction != DirectionRX || second.Frame.Hex != "03" {
		t.Fatalf("second event = %+v", second.Frame)
	}
	if first.Dropped != 0 || second.Dropped != 0 {
		t.Fatalf("unexpected drops: %+v %+v", first, second)
	}
}

func TestSlowStreamSubscriberNeverBlocksRecord(t *testing.T) {
	ring := NewRingBuffer(1024)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := ring.Subscribe(ctx, Filter{}, 2)
	defer sub.Close()

	const total = 400
	started := time.Now()
	recorded := make(chan struct{})
	go func() {
		defer close(recorded)
		for i := 0; i < total; i++ {
			ring.Record(Attempt{ChannelID: "ch", TX: []byte{byte(i)}, Result: ResultOK})
		}
	}()
	select {
	case <-recorded:
	case <-time.After(2 * time.Second):
		t.Fatal("Record blocked behind a subscriber that never reads")
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("recording %d frames took %v with a blocked subscriber", total, elapsed)
	}

	// Drain what survived. Every pushed frame is either delivered or counted as
	// dropped, so delivered frames plus dropped counts must cover the total.
	var (
		delivered []uint64
		dropped   uint64
		lastSeq   uint64
	)
	deadline := time.After(2 * time.Second)
	for uint64(len(delivered))+dropped < total {
		select {
		case event, ok := <-sub.C():
			if !ok {
				t.Fatalf("subscription closed early: delivered=%d dropped=%d", len(delivered), dropped)
			}
			dropped += event.Dropped
			if event.Frame != nil {
				if event.Frame.Seq <= lastSeq {
					t.Fatalf("frames arrived out of order: %d after %d", event.Frame.Seq, lastSeq)
				}
				lastSeq = event.Frame.Seq
				delivered = append(delivered, event.Frame.Seq)
			}
		case <-deadline:
			t.Fatalf("timed out draining: delivered=%v dropped=%d", delivered, dropped)
		}
	}
	if dropped == 0 {
		t.Fatal("expected a slow subscriber to drop frames")
	}
	if len(delivered) > 3 {
		t.Fatalf("retained %d frames for a capacity-2 subscription, want at most 3", len(delivered))
	}
	if lastSeq != total {
		t.Fatalf("last delivered frame = %d, want newest frame %d", lastSeq, total)
	}

	// At most one frame can have been popped before the buffer filled; every
	// later delivery must come from the newest end of the stream.
	for _, seq := range delivered[min(len(delivered), 1):] {
		if seq < uint64(total-1) {
			t.Fatalf("delivered stale frame %d for a capacity-2 subscription", seq)
		}
	}
}

func TestStreamSubscriptionCancelAndClose(t *testing.T) {
	ring := NewRingBuffer(8)
	ctx, cancel := context.WithCancel(context.Background())
	sub := ring.Subscribe(ctx, Filter{}, 4)
	cancel()
	select {
	case _, ok := <-sub.C():
		if ok {
			t.Fatal("expected the stream to be closed after cancellation")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not close on context cancellation")
	}
	if subs := ring.subs.Load(); subs != nil && len(*subs) != 0 {
		t.Fatalf("canceled subscription still registered: %d", len(*subs))
	}
	sub.Close() // Idempotent after cancellation.

	closed := ring.Subscribe(context.Background(), Filter{}, 4)
	closed.Close()
	select {
	case _, ok := <-closed.C():
		if ok {
			t.Fatal("expected the stream to be closed after Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not close after Close")
	}
	if subs := ring.subs.Load(); subs != nil && len(*subs) != 0 {
		t.Fatalf("closed subscription still registered: %d", len(*subs))
	}
}

func TestStreamSubscriptionCapacityClamp(t *testing.T) {
	ring := NewRingBuffer(8)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, tt := range []struct {
		capacity int
		want     int
	}{
		{capacity: 0, want: DefaultStreamCapacity},
		{capacity: -3, want: DefaultStreamCapacity},
		{capacity: 1, want: 1},
		{capacity: 5000, want: MaxStreamCapacity},
	} {
		sub := ring.Subscribe(ctx, Filter{}, tt.capacity)
		if got := len(sub.queue); got != tt.want {
			t.Errorf("capacity %d produced buffer %d, want %d", tt.capacity, got, tt.want)
		}
		sub.Close()
	}
}

func TestCaptureWritesFilteredNDJSONAndStopsAtSize(t *testing.T) {
	dir := t.TempDir()
	ring := NewRingBuffer(64)
	manager := NewCaptureManager(dir, ring)
	t.Cleanup(func() { _ = manager.Close() })
	manager.testMaxBytes = 350

	status, err := manager.Start(CaptureRequest{ChannelID: "ch_a"})
	if err != nil {
		t.Fatal(err)
	}
	if !status.Active || status.StartedAt.IsZero() {
		t.Fatalf("start status = %+v", status)
	}
	base := filepath.Base(status.File)
	if !strings.HasPrefix(base, "capture-") || !strings.HasSuffix(base, ".ndjson") {
		t.Fatalf("capture file name = %q", base)
	}
	if status.File == "" || filepath.Dir(status.File) != dir {
		t.Fatalf("capture file %q is not under %q", status.File, dir)
	}
	if _, err := os.Stat(status.File); err != nil {
		t.Fatalf("capture file missing while active: %v", err)
	}

	for i := 0; i < 30; i++ {
		ring.Record(Attempt{ChannelID: "ch_a", DeviceID: "dev", TX: []byte{byte(i)}, Result: ResultOK})
		ring.Record(Attempt{ChannelID: "ch_b", DeviceID: "dev", TX: []byte{byte(i)}, Result: ResultOK})
	}
	final := waitForCaptureStop(t, manager, 2*time.Second)
	if final.Active || final.StoppedReason != "size_limit" {
		t.Fatalf("final status = %+v", final)
	}
	if final.Bytes < manager.testMaxBytes {
		t.Fatalf("captured %d bytes, want at least %d", final.Bytes, manager.testMaxBytes)
	}
	if final.File != status.File {
		t.Fatalf("file changed from %q to %q", status.File, final.File)
	}

	data, err := os.ReadFile(final.File)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
	if len(lines) == 0 || lines[0] == "" {
		t.Fatal("capture file is empty")
	}
	if uint64(len(lines)) != final.Frames {
		t.Fatalf("read %d lines, status frames = %d", len(lines), final.Frames)
	}
	for _, line := range lines {
		var frame Frame
		if err := json.Unmarshal([]byte(line), &frame); err != nil {
			t.Fatalf("invalid NDJSON line %q: %v", line, err)
		}
		if frame.ChannelID != "ch_a" {
			t.Fatalf("captured frame from unfiltered channel: %+v", frame)
		}
		if frame.Seq == 0 || frame.Direction == "" {
			t.Fatalf("incomplete frame: %+v", frame)
		}
	}

	stopped, err := manager.Stop()
	if err != nil {
		t.Fatal(err)
	}
	if stopped.Active || stopped.Frames != final.Frames || stopped.File != final.File {
		t.Fatalf("stop after automatic completion = %+v, want %+v", stopped, final)
	}
}

func TestCaptureAutoStopsAtDuration(t *testing.T) {
	dir := t.TempDir()
	ring := NewRingBuffer(16)
	manager := NewCaptureManager(dir, ring)
	t.Cleanup(func() { _ = manager.Close() })
	manager.testDuration = 30 * time.Millisecond

	status, err := manager.Start(CaptureRequest{MaxDurationSec: 300})
	if err != nil {
		t.Fatal(err)
	}
	ring.Record(Attempt{ChannelID: "ch_a", TX: []byte{1}, Result: ResultOK})
	final := waitForCaptureStop(t, manager, 2*time.Second)
	if final.Active || final.StoppedReason != "duration_limit" {
		t.Fatalf("final status = %+v", final)
	}
	if data, err := os.ReadFile(status.File); err != nil {
		t.Fatalf("capture file unreadable after auto-stop: %v", err)
	} else if len(data) != 0 && !strings.HasSuffix(string(data), "\n") {
		t.Fatalf("capture file does not end with a newline: %q", data)
	}
}

func TestCaptureLimitsClampAndValidation(t *testing.T) {
	dir := t.TempDir()
	ring := NewRingBuffer(8)
	manager := NewCaptureManager(dir, ring)
	t.Cleanup(func() { _ = manager.Close() })

	for _, req := range []CaptureRequest{
		{MaxDurationSec: -1},
		{MaxSizeMB: -1},
		{Result: Result("bogus")},
	} {
		if _, err := manager.Start(req); !errors.Is(err, ErrCaptureInvalid) {
			t.Errorf("Start(%+v) error = %v, want ErrCaptureInvalid", req, err)
		}
	}

	if _, err := manager.Start(CaptureRequest{MaxDurationSec: 9999, MaxSizeMB: 999}); err != nil {
		t.Fatal(err)
	}
	manager.mu.Lock()
	session := manager.active
	manager.mu.Unlock()
	if session == nil {
		t.Fatal("capture did not become active")
	}
	if session.maxDuration != MaxCaptureDurationSec*time.Second {
		t.Errorf("max duration = %v, want %v", session.maxDuration, MaxCaptureDurationSec*time.Second)
	}
	if session.maxBytes != MaxCaptureSizeMB<<20 {
		t.Errorf("max bytes = %d, want %d", session.maxBytes, MaxCaptureSizeMB<<20)
	}
	if _, err := manager.Start(CaptureRequest{}); !errors.Is(err, ErrCaptureActive) {
		t.Fatalf("second Start error = %v, want ErrCaptureActive", err)
	}
	if _, err := manager.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Start(CaptureRequest{}); err != nil {
		t.Fatalf("restart after stop: %v", err)
	}
	if err := manager.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Start(CaptureRequest{}); !errors.Is(err, ErrCaptureUnavailable) {
		t.Fatalf("Start after Close error = %v, want ErrCaptureUnavailable", err)
	}
}

func TestCaptureConcurrentStop(t *testing.T) {
	dir := t.TempDir()
	ring := NewRingBuffer(8)
	manager := NewCaptureManager(dir, ring)
	t.Cleanup(func() { _ = manager.Close() })
	status, err := manager.Start(CaptureRequest{})
	if err != nil {
		t.Fatal(err)
	}

	results := make(chan CaptureStatus, 8)
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() {
			got, err := manager.Stop()
			results <- got
			errs <- err
		}()
	}
	for i := 0; i < 8; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent Stop: %v", err)
		}
		got := <-results
		if got.Active || got.File != status.File {
			t.Fatalf("concurrent Stop status = %+v", got)
		}
	}
}

func nextStreamEvent(t *testing.T, sub *StreamSubscription) StreamEvent {
	t.Helper()
	select {
	case event, ok := <-sub.C():
		if !ok {
			t.Fatal("stream closed unexpectedly")
		}
		return event
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for a stream event")
		return StreamEvent{}
	}
}

func waitForCaptureStop(t *testing.T, manager *CaptureManager, timeout time.Duration) CaptureStatus {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		status := manager.Status()
		if !status.Active {
			return status
		}
		if time.Now().After(deadline) {
			t.Fatalf("capture did not stop within %v: %+v", timeout, status)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
