package diagnostics

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestRingWrapAndFilter(t *testing.T) {
	ring := NewRingBuffer(3)
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	ring.Record(Attempt{
		Timestamp: now, ChannelID: "serial", DeviceID: "meter", TaskID: "read",
		Mode: "rtu_over_tcp", TX: []byte{0x12}, RX: []byte{0xab, 0xcd},
		Duration: 1500 * time.Microsecond, Result: ResultOK,
	})
	ring.Record(Attempt{ChannelID: "tcp", DeviceID: "relay", TX: []byte{1}, Result: ResultTimeout})
	ring.Record(Attempt{ChannelID: "serial", DeviceID: "relay", TX: []byte{2}, Result: ResultTimeout})

	got := ring.Query(Filter{})
	if len(got) != 3 || got[0].Seq != 2 || got[1].Seq != 3 || got[2].Seq != 4 {
		t.Fatalf("retained frames = %+v", got)
	}
	wantRX := Frame{
		Seq: 2, Timestamp: now, ChannelID: "serial", DeviceID: "meter", TaskID: "read",
		Direction: DirectionRX, Mode: "rtu_over_tcp", Hex: "abcd", DurationMS: 1.5, Result: ResultOK,
	}
	if got[0] != wantRX {
		t.Fatalf("RX frame = %+v, want %+v", got[0], wantRX)
	}
	for _, tt := range []struct {
		filter Filter
		want   []uint64
	}{
		{Filter{ChannelID: "serial"}, []uint64{2, 4}},
		{Filter{DeviceID: "relay"}, []uint64{3, 4}},
		{Filter{Result: ResultTimeout}, []uint64{3, 4}},
		{Filter{ChannelID: "serial", DeviceID: "relay", Result: ResultTimeout}, []uint64{4}},
		{Filter{ChannelID: "tcp", Result: ResultOK}, nil},
	} {
		var seqs []uint64
		for _, frame := range ring.Query(tt.filter) {
			seqs = append(seqs, frame.Seq)
		}
		if !reflect.DeepEqual(seqs, tt.want) {
			t.Errorf("filter %+v returned %v, want %v", tt.filter, seqs, tt.want)
		}
	}
	got[0].Hex = "changed"
	if ring.Query(Filter{})[0] != wantRX {
		t.Fatal("mutating a query snapshot changed the ring")
	}
}

func TestChannelStatsCountAttemptsWithinBoundedWindow(t *testing.T) {
	ring := NewRingBuffer(5)
	for _, attempt := range []Attempt{
		{ChannelID: "a", TX: []byte{0}, Result: ResultOK, Duration: time.Hour}, // Evicted from statistics.
		{ChannelID: "a", TX: []byte{1}, RX: []byte{2}, Result: ResultOK, Duration: 5 * time.Millisecond},
		{ChannelID: "b", TX: []byte{3}, Result: ResultTimeout, Duration: time.Second},
		{ChannelID: "a", TX: []byte{4}, Result: ResultTimeout, Duration: 20 * time.Millisecond},
		{ChannelID: "a", TX: []byte{5}, RX: []byte{6}, Result: ResultCRCError, Duration: 15 * time.Millisecond},
		{ChannelID: "a", Result: ResultIOError, Duration: 4 * time.Millisecond},
	} {
		ring.Record(attempt)
	}
	want := ChannelStats{
		Attempts: 4, Successes: 1, Timeouts: 1, CRCErrors: 1, IOErrors: 1, SuccessRate: 0.25,
		MinDuration: 4 * time.Millisecond, MaxDuration: 20 * time.Millisecond,
		AverageDuration: 11 * time.Millisecond,
	}
	if got := ring.ChannelStats("a"); got != want {
		t.Fatalf("stats = %+v, want %+v", got, want)
	}
	if got := ring.ChannelStats("unknown"); got != (ChannelStats{}) {
		t.Fatalf("unknown channel stats = %+v", got)
	}
	if frames := ring.Query(Filter{}); len(frames) != 5 || frames[0].Seq != 3 || frames[4].Seq != 7 {
		t.Fatalf("retained frames after frameless attempt = %+v", frames)
	}
}

func TestRingConcurrentReadersAndWriters(t *testing.T) {
	ring := NewRingBuffer(0)
	const writers, attempts = 6, 400
	var group sync.WaitGroup
	group.Add(writers + 1)
	for range writers {
		go func() {
			defer group.Done()
			for range attempts {
				ring.Record(Attempt{
					ChannelID: "a", TX: []byte{1}, RX: []byte{2}, Result: ResultOK,
				})
			}
		}()
	}
	go func() {
		defer group.Done()
		for range 100 {
			for i, frame := range ring.Query(Filter{ChannelID: "a"}) {
				if frame.Direction == DirectionTX && i%2 != 0 {
					t.Error("a snapshot split a TX/RX pair")
					break
				}
			}
			if stats := ring.ChannelStats("a"); stats.Attempts != stats.Successes {
				t.Errorf("inconsistent channel statistics: %+v", stats)
			}
		}
	}()
	group.Wait()

	frames := ring.Query(Filter{})
	if len(frames) != 2000 {
		t.Fatalf("default capacity retained %d frames, want 2000", len(frames))
	}
	for i, frame := range frames {
		if want := uint64(writers*attempts*2 - 2000 + i + 1); frame.Seq != want || frame.Timestamp.IsZero() {
			t.Fatalf("frame %d = %+v, want sequence %d and a timestamp", i, frame, want)
		}
	}
	if stats := ring.ChannelStats("a"); stats.Attempts != 2000 || stats.SuccessRate != 1 {
		t.Fatalf("bounded attempt history = %+v", stats)
	}
}
