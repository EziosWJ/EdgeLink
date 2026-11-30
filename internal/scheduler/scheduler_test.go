package scheduler_test

import (
	"context"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

type transaction struct {
	slave   byte
	address byte
	started time.Time
	reply   chan byte // 0 = success, 2 = exception, 255 = timeout
}

// gateConn exposes each outgoing ADU and lets the test release transactions
// independently. The real Modbus executor still encodes and decodes frames.
type gateConn struct {
	open      bool
	active    *transaction
	pending   []byte
	timeoutAt time.Time
	finished  chan time.Time
	started   chan *transaction
	openErr   func() error
	flushErr  func() error
}

func newConn() *gateConn {
	return &gateConn{started: make(chan *transaction, 300), finished: make(chan time.Time, 300)}
}

func (c *gateConn) Mode() transport.Mode { return transport.ModeTCP }
func (c *gateConn) Open(context.Context) error {
	if c.openErr != nil {
		if err := c.openErr(); err != nil {
			return err
		}
	}
	c.open = true
	return nil
}
func (c *gateConn) Close() error { c.open = false; return nil }
func (c *gateConn) IsOpen() bool { return c.open }
func (c *gateConn) FlushInput() error {
	c.timeoutAt = time.Time{}
	if c.flushErr != nil {
		return c.flushErr()
	}
	return nil
}

func (c *gateConn) Write(ctx context.Context, frame []byte, _ time.Duration) error {
	if c.active != nil {
		return errors.New("overlapping transactions")
	}
	tx := &transaction{slave: frame[6], address: frame[9], started: time.Now(), reply: make(chan byte, 1)}
	c.active = tx
	c.started <- tx
	select {
	case code := <-tx.reply:
		switch {
		case code == 255:
			c.timeoutAt, _ = ctx.Deadline()
			return nil
		case code == 254:
			c.active = nil
			return io.EOF
		case code != 0:
			c.pending = append(append([]byte{}, frame[:5]...), 3, frame[6], frame[7]|0x80, code)
		case frame[7] == byte(modbus.FCWriteSingleRegister):
			c.pending = append([]byte{}, frame...)
		default:
			c.pending = append(append([]byte{}, frame[:5]...), 5, frame[6], frame[7], 2, 0, 42)
		}
		return nil
	case <-ctx.Done():
		c.active = nil
		return ctx.Err()
	}
}

func (c *gateConn) Read(buf []byte, deadline time.Time) (int, error) {
	if !c.timeoutAt.IsZero() {
		time.Sleep(time.Until(deadline))
		if c.active != nil {
			c.active = nil
			c.finished <- time.Now()
		}
		return 0, os.ErrDeadlineExceeded
	}
	n := copy(buf, c.pending)
	c.pending = c.pending[n:]
	if len(c.pending) == 0 {
		c.finished <- time.Now()
		c.active = nil
	}
	return n, nil
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for scheduler")
		var zero T
		return zero
	}
}

func readRequest(slave byte, address uint16) modbus.Request {
	return modbus.Request{SlaveID: slave, Address: address, Function: modbus.FCReadHoldingRegisters, Quantity: 1}
}

func start(t *testing.T, configs ...scheduler.ChannelConfig) *scheduler.ChannelManager {
	t.Helper()
	m, err := scheduler.NewManager(context.Background(), configs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func submit(t *testing.T, m scheduler.Manager, req scheduler.SubmitRequest) <-chan modbus.TransactionResult {
	t.Helper()
	result := make(chan modbus.TransactionResult, 1)
	req.ResultCh = result
	if err := m.Submit(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	return result
}

func manual(channel string, address uint16) scheduler.SubmitRequest {
	return scheduler.SubmitRequest{ChannelID: channel, Request: readRequest(1, address), Kind: scheduler.JobManual, Priority: scheduler.PriorityManual}
}

func TestChannelsRunInParallelAndSerializeWithinChannel(t *testing.T) {
	a, b := newConn(), newConn()
	m := start(t, scheduler.ChannelConfig{ID: "a", Conn: a}, scheduler.ChannelConfig{ID: "b", Conn: b})
	first := submit(t, m, manual("a", 1))
	busy := await(t, a.started)
	second := submit(t, m, manual("a", 2))
	other := submit(t, m, manual("b", 3))

	// Channel b must complete while channel a's first request is still in flight.
	await(t, b.started).reply <- 0
	if err := await(t, other).Err; err != nil {
		t.Fatal(err)
	}
	select {
	case tx := <-a.started:
		t.Fatalf("address %d overlapped address 1", tx.address)
	case result := <-second:
		t.Fatalf("second transaction completed while first was blocked: %+v", result)
	default:
	}

	busy.reply <- 0
	if err := await(t, first).Err; err != nil {
		t.Fatal(err)
	}
	tx := await(t, a.started)
	if tx.address != 2 {
		t.Fatalf("second transaction address = %d, want 2", tx.address)
	}
	tx.reply <- 0
	if err := await(t, second).Err; err != nil {
		t.Fatal(err)
	}
}

func timingForTest() scheduler.Timing {
	timing := scheduler.DefaultTiming()
	timing.InterTxGap = 0
	timing.TransactionTimeout = 2 * time.Second
	return timing
}

func control(channel string, address uint16) scheduler.SubmitRequest {
	return scheduler.SubmitRequest{
		ChannelID: channel, Kind: scheduler.JobControl, Priority: scheduler.PriorityControl,
		Request: modbus.Request{SlaveID: 1, Address: address, Function: modbus.FCWriteSingleRegister, Data: []byte{0, 7}},
	}
}

func TestGapAppliesBetweenTransactionsAndCanBeCanceled(t *testing.T) {
	t.Run("minimum gap after exception", func(t *testing.T) {
		conn := newConn()
		timing := timingForTest()
		timing.InterTxGap = 25 * time.Millisecond
		m := start(t, scheduler.ChannelConfig{ID: "ch", Conn: conn, Timing: &timing})
		first := submit(t, m, manual("ch", 1))
		second := submit(t, m, manual("ch", 2))
		await(t, conn.started).reply <- 2
		end := await(t, conn.finished)
		if got := await(t, first).Status(); got != modbus.StatusException {
			t.Fatalf("first status = %s", got)
		}
		tx := await(t, conn.started)
		if gap := tx.started.Sub(end); gap < timing.InterTxGap {
			t.Fatalf("gap = %s, want at least %s", gap, timing.InterTxGap)
		}
		tx.reply <- 0
		if err := await(t, second).Err; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("shutdown with a queued control", func(t *testing.T) {
		conn := newConn()
		timing := timingForTest()
		timing.InterTxGap = 10 * time.Second
		m := start(t, scheduler.ChannelConfig{ID: "ch", Conn: conn, Timing: &timing})
		first := submit(t, m, manual("ch", 1))
		active := await(t, conn.started)
		queued := submit(t, m, control("ch", 2))
		active.reply <- 0
		if err := await(t, first).Err; err != nil {
			t.Fatal(err)
		}
		closed := make(chan struct{})
		go func() {
			m.Close()
			close(closed)
		}()
		await(t, closed)
		if err := await(t, queued).Err; !errors.Is(err, context.Canceled) {
			t.Fatalf("queued transaction result = %v", err)
		}
		if len(conn.started) != 0 {
			t.Fatal("queued control was sent during the gap")
		}
	})
}

func TestFullQueueAndPeriodicFairnessDuringContinuousControl(t *testing.T) {
	conn := newConn()
	timing := timingForTest()
	results := make(chan modbus.TransactionResult, 8)
	m := start(t, scheduler.ChannelConfig{ID: "ch", Conn: conn, Timing: &timing,
		Devices: []scheduler.DeviceConfig{{ID: "device", Tasks: []scheduler.TaskConfig{
			{ID: "normal", Request: readRequest(2, 99), Interval: time.Nanosecond, ResultCh: results},
			{ID: "event", Request: readRequest(2, 98), Enabled: true},
		}}},
	})
	first := submit(t, m, control("ch", 1))
	active := await(t, conn.started)
	for i := 0; i < 256; i++ {
		if err := m.Submit(context.Background(), control("ch", 2)); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if err := m.Submit(context.Background(), control("ch", 3)); !errors.Is(err, scheduler.ErrQueueFull) {
		t.Fatalf("overflow control: %v", err)
	}
	if err := m.TriggerTask(context.Background(), "device", "event"); !errors.Is(err, scheduler.ErrQueueFull) {
		t.Fatalf("overflow event: %v", err)
	}
	normal := scheduler.SubmitRequest{ChannelID: "ch", Kind: scheduler.JobPoll, Priority: scheduler.PriorityNormal, Request: readRequest(2, 97)}
	if err := m.Submit(context.Background(), normal); !errors.Is(err, scheduler.ErrQueueFull) {
		t.Fatalf("overflow normal: %v", err)
	}
	stats, _ := m.ChannelStats("ch")
	if stats.QueueDepth != 256 || stats.Dropped != 2 {
		t.Fatalf("full queue stats: %+v", stats)
	}
	if err := m.SetTaskEnabled("device", "normal", true); err != nil {
		t.Fatal(err)
	}
	active.reply <- 0
	if err := await(t, first).Err; err != nil {
		t.Fatal(err)
	}

	// Refill each control slot before releasing its transaction. With constant
	// pressure, every fourth job still belongs to the due ordinary task.
	for i, want := range []byte{2, 2, 99, 2, 2, 2, 99, 2, 2, 2, 99} {
		tx := await(t, conn.started)
		if tx.address != want {
			t.Fatalf("job %d address = %d, want %d", i+2, tx.address, want)
		}
		if want == 2 {
			if err := m.Submit(context.Background(), control("ch", 2)); err != nil {
				t.Fatal(err)
			}
		}
		tx.reply <- 0
		if want == 99 && await(t, results).Err != nil {
			t.Fatal("periodic poll failed")
		}
	}
}

func TestRetryOnlyReadsAndStopOnException(t *testing.T) {
	for _, tc := range []struct {
		name     string
		req      scheduler.SubmitRequest
		reply    byte
		attempts int
		status   modbus.TransactionStatus
	}{
		{"read retries", manual("ch", 1), 255, 3, modbus.StatusOK},
		{"read exception", manual("ch", 1), 2, 1, modbus.StatusException},
		{"no retry read", scheduler.SubmitRequest{ChannelID: "ch", Kind: scheduler.JobControl, Priority: scheduler.PriorityControl, Request: readRequest(1, 1), NoRetry: true}, 255, 1, modbus.StatusTimeout},
		{"control write", control("ch", 1), 255, 1, modbus.StatusTimeout},
		{"manual write", scheduler.SubmitRequest{ChannelID: "ch", Kind: scheduler.JobManual, Priority: scheduler.PriorityManual, Request: control("ch", 1).Request, NoRetry: true}, 255, 1, modbus.StatusTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := newConn()
			timing := timingForTest()
			timing.InterTxGap = 5 * time.Millisecond
			timing.ReadRetries = 2
			tc.req.Timeout = 60 * time.Millisecond
			m := start(t, scheduler.ChannelConfig{ID: "ch", Conn: conn, Timing: &timing})
			result := submit(t, m, tc.req)
			var end time.Time
			for i := 0; i < tc.attempts; i++ {
				tx := await(t, conn.started)
				if i > 0 && tx.started.Sub(end) < timing.InterTxGap {
					t.Fatalf("retry %d skipped inter-transaction gap", i)
				}
				reply := tc.reply
				if tc.attempts > 1 && i == tc.attempts-1 {
					reply = 0
				}
				tx.reply <- reply
				end = await(t, conn.finished)
			}
			if got := await(t, result).Status(); got != tc.status {
				t.Fatalf("status = %s, want %s", got, tc.status)
			}
			stats, _ := m.ChannelStats("ch")
			if stats.Transactions != uint64(tc.attempts) || stats.Retries != uint64(tc.attempts-1) {
				t.Fatalf("retry stats: %+v", stats)
			}
		})
	}
}

func TestDeviceHealthAndOfflineProbeCadence(t *testing.T) {
	conn := newConn()
	timing := timingForTest()
	timing.ReadRetries = 2
	timing.OfflineFailThreshold = 2
	timing.OfflineProbeInterval = 100 * time.Millisecond
	results := make(chan modbus.TransactionResult, 4)
	m := start(t, scheduler.ChannelConfig{ID: "ch", Conn: conn, Timing: &timing, Devices: []scheduler.DeviceConfig{
		{ID: "failing", Tasks: []scheduler.TaskConfig{
			{ID: "disabled", Request: readRequest(1, 9)},
			{ID: "heartbeat", Request: readRequest(1, 10), Enabled: true, Timeout: 35 * time.Millisecond, ResultCh: results},
			{ID: "conditional", Request: readRequest(1, 11), Interval: time.Hour},
		}},
		{ID: "healthy", Tasks: []scheduler.TaskConfig{
			{ID: "poll", Request: readRequest(2, 20), Interval: 12 * time.Millisecond, Enabled: true},
		}},
	}})
	assertHealth := func(want scheduler.HealthState, failures int) {
		t.Helper()
		if state, _ := m.DeviceHealth("failing"); state.State != want || state.ConsecutiveFailures != failures {
			t.Fatalf("device health = %+v, want %s with %d failures", state, want, failures)
		}
	}
	first := await(t, conn.started)
	if first.slave != 2 {
		t.Fatalf("unexpected first poll: %+v", first)
	}
	first.reply <- 0
	assertHealth(scheduler.Online, 0)
	runManual := func(reply byte) {
		t.Helper()
		req := manual("ch", 1)
		req.DeviceID, req.NoRetry, req.Timeout = "failing", true, 45*time.Millisecond
		result := submit(t, m, req)
		for {
			tx := await(t, conn.started)
			if tx.slave == 1 {
				tx.reply <- reply
				break
			}
			tx.reply <- 0
		}
		got := await(t, result).Status()
		if (reply == 255 && got != modbus.StatusTimeout) || (reply == 2 && got != modbus.StatusException) {
			t.Fatalf("unexpected manual status %q for reply %d", got, reply)
		}
	}
	runManual(255)
	assertHealth(scheduler.Degraded, 1)
	for range 3 {
		runManual(2)
		assertHealth(scheduler.Online, 0)
	}
	runManual(255)
	runManual(255)
	offlineSince := time.Now()
	assertHealth(scheduler.Offline, 2)
	if err := m.SetTaskEnabled("failing", "conditional", true); err != nil {
		t.Fatal(err)
	}
	if err := m.TriggerTask(context.Background(), "failing", "heartbeat"); !errors.Is(err, scheduler.ErrDeviceOffline) {
		t.Fatalf("offline event: %v", err)
	}

	waitForProbe := func(from time.Time) *transaction {
		t.Helper()
		healthy := 0
		for {
			tx := await(t, conn.started)
			if tx.slave == 2 {
				healthy++
				tx.reply <- 0
				continue
			}
			if tx.address != 10 || healthy == 0 {
				t.Fatalf("probe address = %d, healthy polls during backoff = %d", tx.address, healthy)
			}
			// The caller observes the offline transition just after it happens.
			if elapsed := tx.started.Sub(from); elapsed < timing.OfflineProbeInterval-5*time.Millisecond {
				t.Fatalf("probe started after %s, want %s", elapsed, timing.OfflineProbeInterval)
			}
			assertHealth(scheduler.Probing, 2)
			return tx
		}
	}

	waitForProbe(offlineSince).reply <- 255
	if got := await(t, results).Status(); got != modbus.StatusTimeout {
		t.Fatalf("failed probe status = %s", got)
	}
	offlineSince = time.Now()
	assertHealth(scheduler.Offline, 2)

	waitForProbe(offlineSince).reply <- 0
	if err := await(t, results).Err; err != nil {
		t.Fatal(err)
	}
	assertHealth(scheduler.Online, 0)
	for {
		tx := await(t, conn.started)
		tx.reply <- 0
		if tx.slave == 1 {
			if tx.address != 11 {
				t.Fatalf("resumed poll address = %d, want 11", tx.address)
			}
			break
		}
	}
}

func TestDisconnectedChannelBacksOffWithoutBlockingAnother(t *testing.T) {
	broken, healthy := newConn(), newConn()
	opens := make(chan time.Time, 300)
	var fail atomic.Bool
	broken.openErr = func() error {
		opens <- time.Now()
		if fail.Load() {
			return io.EOF
		}
		return nil
	}
	timing := timingForTest()
	timing.ReconnectBackoffMin = 20 * time.Millisecond
	timing.ReconnectBackoffMax = 40 * time.Millisecond
	m := start(t, scheduler.ChannelConfig{ID: "broken", Conn: broken, Timing: &timing},
		scheduler.ChannelConfig{ID: "healthy", Conn: healthy, Timing: &timing})
	await(t, opens)
	failed := submit(t, m, control("broken", 1))
	tx := await(t, broken.started)
	fail.Store(true)
	tx.reply <- 254
	if err := await(t, failed).Err; !errors.Is(err, io.EOF) {
		t.Fatalf("disconnect result = %v", err)
	}
	stats, _ := m.ChannelStats("broken")
	if stats.Connected {
		t.Fatal("channel reported connected after disconnect")
	}
	pending := submit(t, m, manual("broken", 2))
	first := await(t, opens)
	independent := submit(t, m, manual("healthy", 3))
	await(t, healthy.started).reply <- 0
	if err := await(t, independent).Err; err != nil {
		t.Fatal(err)
	}
	second := await(t, opens)
	if elapsed := second.Sub(first); elapsed < 40*time.Millisecond {
		t.Fatalf("second reconnect followed the first by %s", elapsed)
	}
	fail.Store(false)
	await(t, opens)
	await(t, broken.started).reply <- 0
	if err := await(t, pending).Err; err != nil {
		t.Fatal(err)
	}
	stats, _ = m.ChannelStats("broken")
	if !stats.Connected {
		t.Fatal("channel status did not recover")
	}
}

func TestDiagnosticsCountUnsentAttemptsWithoutTXFrames(t *testing.T) {
	conn := newConn()
	flushes := 0
	conn.flushErr = func() error {
		flushes++
		if flushes == 2 {
			return io.EOF
		}
		return nil
	}
	timing := timingForTest()
	timing.ReconnectBackoffMin = time.Millisecond
	ring := diagnostics.NewRingBuffer(0)
	m := start(t, scheduler.ChannelConfig{ID: "ch", Conn: conn, Timing: &timing, Diagnostics: ring})
	first := submit(t, m, control("ch", 1))
	await(t, conn.started).reply <- 0
	sent := await(t, first)
	if sent.Err != nil {
		t.Fatal(sent.Err)
	}
	var failed [2]time.Duration

	for i, failure := range []string{"flush", "write"} {
		result := submit(t, m, control("ch", 1))
		if failure == "write" {
			await(t, conn.started).reply <- 254
		}
		got := await(t, result)
		if !errors.Is(got.Err, io.EOF) || len(got.RawTX) == 0 || got.Duration <= 0 {
			t.Fatalf("%s failure: %+v", failure, got)
		}
		failed[i] = got.Duration
		if frames := ring.Query(diagnostics.Filter{}); len(frames) != 2 {
			t.Fatalf("%s failure produced diagnostic frames: %+v", failure, frames)
		}
		if failure == "flush" && len(conn.started) != 0 {
			t.Fatal("write was called after the flush failed")
		}
	}
	want := diagnostics.ChannelStats{
		Attempts: 3, Successes: 1, IOErrors: 2, SuccessRate: 1.0 / 3,
		MinDuration:     min(sent.Duration, failed[0], failed[1]),
		MaxDuration:     max(sent.Duration, failed[0], failed[1]),
		AverageDuration: (sent.Duration + failed[0] + failed[1]) / 3,
	}
	if got := ring.ChannelStats("ch"); got != want {
		t.Fatalf("diagnostic statistics for failed sends = %+v, want %+v", got, want)
	}
}

func TestDiagnosticsProgressWithUnreadResultsAndRetainedSnapshot(t *testing.T) {
	conn := newConn()
	timing := timingForTest()
	m := start(t, scheduler.ChannelConfig{ID: "ch", Conn: conn, Timing: &timing})
	ring, ok := m.Diagnostics("ch")
	if !ok {
		t.Fatal("channel has no default diagnostic history")
	}
	first := submit(t, m, control("ch", 1))
	await(t, conn.started).reply <- 0
	if err := await(t, first).Err; err != nil {
		t.Fatal(err)
	}
	// Retain the snapshot and leave the next job's result unread while the
	// worker finishes two more jobs.
	snapshot := ring.Query(diagnostics.Filter{})
	unread := control("ch", 2)
	unread.ResultCh = make(chan modbus.TransactionResult)
	if err := m.Submit(t.Context(), unread); err != nil {
		t.Fatal(err)
	}
	last := submit(t, m, control("ch", 3))
	for _, address := range []byte{2, 3} {
		tx := await(t, conn.started)
		if tx.address != address {
			t.Fatalf("sent address %d, want %d", tx.address, address)
		}
		tx.reply <- 0
	}
	if err := await(t, last).Err; err != nil {
		t.Fatal(err)
	}
	frames := ring.Query(diagnostics.Filter{})
	if len(snapshot) != 2 || len(frames) != 6 || snapshot[0] != frames[0] || snapshot[1] != frames[1] {
		t.Fatalf("held snapshot = %+v, latest frames = %+v", snapshot, frames)
	}
	if got := ring.ChannelStats("ch"); got.Attempts != 3 || got.Successes != 3 || got.SuccessRate != 1 {
		t.Fatalf("diagnostic stats with an unread job result: %+v", got)
	}
}
