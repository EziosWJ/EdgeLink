package forward

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testBundle(targets ...config.ForwardTarget) *config.Bundle {
	return &config.Bundle{
		SchemaVersion: 1,
		System:        config.System{NodeID: "gw-test"},
		Channels: []config.Channel{{
			ID: "ch_test", Name: "test", Enabled: true, Mode: "tcp",
			Network: &config.Network{Host: "127.0.0.1", Port: 1502},
		}},
		Templates: []config.DeviceTemplate{{
			ID: "tpl_test", Version: "1.0.0", Name: "test",
			Tasks: []config.Task{{
				ID: "task_fast", Name: "fast", Mode: "periodic", IntervalMS: 1000,
				FunctionCode: 3, StartAddress: 0, Quantity: 2, Enabled: true,
			}},
			Points: []config.Point{
				{ID: "pt_a", Name: "A", TaskID: "task_fast", Address: 0, DataType: "uint16"},
				{ID: "pt_b", Name: "B", TaskID: "task_fast", Address: 1, DataType: "uint16"},
			},
		}},
		Devices: []config.DeviceInstance{{
			ID: "dev_1", Name: "meter", Enabled: true, ChannelID: "ch_test",
			SlaveID: 1, TemplateID: "tpl_test", TemplateVersion: "1.0.0",
		}},
		ForwardTargets: targets,
	}
}

func testTarget(id string, mutate func(*config.ForwardTarget)) config.ForwardTarget {
	target := config.ForwardTarget{
		ID: id, Name: id, Enabled: true, Type: "fake",
		Trigger: config.ForwardTrigger{Mode: "on_change"},
		Points:  []string{"dev_1.pt_a", "dev_1.pt_b"},
		Format:  "json_default",
		Queue: config.ForwardQueue{
			BatchSize: 50, RetryMinMS: 2, RetryMaxMS: 20, MaxPayloadBytes: 65536,
		},
	}
	if mutate != nil {
		mutate(&target)
	}
	return target
}

type fakeBehavior struct {
	fail      bool
	permanent bool
	sendErr   error
}

type fakeRegistry struct {
	mu       sync.Mutex
	behavior map[string]fakeBehavior
	adapters map[string]*fakeAdapter
}

func newFakeRegistry() *fakeRegistry {
	return &fakeRegistry{behavior: make(map[string]fakeBehavior), adapters: make(map[string]*fakeAdapter)}
}

func (r *fakeRegistry) setBehavior(id string, behavior fakeBehavior) {
	r.mu.Lock()
	r.behavior[id] = behavior
	r.mu.Unlock()
}

func (r *fakeRegistry) factory(target config.ForwardTarget) (Adapter, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	behavior := r.behavior[target.ID]
	adapter := &fakeAdapter{
		fail: behavior.fail, permanent: behavior.permanent, sendErr: behavior.sendErr,
		handlerCh: make(chan ControlHandler, 1),
	}
	r.adapters[target.ID] = adapter
	return adapter, nil
}

func (r *fakeRegistry) get(t *testing.T, id string) *fakeAdapter {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	adapter := r.adapters[id]
	if adapter == nil {
		t.Fatalf("no fake adapter registered for target %q", id)
	}
	return adapter
}

type fakeAdapter struct {
	mu        sync.Mutex
	fail      bool
	permanent bool
	sendErr   error
	attempts  []string
	sent      []Message
	closed    bool
	handler   ControlHandler
	handlerCh chan ControlHandler
}

func (a *fakeAdapter) Send(ctx context.Context, msg Message) error {
	a.mu.Lock()
	a.attempts = append(a.attempts, msg.MsgID)
	fail, permanent, sendErr := a.fail, a.permanent, a.sendErr
	if fail {
		a.mu.Unlock()
		err := sendErr
		if err == nil {
			err = errors.New("fake transport unavailable")
		}
		if permanent {
			return Permanent(err)
		}
		return err
	}
	a.sent = append(a.sent, Message{
		MsgID: msg.MsgID, Payload: bytes.Clone(msg.Payload), CreatedAt: msg.CreatedAt,
	})
	a.mu.Unlock()
	return nil
}

func (a *fakeAdapter) Close() error {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
	return nil
}

func (a *fakeAdapter) ReceiveControl(ctx context.Context, handler ControlHandler) error {
	a.mu.Lock()
	a.handler = handler
	a.mu.Unlock()
	select {
	case a.handlerCh <- handler:
	default:
	}
	<-ctx.Done()
	return nil
}

func (a *fakeAdapter) setFail(fail bool) {
	a.mu.Lock()
	a.fail = fail
	a.mu.Unlock()
}

func (a *fakeAdapter) attemptCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.attempts)
}

func (a *fakeAdapter) sentMessages() []Message {
	a.mu.Lock()
	defer a.mu.Unlock()
	messages := make([]Message, len(a.sent))
	for i, message := range a.sent {
		messages[i] = Message{MsgID: message.MsgID, Payload: bytes.Clone(message.Payload), CreatedAt: message.CreatedAt}
	}
	return messages
}

func (a *fakeAdapter) waitHandler(t *testing.T, timeout time.Duration) ControlHandler {
	t.Helper()
	select {
	case handler := <-a.handlerCh:
		return handler
	case <-time.After(timeout):
		t.Fatal("control handler was not registered by the worker")
		return nil
	}
}

type fakeExecutor struct {
	mu        sync.Mutex
	requests  []control.ExecuteRequest
	execution control.Execution
	err       error
}

func (f *fakeExecutor) Execute(ctx context.Context, request control.ExecuteRequest) (control.Execution, error) {
	f.mu.Lock()
	f.requests = append(f.requests, request)
	f.mu.Unlock()
	return f.execution, f.err
}

func (f *fakeExecutor) lastRequest(t *testing.T) control.ExecuteRequest {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		t.Fatal("control executor was not called")
	}
	return f.requests[len(f.requests)-1]
}

type prefixTransformer struct {
	mu       sync.Mutex
	calls    int
	scriptID string
	err      error
	output   []byte
}

func (t *prefixTransformer) Transform(ctx context.Context, scriptID string, payload []byte) ([]byte, error) {
	t.mu.Lock()
	t.calls++
	t.scriptID = scriptID
	err, output := t.err, t.output
	t.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if output != nil {
		return bytes.Clone(output), nil
	}
	return append([]byte("X:"), payload...), nil
}

func (t *prefixTransformer) stats() (int, string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.calls, t.scriptID
}

func waitFor(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func targetStatsOf(stats Stats, id string) (TargetStats, bool) {
	for _, target := range stats.Targets {
		if target.TargetID == id {
			return target, true
		}
	}
	return TargetStats{}, false
}

func newTestManager(t *testing.T, targets []config.ForwardTarget, setup func(*fakeRegistry, *Options)) (*Manager, *fakeRegistry, *storage.Storage, *event.Bus) {
	t.Helper()
	store, err := storage.OpenPath(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	bundle := testBundle(targets...)
	points, err := point.NewStore(bundle)
	if err != nil {
		store.Close()
		t.Fatal(err)
	}
	bus := event.NewBus(quietLogger())
	t.Cleanup(func() {
		bus.Close()
		if err := store.Close(); err != nil {
			t.Errorf("close storage: %v", err)
		}
	})
	registry := newFakeRegistry()
	opts := Options{
		Bundle: bundle, Storage: store, Bus: bus, Store: points,
		Logger: quietLogger(), AdapterFactory: registry.factory,
	}
	if setup != nil {
		setup(registry, &opts)
	}
	manager, err := NewManager(context.Background(), opts)
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	t.Cleanup(manager.Close)
	return manager, registry, store, bus
}

func goodValue(pointID string, value any, sampledAt time.Time) point.PointValue {
	return point.PointValue{
		DeviceID: "dev_1", PointID: pointID, EngValue: value,
		Quality: point.QualityGood, SampledAt: sampledAt,
	}
}

func TestBacklogReplaysInFIFOAndClearsQueue(t *testing.T) {
	target := testTarget("fwd_fifo", func(target *config.ForwardTarget) {
		target.Queue.BatchSize = 100
	})
	manager, registry, store, _ := newTestManager(t, []config.ForwardTarget{target},
		func(registry *fakeRegistry, _ *Options) {
			registry.setBehavior("fwd_fifo", fakeBehavior{fail: true})
		})
	ctx := context.Background()
	for i := 0; i < 1000; i++ {
		if _, err := store.EnqueueForward(ctx, "fwd_fifo", fmt.Sprintf("msg-%04d", i),
			[]byte(fmt.Sprintf(`{"seq":%d}`, i)), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	adapter := registry.get(t, "fwd_fifo")
	waitFor(t, 5*time.Second, "the first failed delivery attempt", func() bool {
		return adapter.attemptCount() > 0
	})
	if backlog, err := store.ForwardBacklog(ctx); err != nil || backlog != 1000 {
		t.Fatalf("backlog while the adapter is down = %d, %v, want 1000", backlog, err)
	}

	adapter.setFail(false)
	waitFor(t, 60*time.Second, "the queue to drain after recovery", func() bool {
		backlog, err := store.ForwardBacklog(ctx)
		if err != nil || backlog != 0 {
			return false
		}
		stats := manager.Stats()
		targetStats, ok := targetStatsOf(stats, "fwd_fifo")
		return ok && targetStats.Sent == 1000
	})

	sent := adapter.sentMessages()
	if len(sent) != 1000 {
		t.Fatalf("delivered %d messages, want 1000", len(sent))
	}
	for i, message := range sent {
		if want := fmt.Sprintf("msg-%04d", i); message.MsgID != want {
			t.Fatalf("message %d msg_id = %q, want %q (FIFO violated)", i, message.MsgID, want)
		}
		if want := fmt.Sprintf(`{"seq":%d}`, i); string(message.Payload) != want {
			t.Fatalf("message %d payload = %q, want %q", i, message.Payload, want)
		}
	}
	stats := manager.Stats()
	if stats.Backlog != 0 {
		t.Fatalf("manager backlog = %d, want 0", stats.Backlog)
	}
	targetStats, ok := targetStatsOf(stats, "fwd_fifo")
	if !ok || targetStats.Backlog != 0 || targetStats.Sent != 1000 {
		t.Fatalf("target stats = %+v, want zero backlog and 1000 sent", targetStats)
	}
}

func TestFailedTargetDoesNotBlockPeerOrProducer(t *testing.T) {
	targetA := testTarget("fwd_a", nil)
	targetB := testTarget("fwd_b", nil)
	manager, registry, store, bus := newTestManager(t, []config.ForwardTarget{targetA, targetB},
		func(registry *fakeRegistry, _ *Options) {
			registry.setBehavior("fwd_a", fakeBehavior{fail: true})
		})
	ctx := context.Background()
	for i := 0; i < 100; i++ {
		if _, err := store.EnqueueForward(ctx, "fwd_a", fmt.Sprintf("a-%03d", i),
			[]byte(`{"queued":true}`), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	bus.Publish(event.PointBatchEvent{
		SampledAt: now,
		Values:    []point.PointValue{goodValue("pt_a", uint16(1), now)},
	})
	adapterA := registry.get(t, "fwd_a")
	adapterB := registry.get(t, "fwd_b")
	waitFor(t, 10*time.Second, "the healthy target to receive a produced payload", func() bool {
		return len(adapterB.sentMessages()) >= 1
	})
	waitFor(t, 5*time.Second, "the failing target to attempt delivery", func() bool {
		return adapterA.attemptCount() > 0
	})
	waitFor(t, 10*time.Second, "the healthy target queue to drain", func() bool {
		backlog, err := store.ForwardTargetBacklog(ctx, "fwd_b")
		return err == nil && backlog == 0
	})
	backlogA, err := store.ForwardTargetBacklog(ctx, "fwd_a")
	if err != nil {
		t.Fatal(err)
	}
	if backlogA < 100 {
		t.Fatalf("failing target backlog = %d, want at least the 100 enqueued rows", backlogA)
	}
	if sentA := adapterA.sentMessages(); len(sentA) != 0 {
		t.Fatalf("failing target delivered %d messages", len(sentA))
	}
	waitFor(t, 10*time.Second, "isolated target stats", func() bool {
		stats := manager.Stats()
		a, okA := targetStatsOf(stats, "fwd_a")
		b, okB := targetStatsOf(stats, "fwd_b")
		return okA && okB && a.Backlog >= 100 && b.Backlog == 0 && b.Sent >= 1 && a.Dropped == 0
	})
}

func TestJSONDefaultPayloadShape(t *testing.T) {
	target := testTarget("fwd_json", nil)
	_, registry, _, bus := newTestManager(t, []config.ForwardTarget{target}, nil)
	adapter := registry.get(t, "fwd_json")
	sampledAt := time.Now().UTC().Truncate(time.Millisecond)
	bus.Publish(event.PointBatchEvent{
		SampledAt: sampledAt,
		Values: []point.PointValue{
			goodValue("pt_a", 220.5, sampledAt),
			goodValue("pt_b", int64(42), sampledAt),
		},
	})
	waitFor(t, 10*time.Second, "one JSON payload", func() bool {
		return len(adapter.sentMessages()) >= 1
	})
	message := adapter.sentMessages()[0]
	if message.MsgID == "" || message.CreatedAt.IsZero() {
		t.Fatalf("message metadata = %+v", message)
	}
	var envelope struct {
		MsgID  string `json:"msg_id"`
		NodeID string `json:"node_id"`
		TSMS   int64  `json:"ts_ms"`
		Points []struct {
			DeviceID  string      `json:"device_id"`
			PointID   string      `json:"point_id"`
			Value     json.Number `json:"value"`
			ValueStr  *string     `json:"value_str"`
			Quality   string      `json:"quality"`
			SampledAt int64       `json:"sampled_at"`
		} `json:"points"`
	}
	decoder := json.NewDecoder(bytes.NewReader(message.Payload))
	decoder.UseNumber()
	if err := decoder.Decode(&envelope); err != nil {
		t.Fatalf("decode payload %q: %v", message.Payload, err)
	}
	if envelope.MsgID != message.MsgID {
		t.Fatalf("payload msg_id = %q, message msg_id = %q", envelope.MsgID, message.MsgID)
	}
	if envelope.NodeID != "gw-test" {
		t.Fatalf("node_id = %q, want gw-test", envelope.NodeID)
	}
	if envelope.TSMS <= 0 {
		t.Fatalf("ts_ms = %d, want a Unix millisecond timestamp", envelope.TSMS)
	}
	if len(envelope.Points) != 2 {
		t.Fatalf("points = %d, want 2", len(envelope.Points))
	}
	first, second := envelope.Points[0], envelope.Points[1]
	if first.PointID != "pt_a" || second.PointID != "pt_b" {
		t.Fatalf("point order = %q,%q, want pt_a,pt_b", first.PointID, second.PointID)
	}
	if first.DeviceID != "dev_1" || first.Quality != "good" {
		t.Fatalf("pt_a device/quality = %q/%q", first.DeviceID, first.Quality)
	}
	if first.Value.String() != "220.5" || first.ValueStr == nil || *first.ValueStr != "220.5" {
		t.Fatalf("pt_a value/value_str = %v/%v, want 220.5", first.Value, first.ValueStr)
	}
	if first.SampledAt != sampledAt.UnixMilli() {
		t.Fatalf("pt_a sampled_at = %d, want %d", first.SampledAt, sampledAt.UnixMilli())
	}
	if second.Value.String() != "42" || second.ValueStr == nil || *second.ValueStr != "42" {
		t.Fatalf("pt_b value/value_str = %v/%v, want 42", second.Value, second.ValueStr)
	}
}

func TestOversizePayloadIsDroppedAndNeverEnqueued(t *testing.T) {
	target := testTarget("fwd_oversize", func(target *config.ForwardTarget) {
		target.Queue.MaxPayloadBytes = 32
	})
	manager, registry, store, bus := newTestManager(t, []config.ForwardTarget{target}, nil)
	now := time.Now()
	bus.Publish(event.PointBatchEvent{
		SampledAt: now,
		Values: []point.PointValue{
			goodValue("pt_a", uint16(1), now),
			goodValue("pt_b", uint16(2), now),
		},
	})
	waitFor(t, 5*time.Second, "an oversized payload drop", func() bool {
		targetStats, ok := targetStatsOf(manager.Stats(), "fwd_oversize")
		return ok && targetStats.Dropped >= 1
	})
	if sent := registry.get(t, "fwd_oversize").sentMessages(); len(sent) != 0 {
		t.Fatalf("oversized payload was delivered %d times", len(sent))
	}
	if backlog, err := store.ForwardBacklog(context.Background()); err != nil || backlog != 0 {
		t.Fatalf("backlog = %d, %v, want 0 (oversized payload must not be enqueued)", backlog, err)
	}
}

func TestTransformerReplacesPayload(t *testing.T) {
	transformer := &prefixTransformer{}
	target := testTarget("fwd_transform", func(target *config.ForwardTarget) {
		target.TransformScriptID = "scr_test"
	})
	_, registry, _, bus := newTestManager(t, []config.ForwardTarget{target},
		func(_ *fakeRegistry, opts *Options) {
			opts.Transformer = transformer
		})
	now := time.Now()
	bus.Publish(event.PointBatchEvent{
		SampledAt: now,
		Values:    []point.PointValue{goodValue("pt_a", 1.25, now)},
	})
	adapter := registry.get(t, "fwd_transform")
	waitFor(t, 10*time.Second, "a transformed payload", func() bool {
		return len(adapter.sentMessages()) >= 1
	})
	message := adapter.sentMessages()[0]
	if !bytes.HasPrefix(message.Payload, []byte("X:")) {
		t.Fatalf("payload was not transformed: %q", message.Payload)
	}
	if message.MsgID == "" {
		t.Fatal("transformed message lost its stable msg_id")
	}
	calls, scriptID := transformer.stats()
	if calls == 0 || scriptID != "scr_test" {
		t.Fatalf("transform calls = %d script = %q, want at least 1 call for scr_test", calls, scriptID)
	}
}

func TestDownlinkControlReachesExecutorAndReturnsAck(t *testing.T) {
	executor := &fakeExecutor{execution: control.Execution{
		ExecID: "exec-1", Status: control.StatusAccepted,
	}}
	target := testTarget("fwd_ctrl", nil)
	_, registry, _, _ := newTestManager(t, []config.ForwardTarget{target},
		func(_ *fakeRegistry, opts *Options) {
			opts.Controls = executor
		})
	handler := registry.get(t, "fwd_ctrl").waitHandler(t, 5*time.Second)
	raw := []byte(`{"device_id":"dev_1","control_template_id":"ctrl_test",` +
		`"params":{"target_state":1,"big":9007199254740993},"idempotency_key":"idem-1"}`)
	ackPayload, err := handler(context.Background(), raw)
	if err != nil {
		t.Fatalf("control handler returned error: %v", err)
	}
	request := executor.lastRequest(t)
	if request.Source != "forward:fwd_ctrl" {
		t.Fatalf("source = %q, want forward:fwd_ctrl", request.Source)
	}
	if request.DeviceID != "dev_1" || request.ControlTemplateID != "ctrl_test" {
		t.Fatalf("request = %+v", request)
	}
	if request.IdempotencyKey != "idem-1" {
		t.Fatalf("idempotency key = %q", request.IdempotencyKey)
	}
	for name, want := range map[string]string{"target_state": "1", "big": "9007199254740993"} {
		number, ok := request.Params[name].(json.Number)
		if !ok || number.String() != want {
			t.Fatalf("param %q = %#v, want json.Number(%q)", name, request.Params[name], want)
		}
	}
	var ack struct {
		TargetID     string `json:"target_id"`
		ExecID       string `json:"exec_id"`
		Status       string `json:"status"`
		ErrorCode    string `json:"error_code"`
		ErrorMessage string `json:"error_message"`
		TSMS         int64  `json:"ts_ms"`
	}
	if err := json.Unmarshal(ackPayload, &ack); err != nil {
		t.Fatalf("decode ack %q: %v", ackPayload, err)
	}
	if ack.TargetID != "fwd_ctrl" || ack.ExecID != "exec-1" || ack.Status != "accepted" {
		t.Fatalf("ack = %+v", ack)
	}
	if ack.ErrorCode != "" || ack.ErrorMessage != "" || ack.TSMS <= 0 {
		t.Fatalf("ack error fields = %+v", ack)
	}
}

func TestDownlinkControlErrorsProduceAcks(t *testing.T) {
	target := testTarget("fwd_ctrl_err", nil)
	_, registry, _, _ := newTestManager(t, []config.ForwardTarget{target}, nil)
	handler := registry.get(t, "fwd_ctrl_err").waitHandler(t, 5*time.Second)

	var ack struct {
		Status       string `json:"status"`
		ErrorCode    string `json:"error_code"`
		ErrorMessage string `json:"error_message"`
		TSMS         int64  `json:"ts_ms"`
	}
	decode := func(payload []byte) {
		t.Helper()
		if err := json.Unmarshal(payload, &ack); err != nil {
			t.Fatalf("decode ack %q: %v", payload, err)
		}
		if ack.TSMS <= 0 {
			t.Fatalf("ack has no timestamp: %+v", ack)
		}
	}

	payload, err := handler(context.Background(), []byte("not json"))
	if err != nil {
		t.Fatalf("invalid frame returned error instead of ack: %v", err)
	}
	decode(payload)
	if ack.Status != "rejected" || ack.ErrorCode != "InvalidControl" {
		t.Fatalf("invalid frame ack = %+v", ack)
	}

	payload, err = handler(context.Background(),
		[]byte(`{"device_id":"dev_1","control_template_id":"ctrl_test"}`))
	if err != nil {
		t.Fatalf("missing control engine returned error instead of ack: %v", err)
	}
	decode(payload)
	if ack.Status != "rejected" || ack.ErrorCode != "ControlsUnavailable" {
		t.Fatalf("missing engine ack = %+v", ack)
	}

	executor := &fakeExecutor{
		execution: control.Execution{
			ExecID: "exec-2", Status: control.StatusFailed,
			ErrorCode: "PreconditionFailed", ErrorMessage: "voltage too high",
		},
		err: errors.New("precondition failed"),
	}
	_, registry2, _, _ := newTestManager(t, []config.ForwardTarget{target},
		func(_ *fakeRegistry, opts *Options) {
			opts.Controls = executor
		})
	handler = registry2.get(t, "fwd_ctrl_err").waitHandler(t, 5*time.Second)
	payload, err = handler(context.Background(),
		[]byte(`{"device_id":"dev_1","control_template_id":"ctrl_test","params":{}}`))
	if err != nil {
		t.Fatalf("executor error returned handler error: %v", err)
	}
	decode(payload)
	if ack.Status != "failed" || ack.ErrorCode != "PreconditionFailed" || ack.ErrorMessage != "voltage too high" {
		t.Fatalf("executor error ack = %+v", ack)
	}
}

func TestNewManagerValidation(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*config.ForwardTarget)
	}{
		{name: "unknown type", mutate: func(target *config.ForwardTarget) { target.Type = "unknown" }},
		{name: "unsupported format", mutate: func(target *config.ForwardTarget) { target.Format = "xml" }},
		{name: "negative max items", mutate: func(target *config.ForwardTarget) { target.Queue.MaxItems = -1 }},
		{name: "negative retry", mutate: func(target *config.ForwardTarget) { target.Queue.RetryMinMS = -1 }},
		{name: "unknown trigger", mutate: func(target *config.ForwardTarget) { target.Trigger.Mode = "whenever" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store, err := storage.OpenPath(filepath.Join(t.TempDir(), "test.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			bundle := testBundle(testTarget("fwd_bad", test.mutate))
			points, err := point.NewStore(bundle)
			if err != nil {
				t.Fatal(err)
			}
			bus := event.NewBus(quietLogger())
			defer bus.Close()
			if _, err := NewManager(context.Background(), Options{
				Bundle: bundle, Storage: store, Bus: bus, Store: points, Logger: quietLogger(),
			}); err == nil {
				t.Fatal("NewManager accepted an invalid target")
			}
		})
	}
}

func TestNewAdapterRejectsUnknownType(t *testing.T) {
	if _, err := NewAdapter(config.ForwardTarget{ID: "fwd_x", Type: "not_registered"}); err == nil {
		t.Fatal("NewAdapter accepted an unregistered target type")
	}
}

func TestRegisterAdapterBuildsRegisteredKind(t *testing.T) {
	const kind = "test_registry_adapter"
	RegisterAdapter(kind, func(target config.ForwardTarget) (Adapter, error) {
		return &fakeAdapter{handlerCh: make(chan ControlHandler, 1)}, nil
	})
	adapter, err := NewAdapter(config.ForwardTarget{ID: "fwd_registered", Type: kind})
	if err != nil {
		t.Fatalf("NewAdapter for registered kind: %v", err)
	}
	if adapter == nil {
		t.Fatal("NewAdapter returned a nil adapter for a registered kind")
	}
	if err := adapter.Close(); err != nil {
		t.Fatalf("close adapter: %v", err)
	}
}
