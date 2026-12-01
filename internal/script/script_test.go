package script

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

type scriptWrite struct {
	device, id string
	value      any
	origins    []event.ScriptOrigin
}

type scriptFixture struct {
	changes chan event.PointBatchEvent
	writes  chan scriptWrite
	tasks   chan [2]string
	enables chan [3]any
	execs   chan control.ExecuteRequest
}

func newScriptFixture() *scriptFixture {
	return &scriptFixture{
		changes: make(chan event.PointBatchEvent, 16), writes: make(chan scriptWrite, 16),
		tasks: make(chan [2]string, 2), enables: make(chan [3]any, 2), execs: make(chan control.ExecuteRequest, 2),
	}
}

func (f *scriptFixture) SubscribeRules(context.Context) ([]point.PointValue, <-chan event.PointBatchEvent) {
	return nil, f.changes
}

func (f *scriptFixture) TriggerTask(_ context.Context, device, task string) error {
	f.tasks <- [2]string{device, task}
	return nil
}

func (f *scriptFixture) SetTaskEnabled(device, task string, enabled bool) error {
	f.enables <- [3]any{device, task, enabled}
	return nil
}

func (f *scriptFixture) SetScriptVirtualPoint(ctx context.Context, device, id string, value any, origins []event.ScriptOrigin) error {
	if id != "virtual" {
		return errors.New("writes require a virtual point")
	}
	select {
	case f.writes <- scriptWrite{device, id, value, origins}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case f.changes <- event.PointBatchEvent{ScriptOrigins: origins, Values: []point.PointValue{
		{DeviceID: device, PointID: id, EngValue: value, Quality: point.QualityGood},
	}}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *scriptFixture) Get(device, id string) (point.PointValue, bool) {
	when := time.Unix(1, 0).UTC()
	return point.PointValue{EngValue: 8, RawValue: 80, Quality: point.QualityGood, SampledAt: when,
		LastGoodValue: 8, LastGoodAt: when}, device == "meter" && id == "physical"
}

func (f *scriptFixture) Execute(_ context.Context, req control.ExecuteRequest) (control.Execution, error) {
	f.execs <- req
	return control.Execution{ExecID: "accepted-exec"}, nil
}

func startScript(t *testing.T, f *scriptFixture, logger *slog.Logger, sources ...config.Script) *Runner {
	t.Helper()
	bundle := &config.Bundle{
		Channels: []config.Channel{{ID: "tcp", Enabled: true}},
		Devices:  []config.DeviceInstance{{ID: "meter", Enabled: true, ChannelID: "tcp", TemplateID: "fixture", TemplateVersion: "1"}},
		Templates: []config.DeviceTemplate{{ID: "fixture", Version: "1", Scripts: sources,
			Tasks: []config.Task{{ID: "fast", Mode: "conditional"}}}},
	}
	r, err := NewRunner(t.Context(), bundle, f, f, f, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func receiveScript[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(3 * time.Second):
		t.Fatal("script did not produce the expected result")
		var zero T
		return zero
	}
}

func TestLuaSandboxAndStandardAPI(t *testing.T) {
	f := newScriptFixture()
	r := startScript(t, f, nil, config.Script{ID: "check", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"}, Source: `
		assert(io == nil and os == nil and package == nil and debug == nil)
		assert(dofile == nil and loadfile == nil and load == nil and loadstring == nil and require == nil)
		assert(string.upper("ok") == "OK" and table.concat({1, 2}, ",") == "1,2")
		assert(math.abs(-4) == 4 and bit32.band(7, 2) == 2)
		assert(not pcall(string.rep, "xy", 9000))
		assert(not pcall(function() return string.rep("x", 9000) .. string.rep("y", 9000) end))
		local function recurse() return 1 + recurse() end
		local ok, err = pcall(recurse)
		assert(not ok and string.sub(err, -14) == "stack overflow", err)
		local p = point.get("physical")
		assert(p.value == 8 and p.raw == 80 and p.quality == "good" and p.last_good_value == 8)
		assert(p.sampled_at == p.last_good_at and point.get("meter.no_point") == nil)
		local ok, err = point.set("meter.physical", 42)
		assert(not ok and err)
		local count = state.get("count") or 0
		if count == 0 then
		  for i = 1, 255 do assert(state.set("key" .. i, i)) end
		  assert(state.set("count", 0))
		end
		assert(state.get("key255") == 255)
		assert(not state.set("overflow", 1))
		assert(state.set("key1", string.rep("x", 4096)))
		assert(not state.set("key1", string.rep("x", 4097)))
		assert(task.enable("fast", false))
		assert(task.trigger("sample", "meter"))
		local exec, err = control.execute("relay", {value = 9}, {idempotency_key = "same"})
		assert(exec == "accepted-exec" and err == nil)
		assert(state.set("count", count + 1))
		log.info("checked", {count = count + 1})
		assert(point.set("virtual", count + 1))
	`})
	for i := 1; i <= 2; i++ {
		if err := r.TriggerControl("meter", "check"); err != nil {
			t.Fatal(err)
		}
		if task := receiveScript(t, f.tasks); task != [2]string{"meter", "sample"} {
			t.Fatalf("task trigger = %v", task)
		}
		if enabled := receiveScript(t, f.enables); enabled != [3]any{"meter", "fast", false} {
			t.Fatalf("task enable = %v", enabled)
		}
		exec := receiveScript(t, f.execs)
		if exec.DeviceID != "meter" || exec.ControlTemplateID != "relay" || exec.Source != "lua:check" ||
			exec.IdempotencyKey != "same" || exec.Params["value"] != float64(9) {
			t.Fatalf("control request = %+v", exec)
		}
		write := receiveScript(t, f.writes)
		if write.device != "meter" || write.id != "virtual" || write.value != float64(i) {
			t.Fatalf("write %d = %+v", i, write)
		}
	}
}

type scriptLog chan string

func (w scriptLog) Write(b []byte) (int, error) {
	select {
	case w <- string(b):
	default:
	}
	return len(b), nil
}

func TestLuaDefaultDeadlineAndIndependentWorkers(t *testing.T) {
	f := newScriptFixture()
	logs := make(scriptLog, 10)
	r := startScript(t, f, slog.New(slog.NewTextHandler(logs, nil)),
		config.Script{ID: "loop", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"},
			Source: `log.info("loop started"); while true do end`},
		config.Script{ID: "quick", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"},
			Source: `assert(point.set("virtual", 7))`},
	)
	w := r.workers[event.ScriptOrigin{DeviceID: "meter", ScriptID: "loop"}]
	if w.timeout != 200*time.Millisecond {
		t.Fatalf("default script deadline = %s", w.timeout)
	}
	if err := r.TriggerControl("meter", "loop"); err != nil {
		t.Fatal(err)
	}
	if line := receiveScript(t, logs); !strings.Contains(line, "loop started") {
		t.Fatal(line)
	}
	start := time.Now()
	if err := r.TriggerControl("meter", "quick"); err != nil {
		t.Fatal(err)
	}
	if write := receiveScript(t, f.writes); write.value != float64(7) {
		t.Fatalf("independent worker did not execute: %+v", write)
	}
	if line := receiveScript(t, logs); !strings.Contains(line, "script execution failed") ||
		!strings.Contains(line, context.DeadlineExceeded.Error()) {
		t.Fatal(line)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("200ms VM timeout took %s including scheduling", elapsed)
	}

	// Timeout is per invocation, and does not leave the worker hung.
	if err := r.TriggerControl("meter", "loop"); err != nil {
		t.Fatal(err)
	}
	if line := receiveScript(t, logs); !strings.Contains(line, "loop started") {
		t.Fatal(line)
	}
}

func TestLuaRecursionBlockedOnPointEvent(t *testing.T) {
	f := newScriptFixture()
	logs := make(scriptLog, 10)
	r := startScript(t, f, slog.New(slog.NewTextHandler(logs, nil)), config.Script{
		ID: "feedback", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_point_change", Points: []string{"virtual"}},
		Source: `local n = (state.get("n") or 0) + 1; assert(state.set("n", n)); assert(point.set("virtual", n))`,
	})
	f.changes <- event.PointBatchEvent{Values: []point.PointValue{
		{DeviceID: "meter", PointID: "virtual", EngValue: float64(0), Quality: point.QualityGood},
	}}
	wantOrigin := event.ScriptOrigin{DeviceID: "meter", ScriptID: "feedback"}
	if first := receiveScript(t, f.writes); first.value != float64(1) ||
		len(first.origins) != 1 || first.origins[0] != wantOrigin {
		t.Fatalf("virtual update was not tagged with its origin: %+v", first)
	}
	if warning := receiveScript(t, logs); !strings.Contains(warning, ErrRecursive.Error()) || r.Metrics().DroppedTotal != 1 {
		t.Fatalf("recursive update did not count as one drop: %s, %+v", warning, r.Metrics())
	}
	select {
	case second := <-f.writes:
		t.Fatalf("recursive update was executed: %+v", second)
	default:
	}
}

func TestLuaQueueAndTriggerRateLimits(t *testing.T) {
	runner := &Runner{ctx: t.Context()}
	w := &worker{runner: runner, queue: make(chan invocation, queueCapacity), dropNotice: make(chan error, 1)}
	if cap(w.queue) != 32 {
		t.Fatalf("queue capacity = %d", cap(w.queue))
	}
	if triggersPerSec != 10 {
		t.Fatalf("trigger rate = %v/s", triggersPerSec)
	}
	// Keep the bucket empty at a fixed logical instant to test refill, then
	// supply precisely one token per submit to fill the queue without sleeps.
	var bucket tokenBucket
	now := time.Now()
	for i := 0; i < 10; i++ {
		if !bucket.take(now, triggersPerSec) {
			t.Fatalf("initial trigger %d rejected", i)
		}
	}
	if bucket.take(now, triggersPerSec) || bucket.take(now.Add(99*time.Millisecond), triggersPerSec) ||
		!bucket.take(now.Add(100*time.Millisecond), triggersPerSec) {
		t.Fatal("trigger bucket did not refill at 10/s")
	}
	w.trigger = tokenBucket{last: time.Now()}
	if err := w.enqueue(nil, nil, nil); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("empty bucket returned %v", err)
	}
	for i := 0; i < cap(w.queue); i++ {
		w.trigger = tokenBucket{tokens: 1, last: time.Now()}
		if err := w.enqueue(nil, nil, nil); err != nil {
			t.Fatalf("queue entry %d: %v", i, err)
		}
	}
	if err := w.enqueue(nil, nil, nil); !errors.Is(err, ErrQueueFull) || runner.Metrics().DroppedTotal != 2 {
		t.Fatalf("full queue returned %v, metrics %+v", err, runner.Metrics())
	}
}
