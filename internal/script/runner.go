// Package script runs device automation in isolated Lua states.
package script

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/storage"
	lua "github.com/yuin/gopher-lua"
)

const (
	defaultTimeoutMS = 200
	maxTimeoutMS     = 2000
	minIntervalMS    = 500
	queueCapacity    = 32
	triggersPerSec   = 10
	logsPerSec       = 10
)

var (
	ErrUnknownScript = errors.New("unknown on_control script")
	ErrQueueFull     = errors.New("script queue full")
	ErrRateLimited   = errors.New("script trigger rate exceeded")
	ErrRecursive     = errors.New("recursive script trigger")
)

// PointReader is satisfied by the acquisition point store.
type PointReader interface {
	Get(deviceID, pointID string) (point.PointValue, bool)
}

// Runtime is satisfied by the acquisition runtime. TriggerTask only admits
// the event-priority job. SetScriptVirtualPoint must preserve its origin chain.
type Runtime interface {
	SubscribeRules(context.Context) ([]point.PointValue, <-chan event.PointBatchEvent)
	TriggerTask(ctx context.Context, deviceID, taskID string) error
	SetTaskEnabled(deviceID, taskID string, enabled bool) error
	SetScriptVirtualPoint(ctx context.Context, deviceID, pointID string, value any, origins []event.ScriptOrigin) error
}

// ControlExecutor admits through T12 and returns the execution ID without
// waiting for the sequence. The context limits admission.
type ControlExecutor interface {
	Execute(context.Context, control.ExecuteRequest) (control.Execution, error)
}

type Metrics struct {
	DroppedTotal uint64 `json:"script_dropped_total"`
}

type Runner struct {
	gate        sync.RWMutex
	db          *storage.Storage
	versions    map[string]string
	ctx         context.Context
	cancel      context.CancelFunc
	points      PointReader
	runtime     Runtime
	controls    ControlExecutor
	logger      *slog.Logger
	workers     map[event.ScriptOrigin]*worker
	watchers    map[reference][]*worker
	conditional map[reference]bool
	runs        sync.WaitGroup
	dropped     atomic.Uint64
}

type reference struct {
	device string
	id     string
}

type worker struct {
	now          func() time.Time
	plans        []plan
	initialized  bool
	initializing bool
	qualities    map[string]any
	pending      *pendingControl
	runner       *Runner
	id           event.ScriptOrigin
	mode         string
	timeout      time.Duration
	interval     time.Duration
	lua          *lua.LState
	chunk        *lua.LFunction
	state        map[string]any
	origins      []event.ScriptOrigin // Owned by the Lua worker during invocation.
	logger       *slog.Logger

	queue      chan invocation
	dropNotice chan error
	mu         sync.Mutex
	trigger    tokenBucket
	log        tokenBucket
}

// invocation carries one queued run. A nil reply channel makes the run
// fire-and-forget; an explicit on_control invocation waits for its result.
type invocation struct {
	origins []event.ScriptOrigin
	params  map[string]any
	reply   chan error
}

type tokenBucket struct {
	tokens float64
	last   time.Time
}

func (b *tokenBucket) take(now time.Time, rate float64) bool {
	if b.last.IsZero() {
		b.tokens = rate
	} else {
		b.tokens = min(rate, b.tokens+now.Sub(b.last).Seconds()*rate)
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// NewRunner starts enabled scripts from a validated bundle. Template scripts
// are instantiated on each enabled device on an enabled channel. Scripts
// without a trigger are reserved for other consumers of the script source.
// A nil control executor makes control.execute return an availability error.
func NewRunner(ctx context.Context, bundle *config.Bundle, points PointReader, runtime Runtime, controls ControlExecutor, logger *slog.Logger, stores ...*storage.Storage) (*Runner, error) {
	r, err := prepare(ctx, bundle, points, runtime, controls, logger, stores...)
	if err == nil {
		r.start()
	}
	return r, err
}

func prepare(ctx context.Context, bundle *config.Bundle, points PointReader, runtime Runtime, controls ControlExecutor, logger *slog.Logger, stores ...*storage.Storage) (*Runner, error) {
	if bundle == nil || points == nil || runtime == nil {
		return nil, errors.New("script runner requires a bundle, point reader and acquisition runtime")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &Runner{
		ctx: ctx, cancel: cancel, points: points, runtime: runtime, controls: controls, logger: logger,
		workers: make(map[event.ScriptOrigin]*worker), watchers: make(map[reference][]*worker),
		conditional: make(map[reference]bool),
	}
	if len(stores) > 0 {
		r.db = stores[0]
	}
	r.versions = map[string]string{}

	if err := r.loadBundle(bundle); err != nil {
		cancel()
		for _, w := range r.workers {
			w.lua.Close()
		}
		return nil, err
	}
	return r, nil
}
func (r *Runner) start() {
	if len(r.watchers) > 0 {
		initial, batches := r.runtime.SubscribeRules(r.ctx)
		r.runs.Add(1)
		go r.watch(initial, batches)
	}
	for _, w := range r.workers {
		r.runs.Add(1)
		go w.run()
		if w.interval > 0 {
			r.runs.Add(1)
			go w.tick()
		}
	}
}

func (r *Runner) loadBundle(bundle *config.Bundle) error {
	type templateKey struct{ id, version string }
	templates := make(map[templateKey]config.DeviceTemplate, len(bundle.Templates))
	for _, template := range bundle.Templates {
		templates[templateKey{template.ID, template.Version}] = template
	}
	channels := make(map[string]bool, len(bundle.Channels))
	for _, channel := range bundle.Channels {
		channels[channel.ID] = channel.Enabled
	}
	if err := r.addScripts("", bundle.Scripts); err != nil {
		return err
	}
	for _, device := range bundle.Devices {
		if !device.Enabled || !channels[device.ChannelID] {
			continue
		}
		t := templates[templateKey{device.TemplateID, device.TemplateVersion}]
		for _, task := range t.Tasks {
			if task.Mode == "conditional" {
				r.conditional[reference{device.ID, task.ID}] = true
			}
		}
		r.versions[device.ID] = device.PackageVersion
		if err := r.addScripts(device.ID, t.Scripts); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runner) addScripts(deviceID string, scripts []config.Script) error {
	for _, source := range scripts {
		if !source.Enabled || source.Trigger == nil {
			continue
		}
		id := event.ScriptOrigin{DeviceID: deviceID, ScriptID: source.ID}
		if err := r.addScript(id, source); err != nil {
			return fmt.Errorf("script %q (device scope %q): %w", source.ID, deviceID, err)
		}
	}
	return nil
}

func (r *Runner) addScript(id event.ScriptOrigin, source config.Script) error {
	if id.ScriptID == "" || r.workers[id] != nil {
		return errors.New("empty or duplicate script ID")
	}
	if source.TimeoutMS < 0 || source.TimeoutMS > maxTimeoutMS {
		return fmt.Errorf("timeout_ms must be between 0 and %d", maxTimeoutMS)
	}
	timeoutMS := source.TimeoutMS
	if timeoutMS == 0 {
		timeoutMS = defaultTimeoutMS
	}
	t := source.Trigger
	var interval time.Duration
	refs := make(map[reference]struct{})
	switch t.Mode {
	case "on_point_change":
		if len(t.Points) == 0 {
			return errors.New("on_point_change requires watched points")
		}
		for _, name := range t.Points {
			ref, err := resolveReference(id.DeviceID, name)
			if err != nil {
				return err
			}
			refs[ref] = struct{}{}
		}
	case "on_interval":
		const maxMillis = (1<<63 - 1) / int64(time.Millisecond)
		if t.IntervalMS < minIntervalMS || int64(t.IntervalMS) > maxMillis {
			return fmt.Errorf("interval_ms must be at least %d and fit in a duration", minIntervalMS)
		}
		interval = time.Duration(t.IntervalMS) * time.Millisecond
	case "on_control":
	default:
		return fmt.Errorf("unknown trigger mode %q", t.Mode)
	}

	proto, err := compile(source.Source, id.ScriptID)
	if err != nil {
		return err
	}
	l, chunk, err := newSandbox(proto)
	if err != nil {
		return err
	}
	w := &worker{
		runner: r, id: id, mode: t.Mode, timeout: time.Duration(timeoutMS) * time.Millisecond,
		interval: interval, lua: l, chunk: chunk, state: make(map[string]any),
		logger: r.logger.With("script_id", id.ScriptID, "device_scope", id.DeviceID),
		queue:  make(chan invocation, queueCapacity), dropNotice: make(chan error, 1),
	}
	w.bindAPI()
	if err := l.DoString(historyLibrary); err != nil {
		l.Close()
		return err
	}
	r.workers[id] = w
	for ref := range refs {
		r.watchers[ref] = append(r.watchers[ref], w)
	}
	return nil
}

func resolveReference(device, name string) (reference, error) {
	if d, id, qualified := strings.Cut(name, "."); qualified {
		device, name = d, id
	}
	if device == "" || name == "" || strings.Contains(name, ".") {
		return reference{}, errors.New("expected a device-qualified reference or a local ID in device scope")
	}
	return reference{device, name}, nil
}

// TriggerControl asynchronously schedules an on_control script. Use an empty
// deviceID to address a global script.
func (r *Runner) TriggerControl(deviceID, scriptID string) error {
	w := r.workers[event.ScriptOrigin{DeviceID: deviceID, ScriptID: scriptID}]
	if w == nil || w.mode != "on_control" {
		return ErrUnknownScript
	}
	return w.enqueue(nil, nil, nil)
}

// InvokeControl runs an on_control script and waits for its result. The
// parameters are exposed to the script as its vararg table. The call is
// serialized with every other trigger of the same script instance.
func (r *Runner) InvokeControl(ctx context.Context, deviceID, scriptID string, params map[string]any) error {
	w := r.workers[event.ScriptOrigin{DeviceID: deviceID, ScriptID: scriptID}]
	if w == nil || w.mode != "on_control" {
		return ErrUnknownScript
	}
	reply := make(chan error, 1)
	if err := w.enqueue(nil, cloneParams(params), reply); err != nil {
		return err
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		return r.ctx.Err()
	}
}

func cloneParams(params map[string]any) map[string]any {
	if params == nil {
		return nil
	}
	return cloneData(params).(map[string]any)
}

func cloneData(value any) any {
	switch v := value.(type) {
	case map[string]any:
		copied := make(map[string]any, len(v))
		for key, item := range v {
			copied[key] = cloneData(item)
		}
		return copied
	case []any:
		copied := make([]any, len(v))
		for i, item := range v {
			copied[i] = cloneData(item)
		}
		return copied
	default:
		return value
	}
}

func (r *Runner) Metrics() Metrics {
	return Metrics{DroppedTotal: r.dropped.Load()}
}

// Close cancels active invocations and waits for the workers to close.
func (r *Runner) Close() {
	r.cancel()
	r.runs.Wait()
}

func (r *Runner) watch(initial []point.PointValue, batches <-chan event.PointBatchEvent) {
	defer r.runs.Done()
	latest := make(map[reference]point.PointValue, len(r.watchers))
	for _, value := range initial {
		ref := reference{value.DeviceID, value.PointID}
		if len(r.watchers[ref]) != 0 {
			latest[ref] = value
		}
	}
	pending := make(map[*worker]struct{})
	for r.ctx.Err() == nil {
		select {
		case <-r.ctx.Done():
			return
		case batch, open := <-batches:
			if !open {
				return
			}
			for _, value := range batch.Values {
				ref := reference{value.DeviceID, value.PointID}
				watchers := r.watchers[ref]
				if len(watchers) == 0 {
					continue
				}
				before, known := latest[ref]
				latest[ref] = value
				if !known || before.Quality != value.Quality || !reflect.DeepEqual(before.EngValue, value.EngValue) {
					for _, w := range watchers {
						pending[w] = struct{}{}
					}
				}
			}
			for w := range pending {
				_ = w.enqueue(batch.ScriptOrigins, nil, nil)
			}
			clear(pending)
		}
	}
}

func (w *worker) enqueue(origins []event.ScriptOrigin, params map[string]any, reply chan error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.runner.ctx.Err(); err != nil {
		return err
	}
	switch {
	case slices.Contains(origins, w.id):
		return w.drop(ErrRecursive)
	case len(w.queue) == cap(w.queue):
		return w.drop(ErrQueueFull)
	case !w.trigger.take(time.Now(), triggersPerSec):
		return w.drop(ErrRateLimited)
	default:
		w.queue <- invocation{origins: origins, params: params, reply: reply}
		return nil
	}
}

func (w *worker) drop(err error) error {
	w.runner.dropped.Add(1)
	select {
	case w.dropNotice <- err:
	default:
	}
	return err
}

func (w *worker) tick() {
	defer w.runner.runs.Done()
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()
	for {
		select {
		case <-w.runner.ctx.Done():
			return
		case <-ticker.C:
			_ = w.enqueue(nil, nil, nil)
		}
	}
}

func (w *worker) run() {
	defer w.runner.runs.Done()
	defer func() {
		w.lua.Close()
		w.lua, w.chunk, w.state = nil, nil, nil
	}()
	var nextWarning time.Time
	for w.runner.ctx.Err() == nil {
		select {
		case <-w.runner.ctx.Done():
			return
		case err := <-w.dropNotice:
			if now := time.Now(); !now.Before(nextWarning) {
				w.logger.Warn("script trigger dropped", "error", err)
				nextWarning = now.Add(time.Second)
			}
		case inv := <-w.queue:
			w.runner.gate.RLock()
			err := w.runner.ctx.Err()
			if err == nil {
				err = w.invoke(inv.origins, inv.params)
			}
			w.runner.gate.RUnlock()
			if inv.reply != nil {
				inv.reply <- err
			}
		}
	}
}

func (w *worker) invoke(origins []event.ScriptOrigin, params map[string]any) error {
	w.origins = append(slices.Clone(origins), w.id)
	defer func() { w.origins = nil; w.pending = nil }()
	var err error
	if len(w.plans) == 0 {
		w.initializing = !w.initialized
		err = w.resume(w.chunk, params)
		w.initializing = false
		if err != nil {
			w.plans = nil
		} else {
			w.initialized = true
		}
	}
	if err == nil && len(w.plans) > 0 {
		now := time.Now()
		if w.now != nil {
			now = w.now()
		}
		err = w.runPlans(now)
	}
	if err != nil && w.runner.ctx.Err() == nil {
		w.logger.Warn("script execution failed", "error", err)
	}
	return err
}
