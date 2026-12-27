// Package app assembles and owns the EdgeLink runtime.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/forward"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/opcua"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/rule"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/script"
	"github.com/EziosWJ/EdgeLink/internal/slave"
	"github.com/EziosWJ/EdgeLink/internal/storage"
	"github.com/EziosWJ/EdgeLink/internal/transport"
	"go.bug.st/serial"
)

const staleScanInterval = 100 * time.Millisecond

// Option customizes runtime assembly.
type Option func(*options)

type options struct {
	storage *storage.Storage
}

// WithStorage enables persistent history, control audit, faults and quota
// enforcement. The caller keeps ownership of the storage and must close it
// after Runtime.Close.
func WithStorage(persistence *storage.Storage) Option {
	return func(o *options) { o.storage = persistence }
}

type Runtime struct {
	Store       *point.Store
	Bus         *event.Bus
	Scheduler   *scheduler.ChannelManager
	Diagnostics *diagnostics.RingBuffer
	Controls    *control.Engine
	Scripts     *script.Group
	Forward     *forward.Manager
	Slave       *slave.Server
	RTU         *slave.RTU
	UA          *opcua.Service

	Storage   *storage.Storage
	History   *storage.HistoryWriter
	Retention *storage.Retention
	DiskGuard *storage.DiskGuard
	Capture   *diagnostics.CaptureManager

	// Serialize commits with publication, including scans and virtual values
	// computed from points collected on different channels.
	updates   sync.Mutex
	applyMu   sync.Mutex
	bundle    atomic.Pointer[config.Bundle]
	lifetime  context.Context
	logger    *slog.Logger
	cancel    context.CancelFunc
	done      chan struct{}
	stopRules context.CancelFunc
	rulesDone chan struct{}
	bg        sync.WaitGroup

	faultMu      sync.Mutex
	lostChannels map[string]struct{}
}

// NewRuntime validates the bundle and starts acquisition and automation.
// The scheduler performs connection and reconnection asynchronously.
func NewRuntime(ctx context.Context, bundle *config.Bundle, logger *slog.Logger, opts ...Option) (_ *Runtime, err error) {
	if bundle == nil {
		return nil, errors.New("runtime requires a config bundle")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if logger == nil {
		logger = slog.Default()
	}
	var settings options
	for _, opt := range opts {
		if opt != nil {
			opt(&settings)
		}
	}
	var invalid []error
	for _, issue := range bundle.Validate() {
		if issue.Severity == "error" {
			invalid = append(invalid, fmt.Errorf("%s (%s): %s", issue.Path, issue.Code, issue.Message))
		} else {
			logger.Warn("runtime configuration warning", "path", issue.Path, "code", issue.Code, "message", issue.Message)
		}
	}
	if err := errors.Join(invalid...); err != nil {
		return nil, err
	}
	store, err := point.NewStore(bundle)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(ctx)
	r := &Runtime{
		Store:        store,
		Bus:          event.NewBus(logger),
		Diagnostics:  diagnostics.NewRingBuffer(bundle.System.DiagRingCapacity),
		Storage:      settings.storage,
		logger:       logger,
		cancel:       cancel,
		done:         make(chan struct{}),
		lostChannels: make(map[string]struct{}),
	}
	r.bundle.Store(bundle)
	defer func() {
		if err != nil {
			cancel()
			r.shutdown()
		}
	}()

	// The supervisor cancels each component in dependency order.
	lifetime := context.WithoutCancel(ctx)
	r.lifetime = lifetime
	r.Scheduler, err = scheduler.PrepareManager(lifetime, r.expandChannels(bundle))
	if err != nil {
		return nil, fmt.Errorf("prepare scheduler: %w", err)
	}
	var audit control.AuditStore = control.NewMemoryAuditStore()
	if settings.storage != nil {
		audit = storage.NewAuditStore(settings.storage)
	}
	r.Controls, err = control.NewEngine(lifetime, bundle, r.Scheduler, store, audit)
	if err != nil {
		return nil, fmt.Errorf("initialize controls: %w", err)
	}
	if err := r.replaceRules(bundle); err != nil {
		return nil, fmt.Errorf("initialize rules: %w", err)
	}
	if err := r.replaceScripts(bundle); err != nil {
		return nil, fmt.Errorf("initialize scripts: %w", err)
	}
	if err := r.startForward(bundle); err != nil {
		return nil, fmt.Errorf("initialize forwarding: %w", err)
	}
	if err := r.startServices(bundle, allServices); err != nil {
		return nil, fmt.Errorf("initialize forwarding services: %w", err)
	}
	if settings.storage != nil {
		// History uses the uncanceled lifetime so shutdown can stop acquisition
		// before draining the final batches.
		r.History, err = storage.NewHistoryWriter(lifetime, bundle, settings.storage, r.Bus, logger)
		if err != nil {
			return nil, fmt.Errorf("initialize history: %w", err)
		}
		r.Retention = storage.NewRetention(settings.storage, bundle, logger)
		r.DiskGuard = storage.NewDiskGuard(settings.storage, settings.storage.Dir(), nil, r.Retention, logger)
		r.Capture = diagnostics.NewCaptureManager(settings.storage.Dir(), r.Diagnostics)
		r.bg.Add(2)
		go func() {
			defer r.bg.Done()
			r.Retention.Run(ctx)
		}()
		go func() {
			defer r.bg.Done()
			r.DiskGuard.Run(ctx)
		}()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.Scheduler.Start()
	go r.run(ctx)
	return r, nil
}

func (r *Runtime) submitRuleControl(ctx context.Context, request rule.ControlRequest) error {
	params := make(map[string]any, len(request.Params))
	for name, value := range request.Params {
		params[name] = value
	}
	_, err := r.Controls.Execute(ctx, control.ExecuteRequest{
		Source: "rule:" + request.RuleID, DeviceID: request.DeviceID,
		ControlTemplateID: request.TemplateID, Params: params,
	})
	return err
}

// SubscribeRules pairs a point snapshot with the ordered rule stream. Every
// subsequent runtime commit is published after the snapshot is captured.
func (r *Runtime) SubscribeRules(ctx context.Context) ([]point.PointValue, <-chan event.PointBatchEvent) {
	r.updates.Lock()
	defer r.updates.Unlock()
	return r.Store.Snapshot(), r.Bus.SubscribeRules(ctx)
}

// SetTaskEnabled changes scheduling and publishes the paused points on disable.
func (r *Runtime) SetTaskEnabled(deviceID, taskID string, enabled bool) error {
	r.updates.Lock()
	defer r.updates.Unlock()
	if err := r.Scheduler.SetTaskEnabled(deviceID, taskID, enabled); err != nil {
		return err
	}
	if enabled {
		return nil
	}
	now := time.Now()
	r.Bus.Publish(event.PointBatchEvent{
		DeviceID: deviceID, TaskID: taskID, SampledAt: now,
		Values: r.Store.PauseTask(deviceID, taskID, now),
	})
	return nil
}

func (r *Runtime) TriggerTask(ctx context.Context, deviceID, taskID string) error {
	return r.Scheduler.TriggerTask(ctx, deviceID, taskID)
}

// SetVirtualPoint publishes the virtual point and any derived values together.
func (r *Runtime) SetVirtualPoint(deviceID, pointID string, value any) error {
	return r.SetScriptVirtualPoint(context.Background(), deviceID, pointID, value, nil)
}

// SetScriptVirtualPoint commits a virtual write and publishes its script
// ancestry along with all derived changes.
func (r *Runtime) SetScriptVirtualPoint(ctx context.Context, deviceID, pointID string, value any, origins []event.ScriptOrigin) error {
	r.updates.Lock()
	if err := ctx.Err(); err != nil {
		r.updates.Unlock()
		return err
	}
	now := time.Now()
	values, err := r.Store.SetVirtualPoint(deviceID, pointID, value, now)
	if err != nil {
		r.updates.Unlock()
		return err
	}
	r.Bus.Publish(event.PointBatchEvent{DeviceID: deviceID, SampledAt: now, Values: values, ScriptOrigins: origins})
	r.updates.Unlock()
	// A rule or script write is the explicit trigger for on_event history.
	if r.History != nil && len(values) != 0 {
		r.History.RecordEvent(values)
	}
	return nil
}

// Close stops automation and control before acquisition and the event bus.
// Canceling the parent context starts the same shutdown.
func (r *Runtime) Close() {
	r.cancel()
	<-r.done
}

func (r *Runtime) run(ctx context.Context) {
	defer close(r.done)
	defer r.shutdown()
	ticker := time.NewTicker(staleScanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.updates.Lock()
			now := time.Now()
			r.Bus.Publish(event.PointBatchEvent{SampledAt: now, Values: r.Store.ScanStale(now)})
			r.updates.Unlock()
		}
	}
}

// CurrentBundle returns the bundle currently serving the runtime.
func (r *Runtime) CurrentBundle() *config.Bundle {
	return r.bundle.Load()
}

func (r *Runtime) replaceRules(bundle *config.Bundle) error {
	engine, err := rule.NewEngine(bundle, r, r.submitRuleControl, r.logger)
	if err != nil {
		return err
	}
	r.stopRulesEngine()
	ctx, cancel := context.WithCancel(r.lifetime)
	initial, batches := r.SubscribeRules(ctx)
	done := make(chan struct{})
	r.stopRules, r.rulesDone = cancel, done
	go func() {
		defer close(done)
		engine.Run(ctx, initial, batches)
	}()
	return nil
}

func (r *Runtime) stopRulesEngine() {
	if r.stopRules == nil {
		return
	}
	r.stopRules()
	<-r.rulesDone
	r.stopRules, r.rulesDone = nil, nil
}

func (r *Runtime) replaceScripts(bundle *config.Bundle) error {
	group := script.NewGroup(r.lifetime, r.Store, r, r.Controls, r.logger, r.Storage)
	finish, err := group.Stage(r.lifetime, bundle)
	if err != nil {
		return err
	}
	finish(true)
	r.Scripts = group
	r.Controls.SetScriptInvoker(group)
	return nil
}

func (r *Runtime) stopScripts() {
	if r.Scripts == nil {
		return
	}
	r.Scripts.Close()
	r.Scripts = nil
}

// startForward starts one worker per enabled forwarding target. Forwarding
// requires persistent storage so that a target outage cannot lose samples.
func (r *Runtime) startForward(bundle *config.Bundle) error {
	if !hasEnabledForwardTargets(bundle) {
		return nil
	}
	transform, err := r.buildTransformer(bundle)
	if err != nil {
		return err
	}
	manager, err := forward.NewManager(r.lifetime, forward.Options{
		Bundle: bundle, Storage: r.Storage, Bus: r.Bus, Store: r.Store,
		Controls: r.Controls, Transformer: transform, Logger: r.logger,
	})
	if err != nil {
		return err
	}
	r.Forward = manager
	return nil
}

func (r *Runtime) buildTransformer(bundle *config.Bundle) (*script.TransformEngine, error) {
	if r.Storage == nil {
		return nil, errors.New("forwarding requires persistent storage")
	}
	transform, err := script.NewTransformEngine(bundle)
	if err != nil {
		return nil, err
	}
	for _, target := range bundle.ForwardTargets {
		if target.Enabled && target.TransformScriptID != "" && !transform.Has(target.TransformScriptID) {
			return nil, fmt.Errorf("forward target %q references unknown transform script %q",
				target.ID, target.TransformScriptID)
		}
	}
	return transform, nil
}

func hasEnabledForwardTargets(bundle *config.Bundle) bool {
	for _, target := range bundle.ForwardTargets {
		if target.Enabled {
			return true
		}
	}
	return false
}

func (r *Runtime) stopForward() {
	if r.Forward == nil {
		return
	}
	r.Forward.Close()
	r.Forward = nil
}

func (r *Runtime) startSlave(bundle *config.Bundle) error {
	if !bundle.ModbusSlave.Enabled {
		return nil
	}
	server, err := slave.NewServer(slave.Options{
		Bundle: bundle, Store: r.Store, Controls: r.Controls, Logger: r.logger,
	})
	if err != nil {
		return err
	}
	if err := server.Start(r.lifetime); err != nil {
		return err
	}
	r.Slave = server
	return nil
}

func (r *Runtime) stopSlave() {
	if r.Slave == nil {
		return
	}
	if err := r.Slave.Close(); err != nil {
		r.logger.Warn("close modbus slave", "error", err)
	}
	r.Slave = nil
}

// Backlog reports the current forwarding queue depth for metrics.
func (r *Runtime) Backlog() int64 {
	if r.Forward == nil {
		return 0
	}
	return r.Forward.Stats().Backlog
}

// Evicted reports the process-lifetime forwarding queue evictions.
func (r *Runtime) Evicted() uint64 {
	if r.Forward == nil {
		return 0
	}
	return r.Forward.Stats().Evicted
}

func (r *Runtime) shutdown() {
	// Serialize with a publication that may still be applying channels.
	r.applyMu.Lock()
	defer r.applyMu.Unlock()
	r.stopServices(allServices)
	r.stopForward()
	r.stopRulesEngine()
	r.stopScripts()
	if r.Controls != nil {
		r.Controls.Close()
	}
	if r.Scheduler != nil {
		r.Scheduler.Close()
	}
	if r.History != nil {
		r.History.Close()
	}
	if r.Capture != nil {
		_ = r.Capture.Close()
	}
	r.bg.Wait()
	r.Bus.Close()
}

func (r *Runtime) applyTask(result scheduler.TaskResult) {
	if result.CommunicationLost {
		return // The communication-loss batch already represents this failure.
	}
	r.updates.Lock()
	if !result.Current() {
		r.updates.Unlock()
		return
	}
	values := r.Store.ApplyTask(result.DeviceID, result.TaskID, result.Result, result.SampledAt)
	r.Bus.Publish(event.PointBatchEvent{
		ChannelID: result.ChannelID, DeviceID: result.DeviceID, TaskID: result.TaskID,
		SampledAt: result.SampledAt, Values: values,
	})
	r.updates.Unlock()
	if result.Result.Err == nil {
		r.resolveChannelFault(result.ChannelID, result.SampledAt)
	}
}

// resolveChannelFault closes a channel disconnect recorded earlier. The
// in-memory set keeps the common successful path free of fault-table writes.
func (r *Runtime) resolveChannelFault(channelID string, at time.Time) {
	if r.Storage == nil || channelID == "" {
		return
	}
	r.faultMu.Lock()
	_, lost := r.lostChannels[channelID]
	delete(r.lostChannels, channelID)
	r.faultMu.Unlock()
	if !lost {
		return
	}
	if at.IsZero() {
		at = time.Now()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := r.Storage.ResolveOpenFaults(ctx, "channel", channelID, at); err != nil {
		r.logger.Warn("resolve channel fault failed", "channel_id", channelID, "error", err)
		return
	}
	if _, err := r.Storage.RecordFault(ctx, storage.FaultEvent{
		TSMS: at.UnixMilli(), EntityType: "channel", EntityID: channelID,
		EventType: "recovered", Severity: "info", Message: "channel connection restored", ResolvedAt: &at,
	}); err != nil {
		r.logger.Warn("record channel recovery failed", "channel_id", channelID, "error", err)
	}
}

func (r *Runtime) applyCommunicationLoss(loss scheduler.CommunicationLoss) {
	r.updates.Lock()
	values := r.Store.MarkCommunicationLoss(loss.ChannelID, loss.DeviceID)
	r.Bus.Publish(event.PointBatchEvent{
		ChannelID: loss.ChannelID, DeviceID: loss.DeviceID,
		SampledAt: loss.At, Values: values,
	})
	r.updates.Unlock()
	r.recordCommunicationFault(loss)
}

func (r *Runtime) applyDeviceRecovery(recovery scheduler.DeviceRecovery) {
	if r.Storage == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	at := recovery.At
	if at.IsZero() {
		at = time.Now()
	}
	if _, err := r.Storage.ResolveOpenFaults(ctx, "device", recovery.DeviceID, at); err != nil {
		r.logger.Warn("resolve device fault failed", "device_id", recovery.DeviceID, "error", err)
		return
	}
	if _, err := r.Storage.RecordFault(ctx, storage.FaultEvent{
		TSMS: at.UnixMilli(), EntityType: "device", EntityID: recovery.DeviceID,
		EventType: "recovered", Severity: "info",
		Message: "device recovered on channel " + recovery.ChannelID, ResolvedAt: &at,
	}); err != nil {
		r.logger.Warn("record device recovery failed", "device_id", recovery.DeviceID, "error", err)
	}
}

func (r *Runtime) recordCommunicationFault(loss scheduler.CommunicationLoss) {
	if r.Storage == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	at := loss.At
	if at.IsZero() {
		at = time.Now()
	}
	event := storage.FaultEvent{TSMS: at.UnixMilli(), Severity: "warn"}
	if loss.DeviceID != "" {
		event.EntityType, event.EntityID, event.EventType = "device", loss.DeviceID, "offline"
		event.Message = "device stopped responding on channel " + loss.ChannelID
	} else {
		event.EntityType, event.EntityID, event.EventType = "channel", loss.ChannelID, "disconnected"
		event.Message = "channel connection lost"
		r.faultMu.Lock()
		r.lostChannels[loss.ChannelID] = struct{}{}
		r.faultMu.Unlock()
	}
	if _, err := r.Storage.RecordFault(ctx, event); err != nil {
		r.logger.Warn("record communication fault failed", "entity_id", event.EntityID, "error", err)
	}
}

type templateKey struct{ id, version string }

func (r *Runtime) expandChannels(bundle *config.Bundle) []scheduler.ChannelConfig {
	templates := make(map[templateKey]config.DeviceTemplate, len(bundle.Templates))
	for _, t := range bundle.Templates {
		templates[templateKey{t.ID, t.Version}] = t
	}
	devices := make(map[string][]scheduler.DeviceConfig)
	enabled := make(map[string]bool, len(bundle.Channels))
	for _, channel := range bundle.Channels {
		enabled[channel.ID] = channel.Enabled
	}
	for _, device := range bundle.Devices {
		if device.Enabled && enabled[device.ChannelID] {
			template := templates[templateKey{device.TemplateID, device.TemplateVersion}]
			devices[device.ChannelID] = append(devices[device.ChannelID], expandDevice(device, template))
		}
	}
	var channels []scheduler.ChannelConfig
	for _, channel := range bundle.Channels {
		if channel.Enabled {
			timing := expandTiming(channel.Timing)
			channels = append(channels, scheduler.ChannelConfig{
				ID: channel.ID, Conn: channelConn(channel), Timing: &timing,
				Devices: devices[channel.ID], Diagnostics: r.Diagnostics, OnTaskResult: r.applyTask,
				OnCommunicationLoss: r.applyCommunicationLoss, OnDeviceRecovered: r.applyDeviceRecovery,
			})
		}
	}
	return channels
}

func expandDevice(device config.DeviceInstance, template config.DeviceTemplate) scheduler.DeviceConfig {
	expanded := scheduler.DeviceConfig{ID: device.ID, Tasks: make([]scheduler.TaskConfig, 0, len(template.Tasks))}
	for _, task := range template.Tasks {
		interval := task.IntervalMS
		if device.Overrides != nil {
			if override, ok := device.Overrides.TaskIntervalsMS[task.ID]; ok {
				interval = override
			}
		}
		if task.Mode == "event" {
			interval = 0
		}
		expanded.Tasks = append(expanded.Tasks, scheduler.TaskConfig{
			ID: task.ID, Interval: milliseconds(interval), Enabled: task.Enabled && task.Mode != "conditional",
			Request: modbus.Request{
				SlaveID: uint8(device.SlaveID), Function: modbus.FunctionCode(task.FunctionCode),
				Address: uint16(task.StartAddress), Quantity: uint16(task.Quantity),
			},
		})
	}
	return expanded
}

func expandTiming(t config.Timing) scheduler.Timing {
	timing := scheduler.DefaultTiming()
	if t.InterTxGapMS != nil {
		timing.InterTxGap = milliseconds(*t.InterTxGapMS)
	}
	if t.ReadRetries != nil {
		timing.ReadRetries = *t.ReadRetries
	}
	if t.ReadTimeoutMS != 0 {
		timing.TransactionTimeout = milliseconds(t.ReadTimeoutMS)
	}
	if t.OfflineFailThreshold != 0 {
		timing.OfflineFailThreshold = t.OfflineFailThreshold
	}
	if t.OfflineProbeIntervalMS != 0 {
		timing.OfflineProbeInterval = milliseconds(t.OfflineProbeIntervalMS)
	}
	if t.ReconnectBackoffMinMS != 0 {
		timing.ReconnectBackoffMin = milliseconds(t.ReconnectBackoffMinMS)
	}
	if t.ReconnectBackoffMaxMS != 0 {
		timing.ReconnectBackoffMax = milliseconds(t.ReconnectBackoffMaxMS)
	}
	return timing
}

func channelConn(c config.Channel) transport.Conn {
	mode := transport.Mode(c.Mode)
	if mode == transport.ModeRTU {
		s := c.Serial
		options := serial.Mode{BaudRate: s.BaudRate, DataBits: s.DataBits, Parity: serial.NoParity, StopBits: serial.OneStopBit}
		switch s.Parity {
		case "E":
			options.Parity = serial.EvenParity
		case "O":
			options.Parity = serial.OddParity
		}
		if s.StopBits == 2 {
			options.StopBits = serial.TwoStopBits
		}
		return transport.NewSerial(s.Device, options)
	}
	n := c.Network
	address := net.JoinHostPort(n.Host, strconv.Itoa(n.Port))
	if mode == transport.ModeRTUOverUDP {
		return transport.NewUDP(address, n.StrictUDPSource)
	}
	return transport.NewTCP(address, mode, milliseconds(n.ConnectTimeoutMS))
}

func milliseconds(value int) time.Duration {
	return time.Duration(value) * time.Millisecond
}
