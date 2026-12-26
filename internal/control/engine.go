package control

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/rule"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
)

type deviceTarget struct {
	packageVersion string
	channel        string
	slaveID        uint8
	enabled        bool
	templates      map[string]config.ControlTemplate
}

type Engine struct {
	ctx       context.Context
	cancel    context.CancelFunc
	scheduler Scheduler
	points    PointReader
	audit     AuditStore
	devices   map[string]deviceTarget

	mu sync.Mutex
	// pause serializes admission with configuration publication. Execute
	// acquires it for its admission phase; BeginPublish holds it while the
	// publisher waits for in-flight sequences and applies a new bundle.
	pause      chan struct{}
	completion map[string]chan struct{}
	active     map[string]struct{}
	manual     map[string]struct{}
	runs       sync.WaitGroup
	scripts    ScriptInvoker
}

// NewEngine uses the supplied validated, immutable bundle. Use one engine per
// runtime so that all control sources share the same device reservations.
// A ScriptInvoker enables templates that bind an on_control script.
func NewEngine(ctx context.Context, bundle *config.Bundle, sched Scheduler, points PointReader, audit AuditStore, scripts ...ScriptInvoker) (*Engine, error) {
	if bundle == nil || sched == nil || points == nil || audit == nil {
		return nil, errors.New("control: bundle, scheduler, point store and audit store are required")
	}
	if len(scripts) > 1 {
		return nil, errors.New("control: expected at most one script invoker")
	}
	ctx, cancel := context.WithCancel(ctx)
	e := &Engine{
		ctx: ctx, cancel: cancel, scheduler: sched, points: points, audit: audit,
		devices: make(map[string]deviceTarget), active: make(map[string]struct{}),
		completion: make(map[string]chan struct{}), pause: make(chan struct{}, 1), manual: make(map[string]struct{}),
	}
	if len(scripts) == 1 {
		e.scripts = scripts[0]
	}
	e.devices = buildDeviceTargets(bundle)
	return e, nil
}

func buildDeviceTargets(bundle *config.Bundle) map[string]deviceTarget {
	enabledChannels := make(map[string]bool, len(bundle.Channels))
	for _, channel := range bundle.Channels {
		enabledChannels[channel.ID] = channel.Enabled
	}
	type templateKey struct{ id, version string }
	templates := make(map[templateKey]map[string]config.ControlTemplate, len(bundle.Templates))
	for _, template := range bundle.Templates {
		controls := make(map[string]config.ControlTemplate, len(template.ControlTemplates))
		for _, control := range template.ControlTemplates {
			controls[control.ID] = control
		}
		templates[templateKey{template.ID, template.Version}] = controls
	}
	devices := make(map[string]deviceTarget, len(bundle.Devices))
	for _, device := range bundle.Devices {
		devices[device.ID] = deviceTarget{
			packageVersion: device.PackageVersion, channel: device.ChannelID, slaveID: uint8(device.SlaveID),
			enabled:   device.Enabled && enabledChannels[device.ChannelID],
			templates: templates[templateKey{device.TemplateID, device.TemplateVersion}],
		}
	}
	return devices
}

// Rebind replaces the device and control-template configuration. In-flight
// executions keep their compiled steps. Execute and Rebind serialize on the
// engine lock.
func (e *Engine) Rebind(bundle *config.Bundle) error {
	if bundle == nil {
		return errors.New("control: bundle is required")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.devices = buildDeviceTargets(bundle)
	return nil
}

// BusyDevices lists devices with an accepted or running execution.
func (e *Engine) BusyDevices() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	devices := make([]string, 0, len(e.active))
	for device := range e.active {
		devices = append(devices, device)
	}
	slices.Sort(devices)
	return devices
}

// IsBusy reports whether a device already has an in-flight execution.
func (e *Engine) IsBusy(deviceID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, busy := e.active[deviceID]
	_, manual := e.manual[e.devices[deviceID].channel]
	return busy || manual
}

// BeginPublish blocks new control admissions until the returned release
// function is called. Accepted sequences keep running. The publisher uses it
// so that no new control can start during a configuration swap.
func (e *Engine) BeginPublish(ctx context.Context) (release func(), err error) {
	return e.beginAdmission(ctx)
}

func (e *Engine) beginAdmission(ctx context.Context) (func(), error) {
	select {
	case e.pause <- struct{}{}:
		return func() { <-e.pause }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.ctx.Done():
		return nil, e.ctx.Err()
	}
}

// SetScriptInvoker attaches the script runtime after construction. It must
// not be called while executions are being admitted.
func (e *Engine) SetScriptInvoker(scripts ScriptInvoker) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.scripts = scripts
}

// Close cancels accepted sequences and waits for their terminal audit updates.
func (e *Engine) Close() {
	e.mu.Lock()
	e.cancel()
	e.mu.Unlock()
	e.runs.Wait()
}

// Get returns the latest audit snapshot of a single execution.
func (e *Engine) Get(id string) (Execution, bool, error) {
	return e.audit.Get(id)
}

// List returns audit snapshots in reverse creation order.
func (e *Engine) List() ([]Execution, error) {
	return e.audit.List()
}

// Execute checks the gates and synchronously creates the accepted audit record.
// The request context applies to admission. Accepted work uses the engine context.
func (e *Engine) Execute(ctx context.Context, request ExecuteRequest) (Execution, error) {
	release, err := e.beginAdmission(ctx)
	if err != nil {
		return reject(Execution{
			IdempotencyKey: request.IdempotencyKey, Source: request.Source, DeviceID: request.DeviceID,
			ControlTemplateID: request.ControlTemplateID, CreatedAt: time.Now(),
		}, "Canceled", err)
	}
	defer release()
	e.mu.Lock()
	defer e.mu.Unlock()

	record := Execution{
		IdempotencyKey: request.IdempotencyKey, Source: request.Source, DeviceID: request.DeviceID,
		ControlTemplateID: request.ControlTemplateID, CreatedAt: time.Now(),
		Steps: make([]StepResult, 0),
	}
	if err := e.admissionContext(ctx); err != nil {
		return reject(record, "Canceled", err)
	}
	if request.IdempotencyKey != "" {
		existing, found, err := e.audit.ByIdempotencyKey(request.IdempotencyKey)
		if err != nil {
			return reject(record, "StorageUnavailable", fmt.Errorf("%w: %w", ErrStorageUnavailable, err))
		}
		if found {
			return existing, nil
		}
	}
	device, ok := e.devices[request.DeviceID]
	tmpl, found := device.templates[request.ControlTemplateID]
	if !ok || !found {
		return reject(record, "InvalidControl", fmt.Errorf("%w: unknown device or control template", ErrInvalidControl))
	}
	params, raw, err := bindParams(tmpl.Params, request.Params)
	record.ParamsJSON = raw
	if err != nil {
		return reject(record, "InvalidControl", fmt.Errorf("%w: %w", ErrInvalidControl, err))
	}
	main, cleanup, err := planSteps(request.DeviceID, device.slaveID, tmpl, params)
	if err != nil {
		return reject(record, "InvalidControl", fmt.Errorf("%w: %w", ErrInvalidControl, err))
	}
	if device.packageVersion != "" {
		for _, steps := range [][]step{main, cleanup} {
			for _, s := range steps {
				if s.kind == "modbus_write" {
					return reject(record, "WriteNotAuthorized", fmt.Errorf("%w: package write requires independent field authorization", ErrPrecondition))
				}
			}
		}
	}
	scriptID, invoker := "", ScriptInvoker(nil)
	if tmpl.ScriptID != "" {
		if e.scripts == nil {
			return reject(record, "InvalidControl", fmt.Errorf("%w: control template %q requires the script runtime", ErrInvalidControl, tmpl.ID))
		}
		scriptID, invoker = tmpl.ScriptID, e.scripts
	}
	channel, channelKnown := e.scheduler.ChannelStats(device.channel)
	health, deviceKnown := e.scheduler.DeviceHealth(request.DeviceID)
	if !device.enabled || !channelKnown || !channel.Connected || !deviceKnown || health.State == scheduler.Offline {
		return reject(record, "DeviceUnavailable", ErrDeviceUnavailable)
	}
	if err := e.checkPreconditions(request.DeviceID, tmpl.Preconditions); err != nil {
		return reject(record, "PreconditionFailed", fmt.Errorf("%w: %w", ErrPrecondition, err))
	}
	if _, busy := e.active[request.DeviceID]; busy {
		return reject(record, "ControlBusy", ErrControlBusy)
	}
	if _, busy := e.manual[device.channel]; busy {
		return reject(record, "ControlBusy", ErrControlBusy)
	}
	if err := e.admissionContext(ctx); err != nil {
		return reject(record, "Canceled", err)
	}
	record.ExecID = executionID()
	record.Status = StatusAccepted
	stored, created, err := e.audit.Create(cloneExecution(record))
	if err != nil {
		return reject(record, "StorageUnavailable", fmt.Errorf("%w: %w", ErrStorageUnavailable, err))
	}
	if !created {
		return stored, nil
	}
	e.completion[record.ExecID] = make(chan struct{})
	e.active[request.DeviceID] = struct{}{}
	e.runs.Add(1)
	if scriptID != "" {
		go e.runScript(record, scriptID, params, invoker)
	} else {
		go e.run(record, device.channel, main, cleanup)
	}
	return stored, nil
}

func (e *Engine) admissionContext(ctx context.Context) error {
	if err := e.ctx.Err(); err != nil {
		return err
	}
	return ctx.Err()
}

func executionID() string {
	var id [16]byte
	rand.Read(id[:])
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

func reject(record Execution, code string, err error) (Execution, error) {
	record.Status = StatusRejected
	record.ErrorCode = code
	record.ErrorMessage = err.Error()
	finished := time.Now()
	record.FinishedAt = &finished
	return record, err
}

func planSteps(device string, slaveID uint8, tmpl config.ControlTemplate, params map[string]any) ([]step, []step, error) {
	if tmpl.ScriptID != "" {
		if len(tmpl.Steps) != 0 || len(tmpl.CleanupSteps) != 0 {
			return nil, nil, errors.New("script-orchestrated control template cannot declare steps")
		}
		return nil, nil, nil
	}
	if len(tmpl.Steps) == 0 {
		return nil, nil, errors.New("control template requires at least one step")
	}
	main, err := compileSteps(device, slaveID, tmpl.Steps, params)
	if err != nil {
		return nil, nil, err
	}
	cleanup, err := compileSteps(device, slaveID, tmpl.CleanupSteps, params)
	if err != nil {
		return nil, nil, fmt.Errorf("cleanup: %w", err)
	}
	return main, cleanup, nil
}

func (e *Engine) checkPreconditions(device string, source []config.Condition) error {
	if len(source) == 0 {
		return nil
	}
	conditions := make([]rule.SnapshotCondition, 0, len(source))
	for i, input := range source {
		compiled, err := rule.CompileSnapshotCondition(input, device)
		if err != nil {
			return fmt.Errorf("precondition %d: %w", i+1, err)
		}
		conditions = append(conditions, compiled)
	}
	return rule.MatchSnapshotConditions(conditions, e.points.Snapshot())
}

// Wait observes completion without holding the admission lock. Canceling an
// observer cannot cancel or retry an already admitted physical command.
func (e *Engine) Wait(ctx context.Context, id string) (Execution, error) {
	e.mu.Lock()
	done := e.completion[id]
	e.mu.Unlock()
	if done != nil {
		select {
		case <-ctx.Done():
			return Execution{}, ctx.Err()
		case <-e.ctx.Done():
			return Execution{}, e.ctx.Err()
		case <-done:
		}
	}
	result, ok, err := e.Get(id)
	if err != nil {
		return result, err
	}
	if !ok || result.FinishedAt == nil {
		return result, ErrStorageUnavailable
	}
	return result, ctx.Err()
}
