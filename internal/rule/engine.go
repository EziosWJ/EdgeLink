// Package rule evaluates JSON rules against the ordered point event stream.
package rule

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

const minimumCooldown = time.Second

// Actions handles task and point mutations. Disabling a task also pauses and
// publishes its points. Virtual writes publish the committed point changes.
type Actions interface {
	SetTaskEnabled(deviceID, taskID string, enabled bool) error
	TriggerTask(ctx context.Context, deviceID, taskID string) error
	SetVirtualPoint(deviceID, pointID string, value any) error
}

// ControlRequest identifies a configured control invocation. Params belongs
// to the recipient and uses the same JSON representation as the config.
type ControlRequest struct {
	RuleID     string
	DeviceID   string
	TemplateID string
	Params     map[string]json.RawMessage
}

// SubmitControl admits a control asynchronously. It runs on the rule consumer
// goroutine and should return promptly.
type SubmitControl func(context.Context, ControlRequest) error

type Engine struct {
	rules   []compiledRule
	actions Actions
	submit  SubmitControl
	logger  *slog.Logger
}

type compiledRule struct {
	id, scope, kind string
	when            condition
	refs            map[pointRef]struct{}
	device, task    string
	target          pointRef
	value           any
	control         ControlRequest
	cooldown        time.Duration
}

type ruleState struct {
	prevMatched bool
	nextControl time.Time
}

// NewEngine compiles bundle rules and instantiates template rules for devices
// on enabled channels. Configuration reference checks belong to Bundle.Validate.
func NewEngine(bundle *config.Bundle, actions Actions, submit SubmitControl, logger *slog.Logger) (*Engine, error) {
	if bundle == nil {
		return nil, fmt.Errorf("rule engine requires a config bundle")
	}
	if logger == nil {
		logger = slog.Default()
	}
	e := &Engine{actions: actions, submit: submit, logger: logger}
	add := func(sources []config.Rule, device string) error {
		for _, source := range sources {
			r, err := compileRule(source, device)
			if err != nil {
				return fmt.Errorf("rule %q (device scope %q): %w", source.ID, device, err)
			}
			if r.kind == "trigger_control" {
				if submit == nil {
					return fmt.Errorf("rule %q requires a control submitter", r.id)
				}
			} else if actions == nil {
				return fmt.Errorf("rule %q requires task and point actions", r.id)
			}
			e.rules = append(e.rules, r)
		}
		return nil
	}
	if err := add(bundle.Rules, ""); err != nil {
		return nil, err
	}
	type templateKey struct{ id, version string }
	templates := make(map[templateKey][]config.Rule, len(bundle.Templates))
	for _, template := range bundle.Templates {
		templates[templateKey{template.ID, template.Version}] = template.Rules
	}
	active := make(map[string]bool, len(bundle.Channels))
	for _, channel := range bundle.Channels {
		active[channel.ID] = channel.Enabled
	}
	for _, device := range bundle.Devices {
		if device.Enabled && active[device.ChannelID] {
			if err := add(templates[templateKey{device.TemplateID, device.TemplateVersion}], device.ID); err != nil {
				return nil, err
			}
		}
	}
	return e, nil
}

func compileRule(source config.Rule, scope string) (compiledRule, error) {
	r := compiledRule{
		id: source.ID, scope: scope, kind: source.Type,
		refs: make(map[pointRef]struct{}), device: source.TargetDeviceID, task: source.TargetTaskID,
	}
	if r.device == "" {
		r.device = scope
	}
	var err error
	r.when, err = compileCondition(source.When, scope, r.refs)
	if err != nil {
		return r, err
	}
	switch r.kind {
	case "conditional_task", "event_task":
		if r.device == "" || r.task == "" {
			return r, fmt.Errorf("%s requires a target device and task", r.kind)
		}
	case "set_virtual_point":
		r.target, err = resolvePoint(scope, source.TargetPoint)
		if err != nil {
			return r, err
		}
		r.value, err = decodeScalar(source.Value)
		if err != nil {
			return r, fmt.Errorf("virtual point value: %w", err)
		}
	case "trigger_control":
		if r.device == "" || source.ControlTemplateID == "" {
			return r, fmt.Errorf("trigger_control requires a target device and control template")
		}
		const maxCooldownMS = (1<<63 - 1) / int64(time.Millisecond)
		if source.CooldownMS < 0 || int64(source.CooldownMS) > maxCooldownMS {
			return r, fmt.Errorf("cooldown_ms out of range")
		}
		r.cooldown = max(minimumCooldown, time.Duration(source.CooldownMS)*time.Millisecond)
		r.control = ControlRequest{RuleID: r.id, DeviceID: r.device, TemplateID: source.ControlTemplateID, Params: cloneParams(source.Params)}
	default:
		return r, fmt.Errorf("unknown action type %q", source.Type)
	}
	return r, nil
}

// Run uses one subscription for the engine lifetime. The initial point
// snapshot seeds condition values and edge history without firing actions.
// Use a snapshot captured with the subscription so later store writes cannot
// advance the evaluator ahead of a queued point event.
func (e *Engine) Run(ctx context.Context, initial []point.PointValue, batches <-chan event.PointBatchEvent) {
	view := evaluation{
		latest:   make(map[pointRef]point.PointValue, len(initial)),
		lastGood: make(map[pointRef]any, len(initial)),
		updated:  make(map[pointRef]struct{}),
	}
	for _, value := range initial {
		ref := pointRef{value.DeviceID, value.PointID}
		view.latest[ref] = value
		if value.Quality == point.QualityGood && value.EngValue != nil {
			view.lastGood[ref] = value.EngValue
		} else if value.LastGoodValue != nil {
			view.lastGood[ref] = value.LastGoodValue
		}
	}
	state := make([]ruleState, len(e.rules))
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case batch, open := <-batches:
			if !open || ctx.Err() != nil {
				return
			}
			e.evaluateBatch(ctx, view, state, batch)
		}
	}
}

func (e *Engine) evaluateBatch(ctx context.Context, view evaluation, state []ruleState, batch event.PointBatchEvent) {
	clear(view.updated)
	for _, value := range batch.Values {
		ref := pointRef{value.DeviceID, value.PointID}
		view.latest[ref] = value
		view.updated[ref] = struct{}{}
	}
	for i, r := range e.rules {
		if ctx.Err() != nil {
			return
		}
		if !r.touched(view.updated) {
			continue
		}
		if err := e.act(ctx, r, &state[i], r.when.match(view)); err != nil {
			e.logger.Warn("rule action failed", "rule_id", r.id, "device_scope", r.scope, "error", err)
		}
	}
	for ref := range view.updated {
		value := view.latest[ref]
		if value.Quality == point.QualityGood && value.EngValue != nil {
			view.lastGood[ref] = value.EngValue
		}
	}
}

func (r compiledRule) touched(updated map[pointRef]struct{}) bool {
	for ref := range r.refs {
		if _, exists := updated[ref]; exists {
			return true
		}
	}
	return false
}

func (e *Engine) act(ctx context.Context, r compiledRule, state *ruleState, matched bool) error {
	if r.kind == "conditional_task" {
		if matched == state.prevMatched {
			return nil
		}
		if err := e.actions.SetTaskEnabled(r.device, r.task, matched); err != nil {
			return err
		}
		state.prevMatched = matched
		return nil
	}
	if !matched {
		return nil
	}
	switch r.kind {
	case "event_task":
		return e.actions.TriggerTask(ctx, r.device, r.task)
	case "set_virtual_point":
		return e.actions.SetVirtualPoint(r.target.device, r.target.id, r.value)
	case "trigger_control":
		now := time.Now()
		if now.Before(state.nextControl) {
			return nil
		}
		state.nextControl = now.Add(r.cooldown)
		request := r.control
		request.Params = cloneParams(request.Params)
		return e.submit(ctx, request)
	}
	return nil
}

func cloneParams(input map[string]json.RawMessage) map[string]json.RawMessage {
	if input == nil {
		return nil
	}
	params := make(map[string]json.RawMessage, len(input))
	for name, value := range input {
		params[name] = bytes.Clone(value)
	}
	return params
}
