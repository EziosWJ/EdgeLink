package app

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

// ApplyReport summarizes the runtime effects of a bundle publication.
type ApplyReport struct {
	RestartedChannels     []string
	RemovedChannels       []string
	AddedChannels         []string
	ForwardTargets        []string
	RulesChanged          bool
	ScriptsChanged        bool
	ModbusRTUSlaveChanged bool
	OPCUAServerChanged    bool
	ModbusSlaveChanged    bool
}

// ApplyBundle swaps the runtime to bundle. Unaffected channels keep their
// workers and connections. Channels whose configuration or devices changed are
// stopped, their new connections are opened before any state is committed, and
// then restarted. A failure compensates every applied step back to the current
// bundle. The caller must hold no control admissions (see control.BeginPublish).
func (r *Runtime) ApplyBundle(ctx context.Context, bundle *config.Bundle) (ApplyReport, error) {
	return r.applyBundle(ctx, bundle, nil)
}

func (r *Runtime) applyBundle(ctx context.Context, bundle *config.Bundle, activate func() error) (ApplyReport, error) {
	var report ApplyReport
	if bundle == nil {
		return report, errors.New("apply: bundle is required")
	}
	r.applyMu.Lock()
	defer r.applyMu.Unlock()
	old := r.CurrentBundle()
	if old == nil {
		return report, errors.New("apply: runtime has no current bundle")
	}
	plan := config.Diff(old, bundle)
	finish, err := r.Scripts.Stage(ctx, bundle)
	if err != nil {
		return report, fmt.Errorf("apply: prepare scripts: %w", err)
	}
	committed := false
	defer func() { finish(committed) }()
	report.RulesChanged = plan.RulesChanged
	report.ScriptsChanged = plan.ScriptsChanged
	report.ModbusRTUSlaveChanged = plan.ModbusRTUSlaveChanged
	report.OPCUAServerChanged = plan.OPCUAServerChanged
	report.ModbusSlaveChanged = plan.ModbusSlaveChanged
	report.ForwardTargets = append(append(report.ForwardTargets[:0:0], plan.ForwardTargets.Added...),
		plan.ForwardTargets.Updated...)
	report.ForwardTargets = append(report.ForwardTargets, plan.ForwardTargets.Removed...)
	slices.Sort(report.ForwardTargets)

	newEnabled := enabledChannels(bundle)
	oldEnabled := enabledChannels(old)
	desired := channelIndex(r.expandChannels(bundle))
	previous := channelIndex(r.expandChannels(old))

	restartSet := make(map[string]struct{})
	for _, id := range plan.AffectedChannels {
		restartSet[id] = struct{}{}
	}
	for _, id := range plan.Channels.Added {
		restartSet[id] = struct{}{}
	}
	var restart []string
	for id := range restartSet {
		if newEnabled[id] {
			restart = append(restart, id)
		}
	}
	slices.Sort(restart)
	var removed []string
	for id := range oldEnabled {
		if !newEnabled[id] {
			removed = append(removed, id)
		}
	}
	slices.Sort(removed)
	for _, id := range restart {
		if !oldEnabled[id] {
			report.AddedChannels = append(report.AddedChannels, id)
		} else {
			report.RestartedChannels = append(report.RestartedChannels, id)
		}
	}
	report.RemovedChannels = removed

	// Stop removed and affected workers before opening replacement connections:
	// a serial port or TCP endpoint is owned exclusively by one worker.
	touched := make(map[string]struct{})
	preflighted := make(map[string]transport.Conn)
	closePreflight := func() {
		for id, conn := range preflighted {
			_ = conn.Close()
			delete(preflighted, id)
		}
	}
	defer closePreflight()
	restoreChannels := func() {
		closePreflight()
		r.startPreviousChannels(previous, touched)
	}
	for _, id := range removed {
		if err := r.Scheduler.RemoveChannel(id); err != nil && !errors.Is(err, scheduler.ErrUnknownChannel) {
			restoreChannels()
			return report, fmt.Errorf("apply: stop channel %q: %w", id, err)
		}
		touched[id] = struct{}{}
	}
	for _, id := range restart {
		if !oldEnabled[id] {
			continue
		}
		if err := r.Scheduler.RemoveChannel(id); err != nil && !errors.Is(err, scheduler.ErrUnknownChannel) {
			restoreChannels()
			return report, fmt.Errorf("apply: stop channel %q: %w", id, err)
		}
		touched[id] = struct{}{}
	}

	r.stopServices(plan)
	defer func() {
		if !committed {
			if err := r.startServices(old, plan); err != nil {
				r.logger.Error("restore forwarding services failed", "error", err)
			}
		}
	}()
	// Open the replacement connections synchronously so that a missing serial
	// device or unreachable peer fails the publication before state changes.
	openCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, id := range restart {
		cfg := desired[id]
		if cfg.Conn == nil {
			restoreChannels()
			return report, fmt.Errorf("apply: channel %q has no connection", id)
		}
		if err := cfg.Conn.Open(openCtx); err != nil {
			restoreChannels()
			return report, fmt.Errorf("apply: open channel %q: %w", id, err)
		}
		preflighted[id] = cfg.Conn
	}

	forwardTouched := false
	compensate := func(cause error) (ApplyReport, error) {
		closePreflight()
		r.stopServices(plan)
		r.compensate(old, plan, previous, touched)
		if forwardTouched {
			if err := r.reconfigureForward(bundle, old); err != nil {
				r.logger.Error("compensation: restore forwarding failed", "error", err)
			}
		}
		return report, cause
	}

	r.updates.Lock()
	err = r.Store.Rebind(bundle)
	r.updates.Unlock()
	if err != nil {
		restoreChannels()
		return report, fmt.Errorf("apply: rebind points: %w", err)
	}
	if err := r.Controls.Rebind(bundle); err != nil {
		return compensate(fmt.Errorf("apply: rebind controls: %w", err))
	}
	if plan.RulesChanged {
		if err := r.replaceRules(bundle); err != nil {
			return compensate(fmt.Errorf("apply: rebuild rules: %w", err))
		}
	}
	for _, id := range restart {
		cfg := desired[id]
		if err := r.Scheduler.ReplaceChannel(cfg); err != nil {
			return compensate(fmt.Errorf("apply: start channel %q: %w", id, err))
		}
		delete(preflighted, id)
		touched[id] = struct{}{}
	}
	if forwardReconfigure(old, bundle, plan) {
		forwardTouched = true
		if err := r.reconfigureForward(old, bundle); err != nil {
			return compensate(fmt.Errorf("apply: forwarding: %w", err))
		}
	}
	if err := r.startServices(bundle, plan); err != nil {
		return compensate(fmt.Errorf("apply: %w", err))
	}
	if err := ctx.Err(); err != nil {
		return compensate(err)
	}
	if activate != nil {
		if err = activate(); err != nil {
			return compensate(err)
		}
	}
	r.bundle.Store(bundle)
	committed = true
	return report, nil
}

func (r *Runtime) reconfigureForward(old, next *config.Bundle) error {
	if r.Forward == nil {
		return r.startForward(next)
	}
	transform, err := r.buildTransformer(next)
	if err != nil {
		return err
	}
	return r.Forward.Reconfigure(next, transform, forwardDefaultsChanged(old, next))
}

func forwardReconfigure(old, next *config.Bundle, plan config.Plan) bool {
	if !hasEnabledForwardTargets(old) && !hasEnabledForwardTargets(next) {
		return false
	}
	return forwardDefaultsChanged(old, next) || len(plan.ForwardTargets.Added) != 0 ||
		len(plan.ForwardTargets.Updated) != 0 || len(plan.ForwardTargets.Removed) != 0
}

func forwardDefaultsChanged(old, next *config.Bundle) bool {
	return !reflect.DeepEqual(old.Scripts, next.Scripts) || old.System.NodeID != next.System.NodeID ||
		old.System.ForwardQueueMaxMB != next.System.ForwardQueueMaxMB
}

func (r *Runtime) compensate(old *config.Bundle, plan config.Plan, previous map[string]scheduler.ChannelConfig, touched map[string]struct{}) {
	r.stopTouchedChannels(touched)
	r.updates.Lock()
	if err := r.Store.Rebind(old); err != nil {
		r.logger.Error("compensation: rebind previous points failed", "error", err)
	}
	r.updates.Unlock()
	if err := r.Controls.Rebind(old); err != nil {
		r.logger.Error("compensation: rebind previous controls failed", "error", err)
	}
	if plan.RulesChanged {
		if err := r.replaceRules(old); err != nil {
			r.logger.Error("compensation: restore rules failed", "error", err)
		}
	}
	r.startPreviousChannels(previous, touched)
}

func (r *Runtime) stopTouchedChannels(touched map[string]struct{}) {
	for id := range touched {
		if err := r.Scheduler.RemoveChannel(id); err != nil && !errors.Is(err, scheduler.ErrUnknownChannel) {
			r.logger.Error("compensation: remove new channel failed", "channel_id", id, "error", err)
		}
	}
}

func (r *Runtime) startPreviousChannels(previous map[string]scheduler.ChannelConfig, touched map[string]struct{}) {
	ctx, cancel := context.WithTimeout(r.lifetime, 10*time.Second)
	defer cancel()
	for id := range touched {
		cfg, existed := previous[id]
		if !existed {
			continue
		}
		// A temporarily unavailable endpoint is still restored and retried by its worker.
		if err := cfg.Conn.Open(ctx); err != nil {
			r.logger.Warn("compensation: previous channel will reconnect", "channel_id", id, "error", err)
		}
		if err := r.Scheduler.ReplaceChannel(cfg); err != nil {
			_ = cfg.Conn.Close()
			r.logger.Error("compensation: restart previous channel failed", "channel_id", id, "error", err)
		}
	}
}

func enabledChannels(bundle *config.Bundle) map[string]bool {
	enabled := make(map[string]bool, len(bundle.Channels))
	for _, channel := range bundle.Channels {
		if channel.Enabled {
			enabled[channel.ID] = true
		}
	}
	return enabled
}

func channelIndex(configs []scheduler.ChannelConfig) map[string]scheduler.ChannelConfig {
	index := make(map[string]scheduler.ChannelConfig, len(configs))
	for _, cfg := range configs {
		index[cfg.ID] = cfg
	}
	return index
}
