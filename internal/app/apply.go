package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

// ApplyReport summarizes the runtime effects of a bundle publication.
type ApplyReport struct {
	RestartedChannels  []string
	RemovedChannels    []string
	AddedChannels      []string
	ForwardTargets     []string
	RulesChanged       bool
	ScriptsChanged     bool
	ModbusSlaveChanged bool
}

// ApplyBundle swaps the runtime to bundle. Unaffected channels keep their
// workers and connections. Channels whose configuration or devices changed are
// stopped, their new connections are opened before any state is committed, and
// then restarted. A failure compensates every applied step back to the current
// bundle. The caller must hold no control admissions (see control.BeginPublish).
func (r *Runtime) ApplyBundle(ctx context.Context, bundle *config.Bundle) (ApplyReport, error) {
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
	report.RulesChanged = plan.RulesChanged
	report.ScriptsChanged = plan.ScriptsChanged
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
	for _, id := range append(append([]string{}, removed...), restart...) {
		touched[id] = struct{}{}
	}
	restoreChannels := func() {
		r.restoreChannels(context.WithoutCancel(ctx), previous, touched)
	}
	for _, id := range removed {
		if err := r.Scheduler.RemoveChannel(id); err != nil && !errors.Is(err, scheduler.ErrUnknownChannel) {
			restoreChannels()
			return report, fmt.Errorf("apply: stop channel %q: %w", id, err)
		}
	}
	for _, id := range restart {
		if !oldEnabled[id] {
			continue
		}
		if err := r.Scheduler.RemoveChannel(id); err != nil && !errors.Is(err, scheduler.ErrUnknownChannel) {
			restoreChannels()
			return report, fmt.Errorf("apply: stop channel %q: %w", id, err)
		}
	}

	// Open the replacement connections synchronously so that a missing serial
	// device or unreachable peer fails the publication before state changes.
	openCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var preflighted []transport.Conn
	handover := false
	defer func() {
		if handover {
			return
		}
		for _, conn := range preflighted {
			_ = conn.Close()
		}
	}()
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
		preflighted = append(preflighted, cfg.Conn)
	}

	compensate := func(cause error) (ApplyReport, error) {
		r.compensate(ctx, old, plan, previous, touched)
		return report, cause
	}

	r.updates.Lock()
	err := r.Store.Rebind(bundle)
	r.updates.Unlock()
	if err != nil {
		restoreChannels()
		return report, fmt.Errorf("apply: rebind points: %w", err)
	}
	if err := r.Controls.Rebind(bundle); err != nil {
		return compensate(fmt.Errorf("apply: rebind controls: %w", err))
	}
	if plan.ScriptsChanged {
		if err := r.replaceScripts(bundle); err != nil {
			return compensate(fmt.Errorf("apply: rebuild scripts: %w", err))
		}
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
	}
	handover = true
	// Forwarding and the Modbus slave are hot-swapped here once configured.
	if err := r.applyAuxiliary(ctx, old, bundle, plan); err != nil {
		return compensate(fmt.Errorf("apply: auxiliary components: %w", err))
	}
	r.bundle.Store(bundle)
	return report, nil
}

// applyAuxiliary restarts forwarding targets and the Modbus slave. Channel and
// automation state have already been swapped when it runs, so a failure here
// restores the previous auxiliary components itself.
func (r *Runtime) applyAuxiliary(_ context.Context, old, next *config.Bundle, plan config.Plan) error {
	forwardSwapped := false
	if forwardReconfigure(old, next, plan) {
		if r.Forward == nil {
			if err := r.startForward(next); err != nil {
				return err
			}
		} else {
			transform, err := r.buildTransformer(next)
			if err != nil {
				return err
			}
			force := plan.ScriptsChanged || old.System.NodeID != next.System.NodeID ||
				old.System.ForwardQueueMaxMB != next.System.ForwardQueueMaxMB
			if err := r.Forward.Reconfigure(next, transform, force); err != nil {
				r.stopForward()
				if restartErr := r.startForward(old); restartErr != nil {
					r.logger.Error("compensation: restore forwarding failed", "error", restartErr)
				}
				return err
			}
		}
		forwardSwapped = true
	}
	if plan.ModbusSlaveChanged {
		r.stopSlave()
		if err := r.startSlave(next); err != nil {
			if restartErr := r.startSlave(old); restartErr != nil {
				r.logger.Error("compensation: restore modbus slave failed", "error", restartErr)
			}
			if forwardSwapped {
				r.stopForward()
				if restartErr := r.startForward(old); restartErr != nil {
					r.logger.Error("compensation: restore forwarding failed", "error", restartErr)
				}
			}
			return err
		}
	}
	return nil
}

func forwardReconfigure(old, next *config.Bundle, plan config.Plan) bool {
	if plan.ScriptsChanged || len(plan.ForwardTargets.Added) != 0 ||
		len(plan.ForwardTargets.Updated) != 0 || len(plan.ForwardTargets.Removed) != 0 {
		return true
	}
	if old == nil || next == nil {
		return old != next
	}
	return old.System.NodeID != next.System.NodeID ||
		old.System.ForwardQueueMaxMB != next.System.ForwardQueueMaxMB
}

func (r *Runtime) compensate(ctx context.Context, old *config.Bundle, plan config.Plan, previous map[string]scheduler.ChannelConfig, touched map[string]struct{}) {
	r.updates.Lock()
	if err := r.Store.Rebind(old); err != nil {
		r.logger.Error("compensation: rebind previous points failed", "error", err)
	}
	r.updates.Unlock()
	if err := r.Controls.Rebind(old); err != nil {
		r.logger.Error("compensation: rebind previous controls failed", "error", err)
	}
	if plan.ScriptsChanged {
		if err := r.replaceScripts(old); err != nil {
			r.logger.Error("compensation: restore scripts failed", "error", err)
		}
	}
	if plan.RulesChanged {
		if err := r.replaceRules(old); err != nil {
			r.logger.Error("compensation: restore rules failed", "error", err)
		}
	}
	r.restoreChannels(ctx, previous, touched)
}

// restoreChannels restores previously running channels and removes channels
// that did not exist before the failed publication.
func (r *Runtime) restoreChannels(ctx context.Context, previous map[string]scheduler.ChannelConfig, touched map[string]struct{}) {
	openCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for id := range touched {
		cfg, existed := previous[id]
		if !existed {
			if err := r.Scheduler.RemoveChannel(id); err != nil && !errors.Is(err, scheduler.ErrUnknownChannel) {
				r.logger.Error("compensation: remove new channel failed", "channel_id", id, "error", err)
			}
			continue
		}
		if cfg.Conn == nil || cfg.Conn.Open(openCtx) != nil {
			r.logger.Error("compensation: reopen previous channel failed", "channel_id", id)
			continue
		}
		if err := r.Scheduler.ReplaceChannel(cfg); err != nil {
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
