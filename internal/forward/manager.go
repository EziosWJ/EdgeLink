package forward

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"sync"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

// Options wires the forwarding manager into the running gateway.
type Options struct {
	Bundle      *config.Bundle
	Storage     *storage.Storage
	Bus         *event.Bus
	Store       *point.Store
	Controls    ControlExecutor
	Transformer Transformer
	Logger      *slog.Logger
	// AdapterFactory overrides the global registry, which lets tests and
	// embedders supply every adapter from one place.
	AdapterFactory AdapterFactory
}

// Stats is the forwarding summary used by GET /metrics.
type Stats struct {
	Backlog int64         `json:"backlog"`
	Evicted uint64        `json:"forward_evicted_total"`
	Targets []TargetStats `json:"targets"`
}

// TargetStats describes one target's queue and delivery counters.
type TargetStats struct {
	Connected          bool   `json:"-"`
	BacklogUnavailable bool   `json:"-"`
	TargetID           string `json:"target_id"`
	Backlog            int64  `json:"backlog"`
	Enqueued           uint64 `json:"enqueued_total"`
	Sent               uint64 `json:"sent_total"`
	Dropped            uint64 `json:"dropped_total"`
	LastError          string `json:"last_error,omitempty"`
}

// Manager owns the independent target workers.
type Manager struct {
	mu      sync.RWMutex
	ctx     context.Context
	opts    Options
	logger  *slog.Logger
	workers []*targetWorker
	closed  bool
}

// NewManager validates every enabled target and starts one worker per target.
// A failed target prevents the manager from starting; a target failing at
// runtime is contained to its own worker.
func NewManager(ctx context.Context, opts Options) (*Manager, error) {
	if opts.Bundle == nil || opts.Storage == nil || opts.Bus == nil || opts.Store == nil {
		return nil, fmt.Errorf("forward: bundle, storage, event bus and point store are required")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	m := &Manager{ctx: ctx, opts: opts, logger: logger}
	targets, err := enabledTargets(opts.Bundle)
	if err != nil {
		return nil, err
	}
	for _, target := range targets {
		worker, err := m.buildWorker(target)
		if err != nil {
			closeWorkers(m.workers)
			return nil, err
		}
		m.workers = append(m.workers, worker)
	}
	return m, nil
}

func enabledTargets(bundle *config.Bundle) ([]config.ForwardTarget, error) {
	seen := make(map[string]struct{}, len(bundle.ForwardTargets))
	targets := make([]config.ForwardTarget, 0, len(bundle.ForwardTargets))
	for _, target := range bundle.ForwardTargets {
		if !target.Enabled {
			continue
		}
		if _, exists := seen[target.ID]; exists {
			return nil, fmt.Errorf("forward: duplicate target ID %q", target.ID)
		}
		seen[target.ID] = struct{}{}
		targets = append(targets, target)
	}
	return targets, nil
}

// buildWorker validates one target and starts its worker. The manager lock
// must be held; the worker inherits the manager lifetime context.
func (m *Manager) buildWorker(target config.ForwardTarget) (*targetWorker, error) {
	globalMaxBytes := m.opts.Bundle.System.ForwardQueueMaxMB << 20
	if globalMaxBytes < 0 {
		globalMaxBytes = 0
	}
	settings, err := resolveSettings(target, globalMaxBytes)
	if err != nil {
		return nil, err
	}
	if target.TransformScriptID != "" && m.opts.Transformer == nil {
		return nil, fmt.Errorf("forward: target %q requires transform script %q but no transformer is configured",
			target.ID, target.TransformScriptID)
	}
	var adapter Adapter
	if m.opts.AdapterFactory != nil {
		adapter, err = m.opts.AdapterFactory(target)
	} else {
		adapter, err = NewAdapter(target)
	}
	if err != nil {
		return nil, fmt.Errorf("forward: create adapter for target %q: %w", target.ID, err)
	}
	if adapter == nil {
		return nil, fmt.Errorf("forward: adapter factory for target %q returned nil", target.ID)
	}
	worker, err := newTargetWorker(m.ctx, m.opts, target, settings, adapter, m.logger)
	if err != nil {
		_ = adapter.Close()
		return nil, err
	}
	return worker, nil
}

// Reconfigure applies a new bundle while keeping unchanged targets running.
// force recreates every target (for changes to the node ID, global quota or
// transform scripts). Removed and updated targets are stopped before their
// replacements start. On a construction error the manager keeps only the
// unchanged workers; the caller is expected to restore the previous bundle.
func (m *Manager) Reconfigure(bundle *config.Bundle, transformer Transformer, force bool) error {
	if m == nil || bundle == nil {
		return errors.New("forward: reconfiguration requires a bundle")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errors.New("forward: manager closed")
	}
	targets, err := enabledTargets(bundle)
	if err != nil {
		return err
	}
	desired := make(map[string]config.ForwardTarget, len(targets))
	for _, target := range targets {
		desired[target.ID] = target
	}
	var kept, stopped []*targetWorker
	for _, worker := range m.workers {
		target, ok := desired[worker.target.ID]
		if ok && !force && reflect.DeepEqual(target, worker.target) {
			kept = append(kept, worker)
			delete(desired, worker.target.ID)
			continue
		}
		stopped = append(stopped, worker)
	}
	closeWorkers(stopped)
	m.opts.Bundle = bundle
	m.opts.Transformer = transformer
	ids := make([]string, 0, len(desired))
	for id := range desired {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var started []*targetWorker
	for _, id := range ids {
		worker, err := m.buildWorker(desired[id])
		if err != nil {
			closeWorkers(started)
			m.workers = kept
			return err
		}
		started = append(started, worker)
	}
	m.workers = append(kept, started...)
	return nil
}

// Close stops every worker and waits for its goroutines. It is safe to call
// more than once.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	workers := m.workers
	m.workers = nil
	m.mu.Unlock()
	closeWorkers(workers)
}

func closeWorkers(workers []*targetWorker) {
	var wait sync.WaitGroup
	wait.Add(len(workers))
	for _, worker := range workers {
		go func(worker *targetWorker) {
			defer wait.Done()
			worker.Close()
		}(worker)
	}
	wait.Wait()
}

// Stats refreshes per-target backlog from storage so the counters are
// accurate immediately after an acknowledgement.
func (m *Manager) Stats() Stats {
	m.mu.RLock()
	workers := append([]*targetWorker(nil), m.workers...)
	persistence, logger := m.opts.Storage, m.logger
	m.mu.RUnlock()
	stats := Stats{Targets: make([]TargetStats, 0, len(workers))}
	ctx := context.Background()
	if backlog, err := persistence.ForwardBacklog(ctx); err == nil {
		stats.Backlog = backlog
	} else {
		logger.Debug("forward backlog refresh failed", "error", err)
	}
	stats.Evicted = persistence.ForwardEvicted()
	for _, worker := range workers {
		stats.Targets = append(stats.Targets, worker.stats(ctx))
	}
	return stats
}
