package forward

import (
	"context"
	"fmt"
	"log/slog"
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
	TargetID  string `json:"target_id"`
	Backlog   int64  `json:"backlog"`
	Enqueued  uint64 `json:"enqueued_total"`
	Sent      uint64 `json:"sent_total"`
	Dropped   uint64 `json:"dropped_total"`
	LastError string `json:"last_error,omitempty"`
}

// Manager owns the independent target workers.
type Manager struct {
	opts    Options
	logger  *slog.Logger
	workers []*targetWorker
	once    sync.Once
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
	globalMaxBytes := opts.Bundle.System.ForwardQueueMaxMB << 20
	if globalMaxBytes < 0 {
		globalMaxBytes = 0
	}
	m := &Manager{opts: opts, logger: logger}
	seen := make(map[string]struct{}, len(opts.Bundle.ForwardTargets))
	for _, target := range opts.Bundle.ForwardTargets {
		if !target.Enabled {
			continue
		}
		if _, exists := seen[target.ID]; exists {
			m.closeWorkers()
			return nil, fmt.Errorf("forward: duplicate target ID %q", target.ID)
		}
		seen[target.ID] = struct{}{}
		settings, err := resolveSettings(target, globalMaxBytes)
		if err != nil {
			m.closeWorkers()
			return nil, err
		}
		if target.TransformScriptID != "" && opts.Transformer == nil {
			m.closeWorkers()
			return nil, fmt.Errorf("forward: target %q requires transform script %q but no transformer is configured",
				target.ID, target.TransformScriptID)
		}
		var adapter Adapter
		if opts.AdapterFactory != nil {
			adapter, err = opts.AdapterFactory(target)
		} else {
			adapter, err = NewAdapter(target)
		}
		if err != nil {
			m.closeWorkers()
			return nil, fmt.Errorf("forward: create adapter for target %q: %w", target.ID, err)
		}
		if adapter == nil {
			m.closeWorkers()
			return nil, fmt.Errorf("forward: adapter factory for target %q returned nil", target.ID)
		}
		worker, err := newTargetWorker(ctx, opts, target, settings, adapter, logger)
		if err != nil {
			_ = adapter.Close()
			m.closeWorkers()
			return nil, err
		}
		m.workers = append(m.workers, worker)
	}
	return m, nil
}

// Close stops every worker and waits for its goroutines. It is safe to call
// more than once.
func (m *Manager) Close() {
	if m == nil {
		return
	}
	m.once.Do(m.closeWorkers)
}

func (m *Manager) closeWorkers() {
	var wait sync.WaitGroup
	wait.Add(len(m.workers))
	for _, worker := range m.workers {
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
	stats := Stats{Targets: make([]TargetStats, 0, len(m.workers))}
	ctx := context.Background()
	if backlog, err := m.opts.Storage.ForwardBacklog(ctx); err == nil {
		stats.Backlog = backlog
	} else {
		m.logger.Debug("forward backlog refresh failed", "error", err)
	}
	stats.Evicted = m.opts.Storage.ForwardEvicted()
	for _, worker := range m.workers {
		stats.Targets = append(stats.Targets, worker.stats(ctx))
	}
	return stats
}
