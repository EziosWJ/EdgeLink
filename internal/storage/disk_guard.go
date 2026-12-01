package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

const (
	diskCheckInterval        = 30 * time.Second
	defaultLowFreeBytes      = 64 << 20
	defaultCriticalFreeBytes = 20 << 20
	defaultLowFreeRatio      = 0.10
)

// DiskSpace describes the data directory filesystem capacity.
type DiskSpace struct {
	FreeBytes  uint64
	TotalBytes uint64
}

// DiskStatFunc is injected so tests can simulate a full disk.
type DiskStatFunc func(path string) (DiskSpace, error)

// Pruner is implemented by Retention.
type Pruner interface {
	Prune(context.Context) error
}

// DiskGuard samples free space and drives storage degradation. It only
// records a fault on a state transition so an unchanged condition does not
// flood fault_events.
type DiskGuard struct {
	storage *Storage
	dir     string
	stat    DiskStatFunc
	pruner  Pruner
	logger  *slog.Logger

	LowFreeBytes      uint64
	CriticalFreeBytes uint64
	LowFreeRatio      float64

	mu    sync.Mutex
	state string // "", "low" or "critical"
}

func NewDiskGuard(storage *Storage, dir string, stat DiskStatFunc, pruner Pruner, logger *slog.Logger) *DiskGuard {
	if logger == nil {
		logger = slog.Default()
	}
	if stat == nil {
		stat = defaultDiskStat
	}
	return &DiskGuard{
		storage: storage, dir: dir, stat: stat, pruner: pruner, logger: logger,
		LowFreeBytes: defaultLowFreeBytes, CriticalFreeBytes: defaultCriticalFreeBytes,
		LowFreeRatio: defaultLowFreeRatio,
	}
}

// Run checks immediately and every 30 seconds until ctx ends.
func (g *DiskGuard) Run(ctx context.Context) {
	if _, err := g.Check(ctx); err != nil && ctx.Err() == nil {
		g.logger.Warn("disk guard check failed", "error", err)
	}
	ticker := time.NewTicker(diskCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := g.Check(ctx); err != nil && ctx.Err() == nil {
				g.logger.Warn("disk guard check failed", "error", err)
			}
		}
	}
}

// Check applies one disk-space sample. It returns the sampled space and the
// new state ("critical", "low" or "healthy").
func (g *DiskGuard) Check(ctx context.Context) (string, error) {
	if g == nil || g.storage == nil {
		return "", errors.New("storage: disk guard requires a storage instance")
	}
	space, err := g.stat(g.dir)
	if err != nil {
		return "", fmt.Errorf("storage: stat data directory: %w", err)
	}
	state := "healthy"
	switch {
	case space.FreeBytes < g.CriticalFreeBytes:
		state = "critical"
	case space.FreeBytes < g.LowFreeBytes:
		state = "low"
	case space.TotalBytes > 0 && float64(space.FreeBytes)/float64(space.TotalBytes) < g.LowFreeRatio:
		state = "low"
	}

	g.mu.Lock()
	previous := g.state
	g.state = state
	g.mu.Unlock()
	if previous == state {
		return state, nil
	}

	now := time.Now()
	switch state {
	case "critical":
		g.storage.SetDegraded(true)
		g.recordFault(ctx, "disk_full", "critical", fmt.Sprintf(
			"data directory free space %d MiB is below the %d MiB critical threshold",
			space.FreeBytes>>20, g.CriticalFreeBytes>>20))
		g.prune(ctx)
	case "low":
		g.storage.SetDegraded(false)
		g.recordFault(ctx, "disk_low", "warn", fmt.Sprintf(
			"data directory free space %d MiB is below the low-space threshold",
			space.FreeBytes>>20))
		g.prune(ctx)
	default:
		g.storage.SetDegraded(false)
		if previous != "" {
			if _, err := g.storage.ResolveOpenFaults(ctx, "storage", FileName, now); err != nil {
				g.logger.Warn("resolve storage fault failed", "error", err)
			}
		}
	}
	return state, nil
}

func (g *DiskGuard) prune(ctx context.Context) {
	if g.pruner == nil {
		return
	}
	if err := g.pruner.Prune(ctx); err != nil {
		g.logger.Warn("disk guard retention pass failed", "error", err)
	}
}

func (g *DiskGuard) recordFault(ctx context.Context, eventType, severity, message string) {
	if _, err := g.storage.RecordFault(ctx, FaultEvent{
		EntityType: "storage", EntityID: FileName, EventType: eventType,
		Severity: severity, Message: message,
	}); err != nil {
		g.logger.Warn("record storage fault failed", "error", err)
	}
}
