package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

const (
	defaultRetentionDays = 7
	defaultHistoryMaxMB  = 256
	defaultAuditDays     = 30
	defaultAuditRows     = 50000
	defaultPruneBatch    = 5000
	retentionInterval    = 5 * time.Minute
)

// RetentionConfig controls the logical quotas of the single database.
type RetentionConfig struct {
	Records          map[string]RecordQuota
	HistoryRetention time.Duration
	HistoryMaxBytes  int64
	AuditRetention   time.Duration
	AuditMaxRows     int
	FaultMaxRows     int
	BatchSize        int
}

// RetentionConfigFromBundle uses the system quotas with contract defaults for
// zero values.
func RetentionConfigFromBundle(bundle *config.Bundle) RetentionConfig {
	days := defaultRetentionDays
	maxMB := int64(defaultHistoryMaxMB)
	if bundle != nil {
		if bundle.System.HistoryRetentionDays > 0 {
			days = bundle.System.HistoryRetentionDays
		}
		if bundle.System.HistoryMaxMB > 0 {
			maxMB = bundle.System.HistoryMaxMB
		}
	}
	return RetentionConfig{
		HistoryRetention: time.Duration(days) * 24 * time.Hour,
		HistoryMaxBytes:  maxMB << 20,
		AuditRetention:   defaultAuditDays * 24 * time.Hour,
		AuditMaxRows:     defaultAuditRows,
		FaultMaxRows:     defaultAuditRows,
		BatchSize:        defaultPruneBatch,
	}.withDefaults()
}

func (c RetentionConfig) withDefaults() RetentionConfig {
	if c.HistoryRetention <= 0 {
		c.HistoryRetention = defaultRetentionDays * 24 * time.Hour
	}
	if c.HistoryMaxBytes <= 0 {
		c.HistoryMaxBytes = defaultHistoryMaxMB << 20
	}
	if c.AuditRetention <= 0 {
		c.AuditRetention = defaultAuditDays * 24 * time.Hour
	}
	if c.AuditMaxRows <= 0 {
		c.AuditMaxRows = defaultAuditRows
	}
	if c.FaultMaxRows <= 0 {
		c.FaultMaxRows = defaultAuditRows
	}
	if c.BatchSize <= 0 {
		c.BatchSize = defaultPruneBatch
	}
	return c
}

// Retention enforces age and size quotas. It is safe to call Prune
// concurrently with the history writer because the write pool serializes.
type Retention struct {
	storage *Storage
	config  RetentionConfig
	logger  *slog.Logger
}

func NewRetention(storage *Storage, bundle *config.Bundle, logger *slog.Logger) *Retention {
	if logger == nil {
		logger = slog.Default()
	}
	return &Retention{storage: storage, config: RetentionConfigFromBundle(bundle), logger: logger}
}

// NewRetentionWithConfig is used by tests and by embedders with custom quotas.
func NewRetentionWithConfig(storage *Storage, config RetentionConfig, logger *slog.Logger) *Retention {
	if logger == nil {
		logger = slog.Default()
	}
	return &Retention{storage: storage, config: config.withDefaults(), logger: logger}
}

// Run prunes once immediately and then every five minutes until ctx ends.
func (r *Retention) Run(ctx context.Context) {
	if err := r.Prune(ctx); err != nil && ctx.Err() == nil {
		r.logger.Warn("retention pass failed", "error", err)
	}
	ticker := time.NewTicker(retentionInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.Prune(ctx); err != nil && ctx.Err() == nil {
				r.logger.Warn("retention pass failed", "error", err)
			}
		}
	}
}

// Prune applies age and size quotas in batches. A failure in one quota does
// not prevent the remaining quotas from being enforced.
func (r *Retention) Prune(ctx context.Context) error {
	if r == nil || r.storage == nil {
		return errors.New("storage: retention requires a storage instance")
	}
	now := time.Now()
	var errs []error
	for kind, quota := range r.config.Records {
		if err := r.storage.pruneRecords(ctx, kind, quota, now); err != nil {
			errs = append(errs, err)
		}
	}
	if err := r.pruneHistoryExpired(ctx, now); err != nil {
		errs = append(errs, err)
	}
	if err := r.pruneHistorySize(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := r.pruneAudit(ctx, now); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (r *Retention) pruneHistoryExpired(ctx context.Context, now time.Time) error {
	cutoff := now.Add(-r.config.HistoryRetention).UnixMilli()
	for {
		result, err := r.storage.execWrite(ctx, false, `DELETE FROM point_history WHERE id IN (
			SELECT id FROM point_history WHERE ts_ms < ? ORDER BY ts_ms ASC LIMIT ?)`,
			cutoff, r.config.BatchSize)
		if err != nil {
			r.storage.recordWriteError(err)
			return fmt.Errorf("retention: prune expired history: %w", err)
		}
		deleted, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("retention: prune expired history: %w", err)
		}
		if deleted < int64(r.config.BatchSize) {
			return nil
		}
	}
}

func (r *Retention) pruneHistorySize(ctx context.Context) error {
	for {
		size, err := r.historyBytes(ctx)
		if err != nil {
			return err
		}
		if size <= r.config.HistoryMaxBytes {
			return nil
		}
		result, err := r.storage.execWrite(ctx, false, `DELETE FROM point_history WHERE id IN (
			SELECT id FROM point_history ORDER BY ts_ms ASC LIMIT ?)`, r.config.BatchSize)
		if err != nil {
			r.storage.recordWriteError(err)
			return fmt.Errorf("retention: prune history size: %w", err)
		}
		deleted, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("retention: prune history size: %w", err)
		}
		if deleted == 0 {
			return nil
		}
	}
}

// historyBytes estimates the point_history payload and page overhead. It is
// intentionally independent of SQLite page counts so the quota tracks the
// logical history size, not unrelated tables or WAL pages.
func (r *Retention) historyBytes(ctx context.Context) (int64, error) {
	var size int64
	err := r.storage.read.QueryRowContext(ctx, `SELECT COALESCE(SUM(
		24 + length(device_id) + length(point_id) + length(data_type) +
		length(value_text) + length(quality)), 0) FROM point_history`).Scan(&size)
	if err != nil {
		return 0, fmt.Errorf("retention: estimate history size: %w", err)
	}
	return size, nil
}

func (r *Retention) pruneAudit(ctx context.Context, now time.Time) error {
	var errs []error
	for kind, quota := range r.config.Records {
		if err := r.storage.pruneRecords(ctx, kind, quota, now); err != nil {
			errs = append(errs, err)
		}
	}
	cutoff := now.Add(-r.config.AuditRetention).UnixMilli()
	if _, err := r.storage.execWrite(ctx, false,
		`DELETE FROM control_executions WHERE created_at < ?`, cutoff); err != nil {
		r.storage.recordWriteError(err)
		errs = append(errs, fmt.Errorf("retention: prune expired controls: %w", err))
	}
	if _, err := r.storage.execWrite(ctx, false,
		`DELETE FROM fault_events WHERE ts_ms < ?`, cutoff); err != nil {
		r.storage.recordWriteError(err)
		errs = append(errs, fmt.Errorf("retention: prune expired faults: %w", err))
	}
	if _, err := r.storage.execWrite(ctx, false, `DELETE FROM control_executions WHERE exec_id IN (
		SELECT exec_id FROM control_executions ORDER BY created_at DESC, rowid DESC LIMIT -1 OFFSET ?)`,
		r.config.AuditMaxRows); err != nil {
		r.storage.recordWriteError(err)
		errs = append(errs, fmt.Errorf("retention: cap control rows: %w", err))
	}
	if _, err := r.storage.execWrite(ctx, false, `DELETE FROM fault_events WHERE id IN (
		SELECT id FROM fault_events ORDER BY ts_ms DESC, id DESC LIMIT -1 OFFSET ?)`,
		r.config.FaultMaxRows); err != nil {
		r.storage.recordWriteError(err)
		errs = append(errs, fmt.Errorf("retention: cap fault rows: %w", err))
	}
	return errors.Join(errs...)
}
