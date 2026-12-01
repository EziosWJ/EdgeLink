// Package storage owns the single edgelink.db database: schema migration,
// history batches, synchronous control audit and fault records.
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	_ "modernc.org/sqlite"
)

// FileName is the single database file kept inside the data directory.
const FileName = "edgelink.db"

const (
	writePoolSize = 1
	readPoolSize  = 4
)

// Storage exposes separate serialized-write and concurrent-read pools.
// After migration, all writes go through the priority gate.
type Storage struct {
	path     string
	dir      string
	write    *sql.DB
	writer   writeGate
	read     *sql.DB
	degraded atomic.Bool
	written  atomic.Uint64
	dropped  atomic.Uint64

	forwardEvicted atomic.Uint64
}

// writeGate gives queued critical writes the next available transaction.
// An active transaction runs to completion before another write can start.
type writeGate struct {
	mu       sync.Mutex
	active   bool
	critical int
	changed  chan struct{}
}

func (g *writeGate) acquire(ctx context.Context, critical bool) (func(), error) {
	g.mu.Lock()
	if critical {
		g.critical++
	}
	for g.active || (!critical && g.critical != 0) {
		if g.changed == nil {
			g.changed = make(chan struct{})
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		g.mu.Lock()
		if ctx.Err() != nil {
			break
		}
	}
	if critical {
		g.critical--
	}
	if err := ctx.Err(); err != nil {
		g.notify()
		g.mu.Unlock()
		return nil, err
	}
	g.active = true
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		g.active = false
		g.notify()
		g.mu.Unlock()
	}, nil
}

func (g *writeGate) notify() {
	if g.changed != nil {
		close(g.changed)
		g.changed = nil
	}
}

func (s *Storage) execWrite(ctx context.Context, critical bool, query string, args ...any) (sql.Result, error) {
	release, err := s.writer.acquire(ctx, critical)
	if err != nil {
		return nil, err
	}
	defer release()
	return s.write.ExecContext(ctx, query, args...)
}

func (s *Storage) beginWrite(ctx context.Context, critical bool) (*sql.Tx, func(), error) {
	release, err := s.writer.acquire(ctx, critical)
	if err != nil {
		return nil, nil, err
	}
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		release()
		return nil, nil, err
	}
	return tx, func() {
		_ = tx.Rollback()
		release()
	}, nil
}

// Stats is the storage health summary exposed through the REST API.
type Stats struct {
	Degraded       bool   `json:"storage_degraded"`
	HistoryWritten uint64 `json:"history_written_total"`
	HistoryDropped uint64 `json:"history_dropped_total"`
	ForwardEvicted uint64 `json:"forward_evicted_total"`
}

// Open creates the data directory if needed and opens edgelink.db there.
// Migrations are applied before the read pool is made available.
func Open(dir string) (*Storage, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, errors.New("storage: data directory is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: create data directory: %w", err)
	}
	return openPath(filepath.Join(dir, FileName), dir)
}

// OpenPath opens a specific database file. It is primarily useful for tests
// and for embedding the storage in another data directory layout.
func OpenPath(path string) (*Storage, error) {
	return openPath(path, filepath.Dir(path))
}

func openPath(path, dir string) (*Storage, error) {
	write, err := sql.Open("sqlite", dsn(path, true))
	if err != nil {
		return nil, fmt.Errorf("storage: open write pool: %w", err)
	}
	write.SetMaxOpenConns(writePoolSize)
	write.SetMaxIdleConns(writePoolSize)
	if err := write.Ping(); err != nil {
		write.Close()
		return nil, fmt.Errorf("storage: ping write pool: %w", err)
	}
	s := &Storage{path: path, dir: dir, write: write}
	if err := s.migrate(); err != nil {
		write.Close()
		return nil, err
	}
	read, err := sql.Open("sqlite", dsn(path, false))
	if err != nil {
		write.Close()
		return nil, fmt.Errorf("storage: open read pool: %w", err)
	}
	read.SetMaxOpenConns(readPoolSize)
	read.SetMaxIdleConns(readPoolSize)
	if err := read.Ping(); err != nil {
		read.Close()
		write.Close()
		return nil, fmt.Errorf("storage: ping read pool: %w", err)
	}
	s.read = read
	return s, nil
}

// dsn builds a per-connection PRAGMA set. WAL mode is persistent in the
// database file, so only the writer requests it. Write transactions always
// start with BEGIN IMMEDIATE and are serialized by the single write pool.
func dsn(path string, writer bool) string {
	u := url.URL{Scheme: "file", Path: path}
	q := u.Query()
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "synchronous(NORMAL)")
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "temp_store(MEMORY)")
	q.Add("_pragma", "cache_size(-4000)")
	q.Add("_pragma", "wal_autocheckpoint(1000)")
	if writer {
		q.Add("_pragma", "journal_mode(WAL)")
		q.Set("_txlock", "immediate")
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// Path returns the database file path.
func (s *Storage) Path() string { return s.path }

// Dir returns the data directory that owns the database file.
func (s *Storage) Dir() string { return s.dir }

// Degraded reports whether normal history writes are paused because the disk
// is full or SQLite returned SQLITE_FULL.
func (s *Storage) Degraded() bool { return s.degraded.Load() }

// SetDegraded is driven by the disk guard and by write failures.
func (s *Storage) SetDegraded(degraded bool) { s.degraded.Store(degraded) }

func (s *Storage) Stats() Stats {
	return Stats{
		Degraded:       s.Degraded(),
		HistoryWritten: s.written.Load(),
		HistoryDropped: s.dropped.Load(),
		ForwardEvicted: s.forwardEvicted.Load(),
	}
}

func (s *Storage) recordWriteError(err error) {
	if isFullError(err) {
		s.SetDegraded(true)
	}
}

func (s *Storage) recordHistory(written, dropped uint64) {
	if written != 0 {
		s.written.Add(written)
	}
	if dropped != 0 {
		s.dropped.Add(dropped)
	}
}

// isFullError detects the SQLITE_FULL condition across driver spellings.
func isFullError(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "sqlite_full") || strings.Contains(message, "database or disk is full") ||
		strings.Contains(message, "disk i/o error")
}

// Close closes both pools. Call Close only after writers and the disk guard
// have stopped.
func (s *Storage) Close() error {
	var errs []error
	if s.read != nil {
		errs = append(errs, s.read.Close())
		s.read = nil
	}
	if s.write != nil {
		errs = append(errs, s.write.Close())
		s.write = nil
	}
	return errors.Join(errs...)
}
