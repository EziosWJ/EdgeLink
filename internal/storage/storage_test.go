package storage

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func openTestStorage(t *testing.T) *Storage {
	t.Helper()
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestWriteGatePrioritizesQueuedCriticalWrite(t *testing.T) {
	var gate writeGate
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	release, err := gate.acquire(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	order := make(chan string, 2)
	acquire := func(name string, critical bool) {
		done, err := gate.acquire(ctx, critical)
		if err == nil {
			order <- name
			done()
		}
	}
	go acquire("history", false)
	go acquire("audit", true)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		gate.mu.Lock()
		criticalWaiting := gate.critical != 0
		gate.mu.Unlock()
		if criticalWaiting {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			release()
			t.Fatal("audit did not queue")
		}
	}
	release()
	for _, want := range []string{"audit", "history"} {
		select {
		case got := <-order:
			if got != want {
				t.Fatalf("next writer = %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("writer %q did not run", want)
		}
	}
}

func TestOpenAppliesSchemaAndReopensIdempotently(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, pragma := range []struct {
		name string
		want int64
	}{
		{"busy_timeout", 5000},
		{"synchronous", 1}, // NORMAL
		{"cache_size", -4000},
		{"wal_autocheckpoint", 1000},
	} {
		var got int64
		if err := s.write.QueryRow("PRAGMA " + pragma.name).Scan(&got); err != nil || got != pragma.want {
			t.Fatalf("PRAGMA %s = %d, %v, want %d", pragma.name, got, err, pragma.want)
		}
	}
	var journal string
	if err := s.write.QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil || journal != "wal" {
		t.Fatalf("journal_mode = %q, %v, want wal", journal, err)
	}

	rows, err := s.read.Query(`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		t.Fatal(err)
	}
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		tables = append(tables, name)
	}
	rows.Close()
	sort.Strings(tables)
	want := []string{"config_draft", "config_revisions", "control_executions", "device_records", "device_state", "fault_events",
		"forward_queue", "point_history", "schema_migrations"}
	if strings.Join(tables, ",") != strings.Join(want, ",") {
		t.Fatalf("tables = %v, want %v", tables, want)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var applied int
	if err := reopened.read.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&applied); err != nil || applied != 3 {
		t.Fatalf("reopened migration rows = %d, %v, want 3", applied, err)
	}
	if err := reopened.InsertHistory(context.Background(), []HistoryRow{{
		TSMS: time.Now().UnixMilli(), DeviceID: "dev", PointID: "pt", DataType: "uint16",
		ValueText: "1", Quality: "good",
	}}); err != nil {
		t.Fatalf("reopened database is not usable: %v", err)
	}
}

func TestConcurrentReadsAndWritesHaveNoBusyErrors(t *testing.T) {
	s := openTestStorage(t)
	ctx := context.Background()
	start := time.Now().UnixMilli()
	errs := make(chan error, 64)
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for i := 0; i < 80; i++ {
			rows := make([]HistoryRow, 20)
			for j := range rows {
				rows[j] = HistoryRow{
					TSMS: start + int64(i*20+j), DeviceID: "dev_meter", PointID: fmt.Sprintf("pt_%d", j),
					DataType: "uint16", ValueText: fmt.Sprintf("%d", i), Quality: "good",
				}
			}
			if err := s.InsertHistory(ctx, rows); err != nil {
				errs <- err
				return
			}
			if _, err := s.RecordFault(ctx, FaultEvent{
				EntityType: "device", EntityID: "dev_meter", EventType: "offline",
				Severity: "warn", Message: "simulated", TSMS: start,
			}); err != nil {
				errs <- err
				return
			}
		}
	}()
	for r := 0; r < 4; r++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := 0; i < 80; i++ {
				if _, err := s.QueryHistory(ctx, HistoryQuery{DeviceID: "dev_meter", Limit: 50}); err != nil {
					errs <- err
					return
				}
				if _, err := s.QueryFaults(ctx, FaultQuery{EntityType: "device", Limit: 50}); err != nil {
					errs <- err
					return
				}
				_ = s.Stats()
			}
		}()
	}
	workers.Wait()
	close(errs)
	for err := range errs {
		if strings.Contains(strings.ToLower(err.Error()), "busy") || strings.Contains(strings.ToLower(err.Error()), "locked") {
			t.Fatalf("concurrent access returned SQLITE_BUSY: %v", err)
		}
		t.Fatalf("concurrent access failed: %v", err)
	}
	var stored int
	if err := s.read.QueryRow("SELECT COUNT(*) FROM point_history").Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != 1600 {
		t.Fatalf("history rows = %d, want 1600", stored)
	}
}
