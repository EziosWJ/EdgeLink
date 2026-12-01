package storage

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/control"
)

func TestRetentionPrunesExpiredHistoryAndAuditRows(t *testing.T) {
	store := openTestStorage(t)
	ctx := context.Background()
	now := time.Now()
	rows := make([]HistoryRow, 0, 5)
	for i := 0; i < 3; i++ {
		rows = append(rows, HistoryRow{
			TSMS: now.Add(-48 * time.Hour).UnixMilli(), DeviceID: "dev", PointID: "old",
			DataType: "uint16", ValueText: "1", Quality: "good",
		})
	}
	for i := 0; i < 2; i++ {
		rows = append(rows, HistoryRow{
			TSMS: now.Add(-time.Minute).UnixMilli(), DeviceID: "dev", PointID: "new",
			DataType: "uint16", ValueText: "2", Quality: "good",
		})
	}
	if err := store.InsertHistory(ctx, rows); err != nil {
		t.Fatal(err)
	}

	audit := NewAuditStore(store)
	for i := 0; i < 10; i++ {
		if _, _, err := audit.Create(control.Execution{
			ExecID: "exec-" + string(rune('a'+i)), Source: "api", DeviceID: "dev",
			ControlTemplateID: "ctrl", ParamsJSON: []byte("{}"), Status: control.StatusAccepted,
			CreatedAt: now.Add(time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.RecordFault(ctx, FaultEvent{
			TSMS: now.Add(time.Duration(i) * time.Minute).UnixMilli(), EntityType: "device",
			EntityID: "dev", EventType: "offline", Severity: "warn", Message: "simulated",
		}); err != nil {
			t.Fatal(err)
		}
	}

	retention := NewRetentionWithConfig(store, RetentionConfig{
		HistoryRetention: 24 * time.Hour, HistoryMaxBytes: 1 << 20,
		AuditRetention: 24 * time.Hour, AuditMaxRows: 3, FaultMaxRows: 2, BatchSize: 2,
	}, nil)
	if err := retention.Prune(ctx); err != nil {
		t.Fatal(err)
	}
	var oldRows int
	if err := store.read.QueryRow("SELECT COUNT(*) FROM point_history").Scan(&oldRows); err != nil {
		t.Fatal(err)
	}
	if oldRows != 2 {
		t.Fatalf("history rows after age prune = %d, want 2", oldRows)
	}
	controls, err := audit.List()
	if err != nil || len(controls) != 3 {
		t.Fatalf("control rows after cap = %d, %v, want 3", len(controls), err)
	}
	if controls[0].ExecID != "exec-j" || controls[2].ExecID != "exec-h" {
		t.Fatalf("retention kept the wrong control rows: %+v", controls)
	}
	faults, err := store.QueryFaults(ctx, FaultQuery{EntityType: "device", Limit: 10})
	if err != nil || len(faults.Items) != 2 {
		t.Fatalf("fault rows after cap = %d, %v, want 2", len(faults.Items), err)
	}
}

func TestRetentionEnforcesHistorySizeQuota(t *testing.T) {
	store := openTestStorage(t)
	ctx := context.Background()
	rows := make([]HistoryRow, 20)
	for i := range rows {
		rows[i] = HistoryRow{
			TSMS: time.Now().Add(time.Duration(i) * time.Millisecond).UnixMilli(), DeviceID: "dev",
			PointID: "pt", DataType: "string", ValueText: strings.Repeat("x", 200), Quality: "good",
		}
	}
	if err := store.InsertHistory(ctx, rows); err != nil {
		t.Fatal(err)
	}
	retention := NewRetentionWithConfig(store, RetentionConfig{
		HistoryRetention: 24 * time.Hour, HistoryMaxBytes: 1000, BatchSize: 2,
	}, nil)
	if err := retention.Prune(ctx); err != nil {
		t.Fatal(err)
	}
	size, err := retention.historyBytes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if size > 1000 {
		t.Fatalf("history size after prune = %d, want <= 1000", size)
	}
	var remaining int
	if err := store.read.QueryRow("SELECT COUNT(*) FROM point_history").Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining == 0 || remaining == len(rows) {
		t.Fatalf("size prune removed %d of %d rows", len(rows)-remaining, len(rows))
	}
}

type countingPruner struct {
	calls atomic.Int64
}

func (p *countingPruner) Prune(context.Context) error {
	p.calls.Add(1)
	return nil
}

func TestDiskGuardDegradesRecoversAndDeduplicatesFaults(t *testing.T) {
	store := openTestStorage(t)
	ctx := context.Background()
	var free atomic.Uint64
	stat := func(string) (DiskSpace, error) {
		return DiskSpace{FreeBytes: free.Load(), TotalBytes: 1 << 30}, nil
	}
	pruner := &countingPruner{}
	guard := NewDiskGuard(store, store.Dir(), stat, pruner, nil)

	free.Store(0)
	if state, err := guard.Check(ctx); err != nil || state != "critical" {
		t.Fatalf("critical check = %q, %v", state, err)
	}
	if !store.Degraded() || pruner.calls.Load() != 1 {
		t.Fatalf("critical check degraded=%t pruner=%d", store.Degraded(), pruner.calls.Load())
	}
	faults, err := store.QueryFaults(ctx, FaultQuery{EntityType: "storage", UnresolvedOnly: true})
	if err != nil || len(faults.Items) != 1 || faults.Items[0].EventType != "disk_full" {
		t.Fatalf("critical faults = %+v, %v", faults, err)
	}
	if state, _ := guard.Check(ctx); state != "critical" || pruner.calls.Load() != 1 {
		t.Fatalf("repeated critical check duplicated work: %q, %d", state, pruner.calls.Load())
	}
	faults, _ = store.QueryFaults(ctx, FaultQuery{EntityType: "storage", UnresolvedOnly: true})
	if len(faults.Items) != 1 {
		t.Fatalf("repeated critical check duplicated faults: %+v", faults.Items)
	}

	free.Store(50 << 20)
	if state, err := guard.Check(ctx); err != nil || state != "low" {
		t.Fatalf("low check = %q, %v", state, err)
	}
	if store.Degraded() || pruner.calls.Load() != 2 {
		t.Fatalf("low check degraded=%t pruner=%d", store.Degraded(), pruner.calls.Load())
	}

	free.Store(500 << 20)
	if state, err := guard.Check(ctx); err != nil || state != "healthy" {
		t.Fatalf("healthy check = %q, %v", state, err)
	}
	if store.Degraded() {
		t.Fatal("healthy disk did not clear the degraded state")
	}
	faults, err = store.QueryFaults(ctx, FaultQuery{EntityType: "storage", UnresolvedOnly: true})
	if err != nil || len(faults.Items) != 0 {
		t.Fatalf("healthy disk left unresolved storage faults: %+v, %v", faults.Items, err)
	}
	resolved, err := store.QueryFaults(ctx, FaultQuery{EntityType: "storage"})
	if err != nil || len(resolved.Items) != 2 {
		t.Fatalf("resolved fault history = %+v, %v", resolved.Items, err)
	}
	for _, fault := range resolved.Items {
		if fault.ResolvedAt == nil {
			t.Fatalf("fault was not resolved: %+v", fault)
		}
	}
}
