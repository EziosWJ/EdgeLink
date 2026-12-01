package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func TestHistoryAndFaultAPIWithStorage(t *testing.T) {
	store, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ctx := context.Background()
	now := time.Now()
	var rows []storage.HistoryRow
	for i := 0; i < 3; i++ {
		rows = append(rows, storage.HistoryRow{
			TSMS: now.Add(time.Duration(i) * time.Millisecond).UnixMilli(), DeviceID: "dev_meter",
			PointID: "pt_voltage", DataType: "uint16", ValueText: string(rune('1' + i)), Quality: "good",
		})
	}
	if err := store.InsertHistory(ctx, rows); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecordFault(ctx, storage.FaultEvent{
		TSMS: now.UnixMilli(), EntityType: "device", EntityID: "dev_meter", EventType: "offline",
		Severity: "warn", Message: "device stopped responding",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecordFault(ctx, storage.FaultEvent{
		TSMS: now.Add(-time.Minute).UnixMilli(), EntityType: "device", EntityID: "dev_meter",
		EventType: "offline", Severity: "warn", Message: "old fault", ResolvedAt: &now,
	}); err != nil {
		t.Fatal(err)
	}
	bus := event.NewBus(nil)
	t.Cleanup(bus.Close)
	handler := NewHandlerWithServices(&config.Bundle{}, nil, nil, nil, bus, "test", nil, store)

	get := func(path string, status int, dest any) {
		t.Helper()
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != status {
			t.Fatalf("GET %s = HTTP %d %s, want %d", path, res.Code, res.Body, status)
		}
		if dest != nil {
			if err := json.Unmarshal(res.Body.Bytes(), dest); err != nil {
				t.Fatalf("GET %s decode: %v: %s", path, err, res.Body)
			}
		}
	}

	var page storage.HistoryPage
	get("/api/v1/history?device_id=dev_meter&limit=1", http.StatusOK, &page)
	if len(page.Items) != 1 || page.Items[0].ValueText != "3" || !page.HasMore || page.NextCursor == "" {
		t.Fatalf("first history page = %+v", page)
	}
	get("/api/v1/history?device_id=dev_meter&limit=5&cursor="+page.NextCursor, http.StatusOK, &page)
	if len(page.Items) != 2 || page.HasMore || page.Items[0].ValueText != "2" || page.Items[1].ValueText != "1" {
		t.Fatalf("second history page = %+v", page)
	}
	get("/api/v1/history?start_ms=bad", http.StatusBadRequest, nil)
	get("/api/v1/history?start_ms=20&end_ms=10", http.StatusBadRequest, nil)

	var faults storage.FaultPage
	get("/api/v1/faults?entity_type=device&unresolved_only=true", http.StatusOK, &faults)
	if len(faults.Items) != 1 || faults.Items[0].Message != "device stopped responding" {
		t.Fatalf("unresolved fault page = %+v", faults)
	}
	var health struct {
		StorageDegraded bool `json:"storage_degraded"`
	}
	get("/api/v1/health", http.StatusOK, &health)
	if health.StorageDegraded {
		t.Fatal("healthy storage reported degraded")
	}
	store.SetDegraded(true)
	get("/api/v1/health", http.StatusOK, &health)
	if !health.StorageDegraded {
		t.Fatal("degraded storage was not exposed by health")
	}
	var metrics struct {
		StorageDegraded bool   `json:"storage_degraded"`
		HistoryWritten  uint64 `json:"history_written_total"`
	}
	get("/api/v1/metrics", http.StatusOK, &metrics)
	if !metrics.StorageDegraded || metrics.HistoryWritten != 0 {
		t.Fatalf("storage metrics = %+v", metrics)
	}
}
