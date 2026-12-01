package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/control"
)

func TestAuditStorePersistsAcrossReopenAndDeduplicates(t *testing.T) {
	dir := t.TempDir()
	first, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	audit := NewAuditStore(first)
	created := time.UnixMilli(time.Now().UnixMilli()).UTC()
	record := control.Execution{
		ExecID: "exec-1", IdempotencyKey: "key-1", Source: "api", DeviceID: "dev_meter",
		ControlTemplateID: "ctrl_set", ParamsJSON: json.RawMessage(`{"value":7}`),
		Status: control.StatusAccepted, CreatedAt: created, Steps: []control.StepResult{},
	}
	stored, isNew, err := audit.Create(record)
	if err != nil || !isNew || stored.ExecID != "exec-1" {
		t.Fatalf("create = %+v, %t, %v", stored, isNew, err)
	}
	finished := created.Add(time.Second)
	record.Status = control.StatusSucceeded
	record.Result = "read_back_confirmed"
	record.CreatedAt = created
	record.FinishedAt = &finished
	record.Steps = []control.StepResult{{
		StepID: "write", Type: "modbus_write", Status: control.StatusSucceeded,
		StartedAt: created, FinishedAt: finished, RawTXHex: "06000a0007", RawRXHex: "06000a0007",
	}}
	if err := audit.Update(record); err != nil {
		t.Fatal(err)
	}

	duplicate := record
	duplicate.ExecID = "exec-2"
	stored, isNew, err = audit.Create(duplicate)
	if err != nil || isNew || stored.ExecID != "exec-1" || stored.Status != control.StatusSucceeded {
		t.Fatalf("idempotent duplicate = %+v, %t, %v", stored, isNew, err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	reopened := NewAuditStore(second)
	got, found, err := reopened.Get("exec-1")
	if err != nil || !found {
		t.Fatalf("get after reopen = %+v, %t, %v", got, found, err)
	}
	if got.Status != control.StatusSucceeded || got.Result != "read_back_confirmed" ||
		got.IdempotencyKey != "key-1" || string(got.ParamsJSON) != `{"value":7}` ||
		got.FinishedAt == nil || !got.FinishedAt.Equal(finished) ||
		len(got.Steps) != 1 || got.Steps[0].RawTXHex != "06000a0007" {
		t.Fatalf("reopened audit record = %+v", got)
	}
	byKey, found, err := reopened.ByIdempotencyKey("key-1")
	if err != nil || !found || byKey.ExecID != "exec-1" {
		t.Fatalf("idempotency lookup after reopen = %+v, %t, %v", byKey, found, err)
	}
	all, err := reopened.List()
	if err != nil || len(all) != 1 {
		t.Fatalf("list after reopen = %+v, %v", all, err)
	}
}

func TestAuditStoreMarksDegradedWhenDatabaseCannotGrow(t *testing.T) {
	store := openTestStorage(t)
	var pages int64
	if err := store.write.QueryRow("PRAGMA page_count").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := store.write.Exec(fmt.Sprintf("PRAGMA max_page_count = %d", pages)); err != nil {
		t.Fatal(err)
	}
	record := control.Execution{
		ExecID: "exec-full", Source: "api", DeviceID: "dev", ControlTemplateID: "ctrl",
		ParamsJSON: json.RawMessage(`{"pad":"` + strings.Repeat("x", 1<<20) + `"}`),
		Status:     control.StatusAccepted, CreatedAt: time.Now(),
	}
	if _, _, err := NewAuditStore(store).Create(record); err == nil {
		t.Fatal("audit write succeeded although the database could not grow")
	}
	if !store.Degraded() {
		t.Fatal("SQLITE_FULL did not mark storage degraded")
	}
	if err := store.InsertHistory(context.Background(), []HistoryRow{{
		TSMS: time.Now().UnixMilli(), DeviceID: "dev", PointID: "pt", DataType: "uint16",
		ValueText: strings.Repeat("x", 1<<20), Quality: "good",
	}}); err == nil {
		t.Fatal("history write succeeded although the database could not grow")
	}
}

func TestFaultStoreRecordsResolvesAndPages(t *testing.T) {
	store := openTestStorage(t)
	ctx := context.Background()
	base := time.UnixMilli(time.Now().UnixMilli()).UTC()
	for i := 0; i < 2; i++ {
		if _, err := store.RecordFault(ctx, FaultEvent{
			TSMS:       base.Add(time.Duration(i) * time.Millisecond).UnixMilli(),
			EntityType: "device", EntityID: "dev_meter", EventType: "offline",
			Severity: "warn", Message: "device stopped responding",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.RecordFault(ctx, FaultEvent{
		TSMS: base.Add(2 * time.Millisecond).UnixMilli(), EntityType: "storage", EntityID: FileName,
		EventType: "disk_low", Severity: "warn", Message: "low disk",
	}); err != nil {
		t.Fatal(err)
	}
	if resolved, err := store.ResolveOpenFaults(ctx, "device", "dev_meter", base.Add(time.Second)); err != nil || resolved != 2 {
		t.Fatalf("resolve open faults = %d, %v", resolved, err)
	}
	unresolved, err := store.QueryFaults(ctx, FaultQuery{EntityType: "device", UnresolvedOnly: true})
	if err != nil || len(unresolved.Items) != 0 {
		t.Fatalf("unresolved device faults = %+v, %v", unresolved, err)
	}
	page, err := store.QueryFaults(ctx, FaultQuery{EntityType: "device", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || !page.HasMore || page.NextCursor == "" || page.Items[0].ResolvedAt == nil {
		t.Fatalf("first fault page = %+v", page)
	}
	next, err := store.QueryFaults(ctx, FaultQuery{EntityType: "device", Limit: 1, Cursor: page.Items[0].ID})
	if err != nil || len(next.Items) != 1 || next.HasMore || next.Items[0].ID >= page.Items[0].ID {
		t.Fatalf("second fault page = %+v, %v", next, err)
	}
}
