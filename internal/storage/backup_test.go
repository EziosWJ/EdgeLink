package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestBackupRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	payload := []byte(`{"schema_version":1,"system":{"node_id":"backup-test"}}`)
	revision, created, err := store.EnsureFirstRevision(ctx, 1, payload, "seed", time.Now())
	if err != nil || !created || revision != 1 {
		t.Fatalf("ensure first revision: revision=%d created=%v err=%v", revision, created, err)
	}
	if _, err := store.RecordFault(ctx, FaultEvent{
		EntityType: "channel", EntityID: "ch_a", EventType: "disconnected",
		Severity: "warning", Message: "test fault",
	}); err != nil {
		t.Fatal(err)
	}

	out := filepath.Join(t.TempDir(), "snapshot.db")
	info, err := Backup(ctx, store.Path(), out)
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	if info.ActiveRevision != 1 || info.Revisions != 1 || info.Faults != 1 || info.SizeBytes == 0 {
		t.Fatalf("backup info: %+v", info)
	}

	record, found, err := ReadRevisionFile(ctx, out, 0)
	if err != nil || !found {
		t.Fatalf("read backup revision: found=%v err=%v", found, err)
	}
	if record.Revision != 1 || string(record.Payload) != string(payload) || record.Status != RevisionStatusActive {
		t.Fatalf("backup revision: %+v", record)
	}

	restored, err := OpenPath(out)
	if err != nil {
		t.Fatalf("open backup as a data store: %v", err)
	}
	defer restored.Close()
	active, found, err := restored.ActiveRevision(ctx)
	if err != nil || !found || string(active.Payload) != string(payload) {
		t.Fatalf("active revision in backup: found=%v err=%v record=%+v", found, err, active)
	}
	faults, err := restored.QueryFaults(ctx, FaultQuery{Limit: 10})
	if err != nil || len(faults.Items) != 1 || faults.Items[0].Message != "test fault" {
		t.Fatalf("faults in backup: %+v err=%v", faults, err)
	}
}

func TestBackupRejectsExistingOutput(t *testing.T) {
	ctx := context.Background()
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	out := filepath.Join(t.TempDir(), "existing.db")
	if err := os.WriteFile(out, []byte("occupied"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Backup(ctx, store.Path(), out); err == nil {
		t.Fatal("backup over an existing file should fail")
	}
	data, err := os.ReadFile(out)
	if err != nil || string(data) != "occupied" {
		t.Fatalf("existing file was modified: %q err=%v", data, err)
	}
}

func TestBackupRejectsMissingSource(t *testing.T) {
	ctx := context.Background()
	if _, err := Backup(ctx, filepath.Join(t.TempDir(), "missing.db"), filepath.Join(t.TempDir(), "out.db")); err == nil {
		t.Fatal("backup of a missing database should fail")
	}
}

func TestReadRevisionFileSelection(t *testing.T) {
	ctx := context.Background()
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if _, found, err := ReadRevisionFile(ctx, store.Path(), 0); err != nil || found {
		t.Fatalf("empty database active revision: found=%v err=%v", found, err)
	}
	payload := []byte(`{"schema_version":1}`)
	if _, _, err := store.EnsureFirstRevision(ctx, 1, payload, "seed", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, found, err := ReadRevisionFile(ctx, store.Path(), 99); err != nil || found {
		t.Fatalf("missing revision: found=%v err=%v", found, err)
	}
	record, found, err := ReadRevisionFile(ctx, store.Path(), 1)
	if err != nil || !found || string(record.Payload) != string(payload) {
		t.Fatalf("revision 1: found=%v err=%v record=%+v", found, err, record)
	}
}
