package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func TestValidateCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"validate", "-config", "../../examples/basic-config.json"}, &stdout, &stderr); code != 0 {
		t.Fatalf("valid config exit=%d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "valid") {
		t.Fatalf("stdout = %q", stdout.String())
	}

	invalid := filepath.Join(t.TempDir(), "invalid.json")
	// Two channels share an id, which is a publish-blocking error.
	content := `{"schema_version":1,"channels":[
		{"id":"ch_a","enabled":true,"mode":"tcp","network":{"host":"127.0.0.1","port":1502}},
		{"id":"ch_a","enabled":true,"mode":"tcp","network":{"host":"127.0.0.1","port":1503}}]}`
	if err := os.WriteFile(invalid, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), []string{"validate", "-config", invalid}, &stdout, &stderr); code != 1 {
		t.Fatalf("invalid config exit=%d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "error:") {
		t.Fatalf("stderr = %q", stderr.String())
	}

	if code := run(context.Background(), []string{"validate"}, &stdout, &stderr); code != 2 {
		t.Fatalf("missing -config exit=%d, want 2", code)
	}
}

func TestExportConfigFromFile(t *testing.T) {
	out := filepath.Join(t.TempDir(), "export.json")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"export-config", "-config", "../../examples/basic-config.json", "-out", out},
		&stdout, &stderr)
	if code != 0 {
		t.Fatalf("export exit=%d stderr=%s", code, stderr.String())
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var bundle struct {
		SchemaVersion int `json:"schema_version"`
		Channels      []struct {
			ID string `json:"id"`
		} `json:"channels"`
	}
	if err := json.Unmarshal(data, &bundle); err != nil {
		t.Fatalf("export is not JSON: %v", err)
	}
	if bundle.SchemaVersion != 1 || len(bundle.Channels) != 1 || bundle.Channels[0].ID != "ch_tcp" {
		t.Fatalf("exported bundle: %+v", bundle)
	}
}

func TestBackupCommandAndExportFromDatabase(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile("../../examples/basic-config.json")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.EnsureFirstRevision(ctx, 1, payload, "seed", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	backup := filepath.Join(t.TempDir(), "hot.db")
	var stdout, stderr bytes.Buffer
	if code := run(ctx, []string{"backup", "-db", dir, "-out", backup}, &stdout, &stderr); code != 0 {
		t.Fatalf("backup exit=%d stderr=%s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "backup written") {
		t.Fatalf("stdout = %q", stdout.String())
	}
	if _, err := os.Stat(backup); err != nil {
		t.Fatalf("backup file: %v", err)
	}

	stdout.Reset()
	stderr.Reset()
	if code := run(ctx, []string{"export-config", "-data", dir}, &stdout, &stderr); code != 0 {
		t.Fatalf("export exit=%d stderr=%s", code, stderr.String())
	}
	var exported struct {
		Revision int `json:"revision"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &exported); err != nil {
		t.Fatalf("stdout is not JSON: %v\n%s", err, stdout.String())
	}
	if exported.Revision != 1 {
		t.Fatalf("exported revision = %d, want 1", exported.Revision)
	}

	// Exporting from the backup must work without touching the source data dir.
	stdout.Reset()
	if code := run(ctx, []string{"export-config", "-db", backup}, &stdout, &stderr); code != 0 {
		t.Fatalf("export from backup exit=%d stderr=%s", code, stderr.String())
	}
}

func TestUnknownCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"frobnicate"}, &stdout, &stderr); code != 2 {
		t.Fatalf("unknown command exit=%d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "unknown command") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}
