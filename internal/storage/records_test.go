package storage

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestRecordRecovery(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	a := Scope{Device: "a", Script: "sync", Version: "1"}
	c := RecordCommit{Identity: "id", Next: "one"}
	if err = s.Record(ctx, a, "fault", 3, &c); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.Record(ctx, a, "fault", 3, &c); !errors.Is(err, ErrCheckpoint) {
		t.Fatal(err)
	}
	b := a
	b.Device = "b"
	if err = s.Record(ctx, b, "fault", 4, &c); err != nil {
		t.Fatal(err)
	}
	c.Expected = "one"
	c.Next = "two"
	if err = s.Record(ctx, a, "fault", 4, &c); !errors.Is(err, ErrIdentity) {
		t.Fatal(err)
	}
	if err = s.Record(ctx, a, "fault", 3, &c); err != nil {
		t.Fatal(err)
	}
	if _, err = s.write.Exec("CREATE TRIGGER fail_progress BEFORE UPDATE ON device_state BEGIN SELECT RAISE(ABORT,'disk full'); END"); err != nil {
		t.Fatal(err)
	}
	c = RecordCommit{Identity: "new", Expected: "two", Next: "three"}
	if err = s.Record(ctx, a, "fault", 5, &c); err == nil {
		t.Fatal("expected rollback")
	}
	if v, _, e := s.State(ctx, a, "fault", true); e != nil || v != "two" {
		t.Fatal(v, e)
	}
	if rows, _, e := s.Records(ctx, "a", "fault", RecordFilter{}); e != nil || len(rows) != 1 {
		t.Fatal(rows, e)
	}
}

func TestRealSQLiteFull(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var pages int
	if err = s.write.QueryRow("PRAGMA page_count").Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err = s.write.Exec(fmt.Sprintf("PRAGMA max_page_count=%d", pages)); err != nil {
		t.Fatal(err)
	}
	a := Scope{Device: "meter", Script: "sync"}
	err = s.Record(t.Context(), a, "fault", strings.Repeat("a", 1<<20), &RecordCommit{Next: 1})
	if !isFullError(err) {
		t.Fatalf("expected SQLITE_FULL: %v", err)
	}
	if _, ok, e := s.State(t.Context(), a, "fault", true); e != nil || ok {
		t.Fatal(ok, e)
	}
}

func TestInterruptedCommit(t *testing.T) {
	a := Scope{Device: "meter", Script: "sync"}
	if dir := os.Getenv("EDGELINK_RECORD_CHILD"); dir != "" {
		s, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if os.Getenv("EDGELINK_PHASE") == "before" {
			tx, _, err := s.beginWrite(t.Context(), false)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec("INSERT INTO device_records(device,kind,package_version,data_version,collected_ms,payload) VALUES('meter','fault','1',1,1,'3')"); err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec(saveSQL, "meter", "sync", true, "fault", "1"); err != nil {
				t.Fatal(err)
			}
		} else if err = s.Record(t.Context(), a, "fault", 3, &RecordCommit{Next: 1, Identity: "one"}); err != nil {
			t.Fatal(err)
		}
		os.Exit(27)
	}
	for _, phase := range []string{"before", "after"} {
		dir := t.TempDir()
		cmd := exec.Command(os.Args[0], "-test.run=^TestInterruptedCommit$")
		cmd.Env = append(os.Environ(), "EDGELINK_RECORD_CHILD="+dir, "EDGELINK_PHASE="+phase)
		out, err := cmd.CombinedOutput()
		if err == nil || cmd.ProcessState.ExitCode() != 27 {
			t.Fatalf("%s %v", out, err)
		}
		s, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		_, ok, err := s.State(t.Context(), a, "fault", true)
		if err != nil || ok != (phase == "after") {
			t.Fatal(phase, ok, err)
		}
		rows, _, err := s.Records(t.Context(), "meter", "fault", RecordFilter{})
		if err != nil || len(rows) > 1 || (len(rows) == 1) != ok {
			t.Fatal(phase, rows, err)
		}
		s.Close()
	}
}

func TestRecordQuotaPreservesCheckpoint(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	a := Scope{Device: "meter", Script: "sync"}
	ctx := t.Context()
	if err = s.Record(ctx, a, "fault", 1, &RecordCommit{Next: "one", Identity: "A"}); err != nil {
		t.Fatal(err)
	}
	if err = s.Record(ctx, a, "fault", 2, nil); err != nil {
		t.Fatal(err)
	}
	if err = s.pruneRecords(ctx, "fault", RecordQuota{Age: time.Hour, Rows: 1}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if ok, e := s.RecordExists(ctx, a.Device, "fault", "A"); ok || e != nil {
		t.Fatal(ok, e)
	}
	if cp, ok, e := s.State(ctx, a, "fault", true); !ok || e != nil || cp != "one" {
		t.Fatal(cp, e)
	}
}
