package main

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestDeviceLifecycle(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "meter")
	run := func(ok bool, cmd, name string, opts ...string) {
		t.Helper()
		var logs bytes.Buffer
		args := append([]string{cmd, "-dir", dir, "-out", filepath.Join(root, name)}, opts...)
		if code := runDevice(t.Context(), args, &logs, &logs); (code == 0) != ok {
			t.Fatalf("%s: %d %s", cmd, code, logs.String())
		}
	}
	run(true, "init", "first.json")
	run(true, "validate", "draft.json")
	run(true, "simulate", "first")
	file := filepath.Join(dir, "template.json")
	original, e := os.ReadFile(file)
	if e != nil {
		t.Fatal(e)
	}
	bad := bytes.Replace(original, []byte(`"scale":0.1`), []byte(`"scale":1`), 1)
	if e = os.WriteFile(file, bad, 0600); e != nil {
		t.Fatal(e)
	}
	run(false, "test", "failed")
	if e = os.WriteFile(file, original, 0600); e != nil {
		t.Fatal(e)
	}
	run(true, "test", "fixed")
	run(true, "replay", "offline", "-recording", filepath.Join(root, "fixed/report.json"))
	run(true, "package", "evidence.zip")
	z, e := zip.OpenReader(filepath.Join(root, "evidence.zip"))
	if e != nil {
		t.Fatal(e)
	}
	defer z.Close()
	if len(z.File) != 10 {
		t.Fatal(len(z.File))
	}
	for _, name := range []string{"failed", "fixed", "offline"} {
		raw, e := os.ReadFile(filepath.Join(root, name, "report.json"))
		if e != nil {
			t.Fatal(e)
		}
		var r deviceReport
		if e = json.Unmarshal(raw, &r); e != nil {
			t.Fatal(e)
		}
		md, e := os.ReadFile(filepath.Join(root, name, "report.md"))
		if e != nil || !bytes.Equal(md, r.markdown()) {
			t.Fatal("report drift", e)
		}
		if name == "failed" && (!bytes.Contains(raw, []byte("2300 expected 230")) || len(r.Cases[0].Frames) == 0) {
			t.Fatal(string(raw))
		}
	}
}

func TestDeviceLibrary(t *testing.T) {
	root := t.TempDir()
	src, lib, file := filepath.Join(root, "source"), filepath.Join(root, "library"), filepath.Join(root, "test.zip")
	var log bytes.Buffer
	run := func(want bool, args ...string) {
		t.Helper()
		log.Reset()
		if code := runDevice(t.Context(), args, &log, &log); (code == 0) != want {
			t.Fatal(args, code, log.String())
		}
	}
	run(true, "init", "-dir", src)
	if e := os.WriteFile(filepath.Join(src, "authorization.json"), []byte("field-secret"), 0600); e != nil {
		t.Fatal(e)
	}
	run(true, "package", "-dir", src, "-out", file)
	for i := 0; i < 2; i++ {
		run(true, "package", "-import", file, "-library", lib)
	}
	dest := filepath.Join(lib, "synthetic", "basic-meter", "1.0.0")
	if _, e := os.Stat(filepath.Join(dest, "authorization.json")); !os.IsNotExist(e) {
		t.Fatal("exported authorization")
	}
	if e := os.WriteFile(filepath.Join(src, "business.lua"), []byte("return false"), 0600); e != nil {
		t.Fatal(e)
	}
	run(true, "package", "-dir", src, "-out", file)
	run(false, "package", "-import", file, "-library", lib)
	if !bytes.Contains(log.Bytes(), []byte("conflicting content")) {
		t.Fatal(log.String())
	}
}
