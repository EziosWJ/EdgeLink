package devicepackage

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
)

var sourceNames = []string{"migration.json", "manifest.json", "template.json", "protocol.md", "README.md", "business.lua", "simulator/registers.json", "simulator/behavior.lua", "tests/scenarios.json"}

// Archive never walks a deployment directory or copies unlisted files.
func (p *Package) Archive(raw, md []byte) ([]byte, error) {
	var buf bytes.Buffer
	z := zip.NewWriter(&buf)
	for _, name := range append(slices.Clone(sourceNames), "report.json", "report.md") {
		data := p.files[name]
		switch name {
		case "report.json":
			data = raw
		case "report.md":
			data = md
		}
		if len(data) == 0 && name != "business.lua" && name != "migration.json" {
			return nil, fmt.Errorf("missing %s", name)
		}
		if len(data) == 0 {
			continue
		}
		w, err := z.Create(name)
		if err != nil {
			return nil, err
		}
		if _, err = w.Write(data); err != nil {
			return nil, err
		}
	}
	if err := z.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Import checks the source and report in a private staging directory before
// atomically making a new immutable library entry visible. No runtime is started.
func Import(library, path string, r Runtime) (string, error) {
	archive, err := zip.OpenReader(path)
	if err != nil {
		return "", err
	}
	defer archive.Close()
	if err = os.MkdirAll(library, 0700); err != nil {
		return "", err
	}
	stage, err := os.MkdirTemp(library, ".import-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(stage)
	seen := map[string]bool{}
	var left int64 = 16 << 20
	for _, f := range archive.File {
		name := f.Name
		if seen[name] || !f.Mode().IsRegular() || (!slices.Contains(sourceNames, name) && name != "report.md" && name != "report.json") {
			return "", fmt.Errorf("unexpected archive entry %q", name)
		}
		seen[name] = true
		rc, e := f.Open()
		if e != nil {
			return "", e
		}
		data, e := io.ReadAll(io.LimitReader(rc, left+1))
		rc.Close()
		if e != nil {
			return "", e
		}
		left -= int64(len(data))
		if left < 0 {
			return "", fmt.Errorf("archive too large")
		}
		dst := filepath.Join(stage, name)
		if e = os.MkdirAll(filepath.Dir(dst), 0700); e != nil {
			return "", e
		}
		if e = os.WriteFile(dst, data, 0600); e != nil {
			return "", e
		}
	}
	p, err := Load(stage, r)
	if err != nil {
		return "", err
	}
	var report struct {
		Digest     string
		Manifest   Manifest
		Cases      []struct{ ID, Status string }
		Counts     map[string]int
		Mode       string
		Unverified []string
	}
	if err = json.Unmarshal(p.files["report.json"], &report); err != nil {
		return "", err
	}
	var cases []struct{ ID string }
	if err = json.Unmarshal(p.files["tests/scenarios.json"], &cases); err != nil {
		return "", err
	}
	if len(report.Cases) != len(cases) || report.Counts["pass"] != len(cases) || report.Mode != "simulation" || len(report.Unverified) != 0 {
		return "", fmt.Errorf("incomplete simulation report")
	}
	for i, c := range cases {
		if c.ID != report.Cases[i].ID || report.Cases[i].Status != "pass" {
			return "", fmt.Errorf("missing pass for %s", c.ID)
		}
	}
	a, b := p.Manifest, report.Manifest
	if len(p.files["report.md"]) == 0 || !reflect.DeepEqual(a, b) || report.Digest != fmt.Sprintf("%x", p.Digest) {
		return "", fmt.Errorf("report does not match package")
	}
	parent := library
	for _, part := range []string{a.Manufacturer, a.Model} {
		parent = filepath.Join(parent, part)
		if err = os.Mkdir(parent, 0700); err != nil && !os.IsExist(err) {
			return "", err
		}
		info, e := os.Lstat(parent)
		if e != nil || !info.IsDir() {
			return "", fmt.Errorf("invalid library directory %s", parent)
		}
	}
	dest := filepath.Join(parent, a.Version)
	if err = os.Rename(stage, dest); err == nil {
		return dest, nil
	}
	info, e := os.Lstat(dest)
	if e != nil || !info.IsDir() {
		return "", err
	}
	old, e := Load(dest, r)
	if e != nil {
		return "", e
	}
	same, e := old.Compare(p)
	if e != nil {
		return "", e
	}
	if !same {
		return "", fmt.Errorf("library identity conflict")
	}
	return dest, nil
}
