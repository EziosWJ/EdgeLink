package devicepackage

import (
	"os"
	"strings"
	"testing"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

var host = Runtime{Version: "1.0.0"}

func fixture(t *testing.T) string {
	t.Helper()
	b, e := config.Load("../../examples/modbussim-feeder-iiia-config.json")
	if e != nil {
		t.Fatal(e)
	}
	if issues := b.Validate(); len(issues) > 0 {
		t.Fatal(issues)
	}
	dir := t.TempDir()
	if e = os.CopyFS(dir, os.DirFS("../../examples/devices/feeder-iiia")); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(dir+"/business.lua", []byte("return true"), 0600); e != nil {
		t.Fatal(e)
	}
	return dir
}

func TestDraft(t *testing.T) {
	dir := fixture(t)
	p, e := Load(dir, host)
	if e != nil {
		t.Fatal(e)
	}
	b := p.Draft()
	if b.Devices[0].Enabled || b.Channels[0].Enabled || b.Templates[0].Scripts[0].Source != "return true" {
		t.Fatal("unsafe or unbound draft")
	}
	if same, err := p.Compare(p); !same || err != nil {
		t.Fatal(err)
	}
	if e = os.WriteFile(dir+"/business.lua", []byte("return false"), 0600); e != nil {
		t.Fatal(e)
	}
	q, e := Load(dir, host)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = p.Compare(q); e == nil {
		t.Fatal("accepted version collision")
	}
}

func TestIIIA(t *testing.T) {
	p, e := Load("../../examples/devices/feeder-iiia", host)
	if e != nil {
		t.Fatal(e)
	}
	b := p.Draft()
	raw, e := b.Export()
	if e != nil {
		t.Fatal(e)
	}
	file := t.TempDir() + "/config.json"

	if e = os.WriteFile(file, raw, 0600); e != nil {
		t.Fatal(e)
	}
	restored, e := config.Load(file)
	if e != nil {
		t.Fatal(e)
	}
	if issues := restored.Validate(); len(issues) > 0 {
		t.Fatal(issues)
	}
	if !strings.Contains(restored.Templates[0].Scripts[0].Source, "current_fault_code") || strings.Contains(string(raw), "source_file") {
		t.Fatal("missing inline script")
	}
	if len(p.Warnings) < 2 {
		t.Fatal(p.Warnings)
	}
	t.Logf("digest=%x warnings=%v", p.Digest, p.Warnings)
}

func TestRejected(t *testing.T) {
	for _, tc := range []struct{ file, old, new, want string }{
		{"business.lua", "return true", "if then", "business.lua"},
		{"business.lua", "return true", "point.get('missing')", "line 1"},
		{"business.lua", "return true", "control.execute('missing', {})", "line 1"},
		{"business.lua", "return true", "control['await']('query_fault', {})", "control.await"},
		{"manifest.json", ">=1.0.0", ">=2.0.0", "requires.runtime"},
		{"manifest.json", `"features": []`, `"features": ["record.save"]`, "requires.features"},
		{"template.json", "business.lua", "../business.lua", "source_file"},
		{"template.json", "params.index", "params.missing", "steps[0]"},
		{"template.json", `"max": 0`, `"max": 1`, "allowed_values"},
		{"template.json", `"address": 8120`, `"address": 8121`, "not writable"},
		{"template.json", "current_fault_code", "missing_point", "template.json"},
		{"simulator/registers.json", `"address": 8121`, `"address": 8120`, "overlapping"},
	} {
		t.Run(tc.new, func(t *testing.T) {
			dir := fixture(t)
			file := dir + "/" + tc.file
			data, e := os.ReadFile(file)
			if e != nil {
				t.Fatal(e)
			}
			next := strings.Replace(string(data), tc.old, tc.new, 1)
			if next == string(data) {
				t.Fatal("fixture mismatch")
			}
			if e = os.WriteFile(file, []byte(next), 0600); e != nil {
				t.Fatal(e)
			}
			if _, e = Load(dir, host); e == nil || !strings.Contains(e.Error(), tc.want) {
				t.Fatalf("want %q got %v", tc.want, e)
			}
		})
	}
}

func TestEscape(t *testing.T) {
	dir := fixture(t)
	if e := os.Symlink("../outside", dir+"/link"); e != nil {
		t.Skip(e)
	}
	if _, e := Load(dir, host); e == nil || !strings.Contains(e.Error(), "link") {
		t.Fatal(e)
	}
}
