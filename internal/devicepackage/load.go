// Package devicepackage validates untrusted source packages without running Lua
// or opening a transport.
package devicepackage

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/script"
	"golang.org/x/mod/semver"
)

type Manifest struct {
	SchemaVersion int      `json:"schema_version"`
	Manufacturer  string   `json:"manufacturer"`
	Model         string   `json:"model"`
	Version       string   `json:"package_version"`
	Protocol      string   `json:"protocol_version"`
	Firmware      []string `json:"firmware"`
	Capabilities  []string `json:"capabilities"`
	Requires      struct {
		Runtime  string   `json:"runtime"`
		Features []string `json:"features"`
	} `json:"requires"`
	StateVersion int `json:"state_version"`
}

type Runtime struct {
	Version  string
	Features []string
	Firmware string
}

type Package struct {
	renames  []config.StateRename
	files    map[string][]byte
	Manifest Manifest
	Digest   [32]byte
	Warnings []string
	template config.DeviceTemplate
}

func (p *Package) Compare(other *Package) (bool, error) {
	a, b := p.Manifest, other.Manifest
	if a.Manufacturer != b.Manufacturer || a.Model != b.Model || a.Version != b.Version {
		return false, nil
	}
	if p.Digest != other.Digest {
		return false, fmt.Errorf("manifest.json.package_version: conflicting content for %s/%s/%s", a.Manufacturer, a.Model, a.Version)
	}
	return true, nil
}

func validVersion(s string) bool {
	core, _, _ := strings.Cut(s, "-")
	core, _, _ = strings.Cut(core, "+")
	return strings.Count(core, ".") == 2 && semver.IsValid("v"+s)
}

func (m Manifest) check(r Runtime) error {
	if m.SchemaVersion != 1 || m.StateVersion < 1 {
		return fmt.Errorf("invalid schema_version or state_version")
	}
	for key, s := range map[string]string{"manufacturer": m.Manufacturer, "model": m.Model} {
		if strings.TrimSpace(s) == "" || s == "." || s == ".." || strings.ContainsAny(s, "/\\:\x00") {
			return fmt.Errorf("invalid %s", key)
		}
	}
	if !validVersion(m.Version) {
		return fmt.Errorf("invalid package_version")
	}
	if strings.TrimSpace(m.Protocol) == "" || len(m.Firmware) == 0 || len(m.Capabilities) == 0 || m.Requires.Features == nil {
		return fmt.Errorf("protocol_version, firmware, capabilities and requires.features required")
	}
	min, ok := strings.CutPrefix(m.Requires.Runtime, ">=")
	if !ok || !validVersion(min) || !validVersion(r.Version) || semver.Compare("v"+r.Version, "v"+min) < 0 {
		return fmt.Errorf("requires.runtime %q incompatible with %q", m.Requires.Runtime, r.Version)
	}
	for field, values := range map[string][]string{"firmware": m.Firmware, "capabilities": m.Capabilities, "requires.features": m.Requires.Features} {
		seen := map[string]bool{}
		for _, v := range values {
			if strings.TrimSpace(v) == "" || seen[v] {
				return fmt.Errorf("%s: empty or repeated %q", field, v)
			}
			seen[v] = true
			if field == "capabilities" && !slices.Contains([]string{"realtime", "event_history", "fault_history", "inspection"}, v) {
				return fmt.Errorf("capabilities: unknown %q", v)
			}
			if field == "requires.features" && !slices.Contains(r.Features, v) {
				return fmt.Errorf("requires.features: missing %q", v)
			}
		}
	}
	return nil
}

func readFiles(dir string) (map[string][]byte, [32]byte, error) {
	var digest [32]byte
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, digest, err
	}
	defer root.Close()
	files := map[string][]byte{}
	h := sha256.New()
	var remaining int64 = 16 << 20
	err = fs.WalkDir(root.FS(), ".", func(name string, d fs.DirEntry, e error) error {
		if e != nil {
			return e
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%s: expected regular file", name)
		}
		if !slices.Contains(sourceNames, name) && name != "report.json" && name != "report.md" {
			return nil
		}
		f, e := root.Open(name)
		if e != nil {
			return e
		}
		defer f.Close()
		data, e := io.ReadAll(io.LimitReader(f, remaining+1))
		if e != nil {
			return e
		}
		remaining -= int64(len(data))
		if remaining < 0 {
			return fmt.Errorf("%s: package exceeds 16 MiB", name)
		}
		if slices.Contains(sourceNames, name) {
			fmt.Fprintf(h, "%d:%s%d:", len(name), name, len(data))
			h.Write(data)
		}
		files[name] = data
		return nil
	})
	copy(digest[:], h.Sum(nil))
	return files, digest, err
}

func decode(data []byte, out any) error {
	if !utf8.Valid(data) || !json.Valid(data) {
		return fmt.Errorf("missing or invalid JSON")
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	return d.Decode(out)
}

func Load(dir string, r Runtime) (*Package, error) {
	files, digest, err := readFiles(dir)
	if err != nil {
		return nil, err
	}
	p := &Package{Digest: digest, files: files}
	if err = validateDocuments(files); err != nil {
		return nil, err
	}
	if err = decode(files["manifest.json"], &p.Manifest); err == nil {
		err = p.Manifest.check(r)
	}
	if err != nil {
		return nil, fmt.Errorf("manifest.json: %w", err)
	}
	if len(bytes.TrimSpace(files["protocol.md"])) == 0 {
		return nil, fmt.Errorf("protocol.md: missing evidence")
	}
	if !slices.Contains(p.Manifest.Firmware, r.Firmware) {
		p.Warnings = append(p.Warnings, "manifest.json.firmware: applicability unverified")
	}
	var raw struct {
		config.DeviceTemplate
		Scripts []struct {
			config.Script
			File string `json:"source_file"`
		} `json:"scripts"`
	}
	if err = decode(files["template.json"], &raw); err != nil {
		return nil, fmt.Errorf("template.json: %w", err)
	}
	if data, ok := files["migration.json"]; ok {
		if err = decode(data, &p.renames); err != nil {
			return nil, fmt.Errorf("migration.json: %w", err)
		}
	}
	p.template = raw.DeviceTemplate
	for i, s := range raw.Scripts {
		if s.File != "business.lua" || s.Source != "" {
			return nil, fmt.Errorf("template.json.scripts[%d].source_file: expected business.lua without inline source", i)
		}
		src := files[s.File]
		if len(bytes.TrimSpace(src)) == 0 || !utf8.Valid(src) {
			return nil, fmt.Errorf("%s: missing or invalid source", s.File)
		}
		s.Source = string(src)
		if err = checkLua(s.Source, p.template, r); err != nil {
			return nil, fmt.Errorf("business.lua: %w", err)
		}
		p.template.Scripts = append(p.template.Scripts, s.Script)
	}
	if issues := p.Draft().Validate(); len(issues) > 0 {
		return nil, fmt.Errorf("template.json: %s: %s", issues[0].Path, issues[0].Message)
	}
	regs, err := registerMap(files)
	if err != nil {
		return nil, fmt.Errorf("simulator/registers.json: %w", err)
	}
	for i, t := range p.template.Tasks {
		if err = regs.read(t.StartAddress, t.Quantity); err != nil {
			return nil, fmt.Errorf("template.json.tasks[%d]: %w", i, err)
		}
	}
	behavior := files["simulator/behavior.lua"]
	if len(bytes.TrimSpace(behavior)) == 0 || !utf8.Valid(behavior) {
		return nil, fmt.Errorf("simulator/behavior.lua: missing or invalid source")
	}
	if err = script.ValidateSource(string(behavior), "simulator/behavior.lua"); err != nil {
		return nil, fmt.Errorf("simulator/behavior.lua: %w", err)
	}
	for i, c := range p.template.ControlTemplates {
		if err = control.Preflight(c, func(s config.ControlStep, req modbus.Request) error { return regs.check(c, s, req) }); err != nil {
			return nil, fmt.Errorf("template.json.control_templates[%d].%w", i, err)
		}
		for _, steps := range [][]config.ControlStep{c.Steps, c.CleanupSteps} {
			for _, step := range steps {
				if step.Type == "modbus_write" {
					p.Warnings = append(p.Warnings, fmt.Sprintf("%s.%s: FC%d write at %d requires separate authorization", c.ID, step.ID, step.FunctionCode, *step.Address))
				}
			}
		}
	}
	return p, nil
}

// Draft returns a disconnected bundle. Deployment must supply transport,
// station and permissions independently.
func (p *Package) Draft() config.Bundle {
	t := p.template
	return config.Bundle{SchemaVersion: 1, Revision: 1, System: config.System{NodeID: "draft", HistoryRetentionDays: 7, HistoryMaxMB: 256, ForwardQueueMaxMB: 64, DiagRingCapacity: 2000},
		Templates: []config.DeviceTemplate{t},
		Channels:  []config.Channel{{ID: "draft_channel", Name: "Draft", Mode: "tcp", Network: &config.Network{Host: "127.0.0.1", Port: 1}}},
		Devices:   []config.DeviceInstance{{PackageVersion: p.Manifest.Version, StateVersion: p.Manifest.StateVersion, StateRenames: p.renames, ID: "draft_device", Name: t.Name, ChannelID: "draft_channel", SlaveID: 1, TemplateID: t.ID, TemplateVersion: t.Version}}}
}

// File returns the exact bytes validated at load, even if the source directory changes.
func (p *Package) File(name string) []byte { return bytes.Clone(p.files[name]) }

// CurrentRuntime is the offline package ABI, independent of the release tag.
func CurrentRuntime() Runtime {
	return Runtime{Version: "1.0.0", Features: strings.Fields("control.execute control.await state.load state.save record.save record.commit record.exists record.query record.checkpoint schedule.daily schedule.every history.sync")}
}
