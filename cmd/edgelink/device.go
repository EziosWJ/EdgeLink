package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/EziosWJ/EdgeLink/examples/devices"
	"github.com/EziosWJ/EdgeLink/internal/devicepackage"
	"github.com/EziosWJ/EdgeLink/internal/devicesim"
)

type deviceReport struct {
	Unverified  []string               `json:"unverified,omitempty"`
	Manifest    devicepackage.Manifest `json:"manifest"`
	Digest      string                 `json:"digest"`
	Environment string                 `json:"environment"`
	Mode        string                 `json:"mode"`
	Transport   string                 `json:"transport"`
	Counts      map[string]int         `json:"counts"`
	Field       string                 `json:"field_validation"`
	Warnings    []string               `json:"warnings"`
	Cases       []devicesim.Result     `json:"cases"`
}

func (r deviceReport) markdown() []byte {
	var b bytes.Buffer
	fmt.Fprintf(&b, "# %s / %s · %s\n\n协议 %s · %s · %s · %s\n\n", r.Manifest.Manufacturer, r.Manifest.Model, r.Manifest.Version, r.Manifest.Protocol, r.Environment, r.Mode, r.Transport)
	fmt.Fprintf(&b, "共 %d 项，pass %d，fail %d，blocked %d，not_run %d。实机未执行。\n\n", len(r.Cases), r.Counts["pass"], r.Counts["fail"], r.Counts["blocked"], r.Counts["not_run"])
	for _, w := range r.Warnings {
		fmt.Fprintf(&b, "- %s\n", w)
	}
	for i, c := range r.Cases {
		fmt.Fprintf(&b, "\n## %s · %s\n\n%s · report.json#/cases/%d · %d 帧\n\n%s\n", c.ID, c.Status, c.Source, i, len(c.Frames), c.Message)
		raw, _ := json.Marshal(c.Expected)
		actual, _ := json.Marshal(c.Fields)
		fmt.Fprintf(&b, "\n预期 `%s`\n\n实际字段 `%s`\n", raw, actual)
	}
	return b.Bytes()
}

func runDevice(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fail := func(code string, e error) int {
		json.NewEncoder(stderr).Encode(map[string]string{"code": code, "message": e.Error()})
		return 1
	}
	if len(args) == 0 || args[0] == "-help" || args[0] == "--help" {
		fmt.Fprintln(stdout, commandUsage)
		return 0
	}
	cmd := args[0]
	flags := flag.NewFlagSet("device "+cmd, flag.ContinueOnError)
	flags.SetOutput(stderr)
	inputZip := flags.String("import", "", "import a delivery ZIP into -library without activation")
	library := flags.String("library", "", "local version library")
	dir := flags.String("dir", ".", "source package")
	out := flags.String("out", "", "draft JSON, report directory or zip path")
	mode := flags.String("transport", "rtu", "tcp (loopback) or rtu (Linux PTY)")
	input := flags.String("recording", "", "authorized report.json for offline replay")
	fault := flags.String("fault", "", "inject timeout, late, corrupt, disconnect, exception, duplicate or overwrite")
	at := flags.Int("frame", 1, "one-based fault location")
	only := flags.String("case", "", "run a single scenario")
	if e := flags.Parse(args[1:]); e != nil {
		if e == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		return fail("arguments", fmt.Errorf("unexpected arguments"))
	}
	switch cmd {
	case "init":
		if err := os.MkdirAll(*dir, 0755); err != nil {
			return fail("init", err)
		}
		entries, err := os.ReadDir(*dir)
		if err != nil {
			return fail("init", err)
		}
		if len(entries) != 0 {
			return fail("init", fmt.Errorf("directory must be empty"))
		}
		src, err := fs.Sub(devices.Starter, "basic-meter")
		if err != nil {
			return fail("init", err)
		}
		if err = os.CopyFS(*dir, src); err != nil {
			return fail("init", err)
		}
	case "validate", "test", "simulate", "replay", "package":
	default:
		return fail("arguments", fmt.Errorf("unknown device command %q", cmd))
	}
	host := devicepackage.CurrentRuntime()
	if *inputZip != "" {
		if cmd != "package" || *library == "" {
			return fail("arguments", fmt.Errorf("use device package -import FILE -library DIR"))
		}
		path, err := devicepackage.Import(*library, *inputZip, host)
		if err != nil {
			return fail("import", err)
		}
		json.NewEncoder(stdout).Encode(map[string]string{"installed": path})
		return 0
	}
	p, err := devicepackage.Load(*dir, host)
	if err != nil {
		return fail("configuration", err)
	}
	if cmd == "validate" || cmd == "init" {
		if *out != "" {
			raw, e := p.Draft().Export()
			if e != nil {
				return fail("draft", e)
			}
			if e = writeFileAtomic(*out, raw); e != nil {
				return fail("draft", e)
			}
		}
		json.NewEncoder(stdout).Encode(map[string]any{"manifest": p.Manifest, "warnings": p.Warnings, "digest": fmt.Sprintf("%x", p.Digest)})
		return 0
	}
	if *out == "" {
		return fail("arguments", fmt.Errorf("-out required"))
	}
	if cmd == "package" && (*only != "" || *fault != "") {
		return fail("arguments", fmt.Errorf("packaging requires a complete clean simulation"))
	}
	cases, err := devicesim.Cases(p)
	if err != nil {
		return fail("scenarios", err)
	}
	report := deviceReport{Manifest: p.Manifest, Digest: fmt.Sprintf("%x", p.Digest), Mode: "simulation", Transport: *mode, Environment: runtime.GOOS + "/" + runtime.GOARCH + " " + runtime.Version(), Warnings: p.Warnings, Field: "not_run", Counts: map[string]int{"pass": 0, "fail": 0, "blocked": 0, "not_run": 0}}
	recordings := map[string][]devicesim.Frame{}
	if cmd == "replay" {
		raw, e := os.ReadFile(*input)
		if e != nil {
			return fail("recording", e)
		}
		var previous deviceReport
		if e = json.Unmarshal(raw, &previous); e != nil {
			return fail("recording", e)
		}
		report.Mode = "replay"
		report.Transport = previous.Transport
		for _, c := range previous.Cases {
			recordings[c.ID] = c.Frames
		}
	}
	for _, c := range cases {
		opts := devicesim.Options{Transport: report.Transport, At: *at, Fault: *fault}
		var result devicesim.Result
		if *only != "" && *only != c.ID {
			result = devicesim.Result{ID: c.ID, Source: c.Source, Status: "not_run"}
		} else {
			if cmd == "replay" {
				opts.Replay = append([]devicesim.Frame{}, recordings[c.ID]...)
			}
			result = devicesim.Run(ctx, p, c, opts)
		}
		report.Cases = append(report.Cases, result)
		report.Counts[result.Status]++
	}
	report.coverage(strings.ReplaceAll(string(p.File("protocol.md")), "\r\n", "\n"))
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fail("report", err)
	}
	md := report.markdown()
	if cmd == "package" && report.Counts["pass"] == len(cases) && len(report.Unverified) == 0 {
		var data []byte
		data, err = p.Archive(raw, md)
		if err == nil {
			err = writeFileAtomic(*out, data)
		}
	} else {
		target := *out
		if cmd == "package" {
			target += ".failed"
		}
		if err = writeFileAtomic(filepath.Join(target, "report.json"), raw); err == nil {
			err = writeFileAtomic(filepath.Join(target, "report.md"), md)
		}
	}
	if err != nil {
		return fail("report", err)
	}
	json.NewEncoder(stdout).Encode(report.Counts)
	if (*only == "" && len(report.Unverified) != 0) || report.Counts["pass"] == 0 || report.Counts["fail"] > 0 || report.Counts["blocked"] > 0 {
		return 1
	}
	return 0
}

// Each claimed capability must have independent protocol evidence linked to
// a passing scenario. A filtered run never certifies the whole package.
func (r *deviceReport) coverage(protocol string) {
	for _, capability := range r.Manifest.Capabilities {
		found := false
		for _, c := range r.Cases {
			if c.Status != "pass" {
				continue
			}
			_, body, ok := strings.Cut(protocol, "## "+strings.TrimPrefix(c.Source, "protocol.md#")+"\n")
			section, _, _ := strings.Cut(body, "\n## ")
			if ok && strings.Contains(section, capability) {
				found = true
				break
			}
		}
		if !found {
			r.Warnings = append(r.Warnings, "unverified capability: "+capability)
			r.Unverified = append(r.Unverified, capability)
		}
	}
}
