package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestCLI(t *testing.T) {
	tests := []struct {
		name   string
		args   []string
		code   int
		stdout string
		stderr string
	}{
		{name: "version", args: []string{"-version"}, stdout: "edgelink " + version + "\n"},
		{name: "help", args: []string{"-help"}, stderr: "Usage of edgelink:"},
		{name: "unknown option", args: []string{"-unknown"}, code: 2, stderr: "flag provided but not defined"},
		{name: "missing config path", args: []string{"-config"}, code: 2, stderr: "flag needs an argument"},
		{name: "missing listen address", args: []string{"-listen"}, code: 2, stderr: "flag needs an argument"},
		{name: "positional argument", args: []string{"-version", "extra"}, code: 2, stderr: "unexpected argument"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			var stdout, stderr bytes.Buffer
			if got := run(ctx, tt.args, &stdout, &stderr); got != tt.code {
				t.Errorf("exit code = %d, want %d", got, tt.code)
			}
			if stdout.String() != tt.stdout {
				t.Errorf("stdout = %q, want %q", stdout.String(), tt.stdout)
			}
			if tt.stderr == "" && stderr.Len() != 0 || !strings.Contains(stderr.String(), tt.stderr) {
				t.Errorf("stderr = %q, want %q", stderr.String(), tt.stderr)
			}
		})
	}
}

func TestShutdownSignals(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("process signal test targets Linux")
	}
	binary := filepath.Join(t.TempDir(), "edgelink")
	build := exec.Command("go", "build", "-o", binary, ".")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, output)
	}

	tests := []struct {
		name   string
		signal os.Signal
		args   []string
		config string
		listen string
	}{
		{name: "SIGTERM", signal: syscall.SIGTERM, listen: "127.0.0.1:8080"},
		{
			name:   "SIGINT",
			signal: os.Interrupt,
			args:   []string{"-config", "edge.json", "-listen", "127.0.0.1:9090"},
			config: "edge.json",
			listen: "127.0.0.1:9090",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			cmd := exec.CommandContext(ctx, binary, tt.args...)
			stderr, err := cmd.StderrPipe()
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				cancel()
				t.Fatal(err)
			}

			started := make(chan string, 1)
			done := make(chan struct{})
			var remaining []byte
			var readErr, waitErr error
			go func() {
				defer close(done)
				reader := bufio.NewReader(stderr)
				line, _ := reader.ReadString('\n')
				started <- line
				remaining, readErr = io.ReadAll(reader)
				waitErr = cmd.Wait()
			}()
			defer func() {
				cancel()
				<-done
			}()

			select {
			case line := <-started:
				var logEntry map[string]any
				if err := json.Unmarshal([]byte(line), &logEntry); err != nil ||
					logEntry["msg"] != "edgelink started" || logEntry["config"] != tt.config || logEntry["listen"] != tt.listen {
					t.Fatalf("unexpected startup log %q (decode error: %v)", line, err)
				}
			case <-ctx.Done():
				t.Fatalf("CLI did not start: %v", ctx.Err())
			}

			deadline := time.Now().Add(time.Second)
			if err := cmd.Process.Signal(tt.signal); err != nil {
				t.Fatal(err)
			}
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			select {
			case <-done:
				if time.Now().After(deadline) {
					t.Fatalf("CLI took more than 1s to exit after %s", tt.signal)
				}
				if waitErr != nil || readErr != nil {
					t.Fatalf("CLI shutdown failed: wait error %v, read error %v, stderr %q", waitErr, readErr, remaining)
				}
				var logEntry map[string]any
				if err := json.Unmarshal(remaining, &logEntry); err != nil || logEntry["msg"] != "edgelink stopped" {
					t.Fatalf("unexpected shutdown log %q (decode error: %v)", remaining, err)
				}
			case <-timer.C:
				t.Fatalf("CLI took more than 1s to exit after %s", tt.signal)
			}
		})
	}
}
