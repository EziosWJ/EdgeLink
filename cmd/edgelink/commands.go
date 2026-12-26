package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

const commandUsage = `EdgeLink commands:
  edgelink [flags]                     run the gateway (default)
  edgelink backup -db FILE -out FILE   write a consistent VACUUM INTO snapshot
  edgelink export-config -config FILE | -db FILE | -data DIR [-revision N] [-out FILE]
  edgelink validate -config FILE       validate a configuration bundle
  edgelink device init|validate|simulate|test|replay|package -dir DIR [-out PATH]

Run "edgelink -help" for gateway flags.`

// runCommand dispatches the offline subcommands. It reports whether the first
// argument named a command and the exit code to use.
func runCommand(ctx context.Context, name string, args []string, stdout, stderr io.Writer) (bool, int) {
	switch name {
	case "device":
		return true, runDevice(ctx, args, stdout, stderr)
	case "backup":
		return true, runBackup(ctx, args, stdout, stderr)
	case "export-config":
		return true, runExportConfig(ctx, args, stdout, stderr)
	case "validate":
		return true, runValidate(args, stdout, stderr)
	case "help", "-help", "--help":
		fmt.Fprintln(stdout, commandUsage)
		return true, 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s\n", name, commandUsage)
		return true, 2
	}
}

func runBackup(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("edgelink backup", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dbPath := flags.String("db", "", "path to edgelink.db or its data directory")
	outPath := flags.String("out", "", "backup destination file")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "unexpected argument: %q\n", flags.Arg(0))
		return 2
	}
	if *dbPath == "" || *outPath == "" {
		fmt.Fprintln(stderr, "backup requires -db and -out")
		return 2
	}
	resolved, err := resolveDBPath(*dbPath)
	if err != nil {
		fmt.Fprintf(stderr, "backup failed: %v\n", err)
		return 1
	}
	info, err := storage.Backup(ctx, resolved, *outPath)
	if err != nil {
		// Never leave a partial snapshot behind after a failed verification.
		_ = os.Remove(*outPath)
		fmt.Fprintf(stderr, "backup failed: %v\n", err)
		return 1
	}
	fmt.Fprintf(stdout, "backup written: %s\n", info.Path)
	fmt.Fprintf(stdout, "  size: %d bytes\n  active revision: %d\n  revisions: %d\n  control audits: %d\n  fault events: %d\n",
		info.SizeBytes, info.ActiveRevision, info.Revisions, info.Audits, info.Faults)
	return 0
}

func runExportConfig(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("edgelink export-config", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "", "configuration file to export")
	dbPath := flags.String("db", "", "edgelink.db or its data directory")
	dataDir := flags.String("data", "", "data directory containing edgelink.db")
	revision := flags.Int64("revision", 0, "revision to export (0 selects the active revision)")
	outPath := flags.String("out", "-", "output file, or - for stdout")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "unexpected argument: %q\n", flags.Arg(0))
		return 2
	}
	sources := 0
	for _, value := range []string{*configPath, *dbPath, *dataDir} {
		if value != "" {
			sources++
		}
	}
	if sources != 1 {
		fmt.Fprintln(stderr, "export-config requires exactly one of -config, -db or -data")
		return 2
	}
	if *revision < 0 {
		fmt.Fprintln(stderr, "revision must not be negative")
		return 2
	}
	if *configPath != "" && *revision != 0 {
		fmt.Fprintln(stderr, "-revision only applies to database sources")
		return 2
	}

	payload, source, err := loadExportPayload(ctx, *configPath, *dbPath, *dataDir, *revision)
	if err != nil {
		fmt.Fprintf(stderr, "export-config failed: %v\n", err)
		return 1
	}
	indented, err := indentJSON(payload)
	if err != nil {
		fmt.Fprintf(stderr, "export-config failed: %v\n", err)
		return 1
	}
	if *outPath == "-" {
		if _, err := stdout.Write(append(indented, '\n')); err != nil {
			fmt.Fprintf(stderr, "export-config failed: %v\n", err)
			return 1
		}
		return 0
	}
	if err := writeFileAtomic(*outPath, append(indented, '\n')); err != nil {
		fmt.Fprintf(stderr, "export-config failed: %v\n", err)
		return 1
	}
	fmt.Fprintf(stderr, "exported %s to %s\n", source, *outPath)
	return 0
}

func loadExportPayload(ctx context.Context, configPath, dbPath, dataDir string, revision int64) ([]byte, string, error) {
	if configPath != "" {
		bundle, err := config.Load(configPath)
		if err != nil {
			return nil, "", err
		}
		payload, err := json.Marshal(bundle)
		if err != nil {
			return nil, "", fmt.Errorf("encode configuration: %w", err)
		}
		return payload, "configuration " + configPath, nil
	}
	path, err := resolveDBPath(firstNonEmpty(dbPath, dataDir))
	if err != nil {
		return nil, "", err
	}
	record, found, err := storage.ReadRevisionFile(ctx, path, revision)
	if err != nil {
		return nil, "", err
	}
	if !found {
		if revision == 0 {
			return nil, "", errors.New("database has no active configuration revision")
		}
		return nil, "", fmt.Errorf("configuration revision %d not found", revision)
	}
	return record.Payload, fmt.Sprintf("revision %d (%s)", record.Revision, record.Status), nil
}

func runValidate(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("edgelink validate", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "", "configuration file to validate")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "unexpected argument: %q\n", flags.Arg(0))
		return 2
	}
	if *configPath == "" {
		fmt.Fprintln(stderr, "validate requires -config FILE")
		return 2
	}
	bundle, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(stderr, "%s: %v\n", *configPath, err)
		return 1
	}
	var errCount, warnCount int
	for _, issue := range bundle.Validate() {
		if issue.Severity == "error" {
			errCount++
			fmt.Fprintf(stderr, "error: %s (%s): %s\n", issue.Path, issue.Code, issue.Message)
		} else {
			warnCount++
			fmt.Fprintf(stdout, "warning: %s (%s): %s\n", issue.Path, issue.Code, issue.Message)
		}
	}
	if errCount != 0 {
		fmt.Fprintf(stderr, "%s: %d error(s), %d warning(s)\n", *configPath, errCount, warnCount)
		return 1
	}
	fmt.Fprintf(stdout, "%s: valid (%d warning(s))\n", *configPath, warnCount)
	return 0
}

func resolveDBPath(path string) (string, error) {
	if path == "" {
		return "", errors.New("database path is required")
	}
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return filepath.Join(path, storage.FileName), nil
	}
	return path, nil
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func indentJSON(payload []byte) ([]byte, error) {
	var buffer bytes.Buffer
	if err := json.Indent(&buffer, payload, "", "  "); err != nil {
		return nil, fmt.Errorf("decode configuration JSON: %w", err)
	}
	return []byte(buffer.String()), nil
}

func writeFileAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	temp, err := os.CreateTemp(dir, ".edgelink-export-*")
	if err != nil {
		return err
	}
	name := temp.Name()
	defer func() { _ = os.Remove(name) }()
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(data); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}
