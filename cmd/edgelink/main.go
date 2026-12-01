package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/app"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	// Offline subcommands (backup, export-config, validate) are dispatched
	// before the gateway flags so `edgelink -config ...` keeps working.
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		_, code := runCommand(ctx, args[0], args[1:], stdout, stderr)
		return code
	}
	flags := flag.NewFlagSet("edgelink", flag.ContinueOnError)
	flags.SetOutput(stderr)
	configPath := flags.String("config", "", "path to configuration file")
	dataDir := flags.String("data", "", "data directory (defaults to the config file directory)")
	listen := flags.String("listen", "127.0.0.1:8080", "listen address")
	showVersion := flags.Bool("version", false, "print version and exit")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "unexpected argument: %q\n", flags.Arg(0))
		flags.Usage()
		return 2
	}
	if *showVersion {
		fmt.Fprintf(stdout, "edgelink %s\n", version)
		return 0
	}

	logger := slog.New(slog.NewJSONHandler(stderr, nil))
	if *configPath == "" {
		logger.Info("edgelink started", "config", *configPath, "listen", *listen)
		<-ctx.Done()
	} else if err := serve(ctx, *configPath, *dataDir, *listen, logger); err != nil {
		logger.Error("edgelink failed", "error", err)
		return 1
	}
	logger.Info("edgelink stopped")
	return 0
}

// loadActiveBundle prefers the persisted active revision. A fresh database
// validates and imports the file bundle as revision 1.
func loadActiveBundle(ctx context.Context, persistence *storage.Storage, configPath string, logger *slog.Logger) (*config.Bundle, error) {
	record, found, err := persistence.ActiveRevision(ctx)
	if err != nil {
		return nil, fmt.Errorf("load active configuration: %w", err)
	}
	if found {
		var bundle config.Bundle
		if err := json.Unmarshal(record.Payload, &bundle); err != nil {
			return nil, fmt.Errorf("decode active revision %d: %w", record.Revision, err)
		}
		bundle.Revision = record.Revision
		logger.Debug("using persisted active configuration", "revision", record.Revision)
		return &bundle, nil
	}
	fileBundle, err := config.Load(configPath)
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	var invalid []error
	for _, issue := range fileBundle.Validate() {
		if issue.Severity == "error" {
			invalid = append(invalid, fmt.Errorf("%s (%s): %s", issue.Path, issue.Code, issue.Message))
		} else {
			logger.Warn("configuration warning", "path", issue.Path, "code", issue.Code, "message", issue.Message)
		}
	}
	if err := errors.Join(invalid...); err != nil {
		return nil, fmt.Errorf("config validation failed: %w", err)
	}
	payload, err := json.Marshal(fileBundle)
	if err != nil {
		return nil, fmt.Errorf("encode config: %w", err)
	}
	revision, created, err := persistence.EnsureFirstRevision(ctx, fileBundle.SchemaVersion, payload,
		"imported from "+configPath, time.Now())
	if err != nil {
		return nil, fmt.Errorf("import configuration: %w", err)
	}
	fileBundle.Revision = revision
	if created {
		logger.Debug("imported configuration as revision 1", "config", configPath)
	} else {
		logger.Debug("using existing active configuration", "revision", revision)
	}
	return fileBundle, nil
}

func serve(ctx context.Context, configPath, dataDir, address string, logger *slog.Logger) error {
	if dataDir == "" {
		dataDir = filepath.Dir(configPath)
	}
	persistence, err := storage.Open(dataDir)
	if err != nil {
		return fmt.Errorf("open storage: %w", err)
	}
	defer persistence.Close()
	bundle, err := loadActiveBundle(ctx, persistence, configPath, logger)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen for API: %w", err)
	}
	defer listener.Close()
	if ctx.Err() != nil {
		return nil
	}
	// Shut down HTTP before closing the components its handlers depend on.
	runtime, err := app.NewRuntime(context.WithoutCancel(ctx), bundle, logger, app.WithStorage(persistence))
	if err != nil {
		return fmt.Errorf("start runtime: %w", err)
	}
	defer runtime.Close()
	if ctx.Err() != nil {
		return nil
	}
	publisher := app.NewPublisher(runtime, persistence, logger)
	configService := app.NewConfigService(runtime, persistence, publisher)
	handler := api.NewHandlerWithOptions(api.Services{
		BundleProvider: runtime.CurrentBundle,
		Store:          runtime.Store,
		Scheduler:      runtime.Scheduler,
		Diagnostics:    runtime.Diagnostics,
		Bus:            runtime.Bus,
		Version:        version,
		Controls:       runtime.Controls,
		Storage:        persistence,
		Config:         configService,
		Diag:           api.NewDiagHandlers(runtime.Diagnostics, runtime.Capture, runtime),
		Forward:        runtime,
	})

	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	logger.Info("edgelink started", "config", configPath, "data_dir", dataDir, "listen", listener.Addr().String())

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return fmt.Errorf("shut down API: %w", err)
		}
		err = <-served
	case err = <-served:
	}
	if !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve API: %w", err)
	}
	return nil
}
