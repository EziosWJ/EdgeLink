package main

import (
	"context"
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

func serve(ctx context.Context, configPath, dataDir, address string, logger *slog.Logger) error {
	bundle, err := config.Load(configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if dataDir == "" {
		dataDir = filepath.Dir(configPath)
	}
	persistence, err := storage.Open(dataDir)
	if err != nil {
		return fmt.Errorf("open storage: %w", err)
	}
	defer persistence.Close()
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

	server := &http.Server{
		Handler:           api.NewHandlerWithServices(bundle, runtime.Store, runtime.Scheduler, runtime.Diagnostics, runtime.Bus, version, runtime.Controls, persistence),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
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
