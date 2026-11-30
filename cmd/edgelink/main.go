package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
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
	config := flags.String("config", "", "path to configuration file")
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
	logger.Info("edgelink started", "config", *config, "listen", *listen)
	<-ctx.Done()
	logger.Info("edgelink stopped")
	return 0
}
