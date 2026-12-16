package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/config"
)

// version is stamped at build time via -ldflags "-X main.version=...";
// defaults to "dev" for local builds (see Dockerfile).
var version = "dev"

// shutdownTimeout bounds how long in-flight requests get to finish.
const shutdownTimeout = 10 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("exiting", "error", err)
		os.Exit(1)
	}
}

// run serves until ctx is done, which is a clean shutdown (nil), or until the
// server fails.
func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("server", flag.ExitOnError)
	configPath := flags.String("config", "config.yaml", "path to config file")
	addr := flags.String("addr", "", "override listen address (default from config)")
	healthcheck := flags.Bool("healthcheck", false, "probe the local /health endpoint and exit (for container HEALTHCHECK)")
	if err := flags.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	if *addr != "" {
		cfg.ListenAddr = *addr
	}

	if *healthcheck {
		if runHealthcheck(cfg.ListenAddr) != 0 {
			return errors.New("healthcheck failed")
		}
		return nil
	}

	level, err := cfg.SlogLevel()
	if err != nil {
		return err
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))

	slog.Info("starting server", "version", version, "addr", cfg.ListenAddr)

	service, err := newService(cfg, timingsFrom(cfg))
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		service.scheduler.Close()
		return fmt.Errorf("serve: %w", err)
	}
	return service.serve(ctx, listener)
}
