package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/s3ntin3l8/go-http-template/internal/config"
	"github.com/s3ntin3l8/go-http-template/internal/httpapi"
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

	srv := httpapi.New(cfg)

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	slog.Info("shutting down")

	// Shut the HTTP server down first, then close any other resources
	// (a DB pool, a worker pool, etc., if this template grows one) -- in
	// that order, so nothing still accepting requests outlives what it
	// depends on. ctx (the signal context) is already Done here, which is
	// what such background work should watch to know it's time to stop.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	// ListenAndServe may have failed just as ctx was done.
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}

	slog.Info("server stopped")
	return nil
}
