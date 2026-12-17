package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/config"
	"github.com/s3ntin3l8/llm-turnstile/internal/httpapi"
	"github.com/s3ntin3l8/llm-turnstile/internal/lmstudio"
	"github.com/s3ntin3l8/llm-turnstile/internal/proxy"
	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
	"github.com/s3ntin3l8/llm-turnstile/internal/status"
)

// timings are the durations the service runs with. They are apart from
// config.Config, which counts whole seconds, so that tests can use short ones.
type timings struct {
	read, write time.Duration // the HTTP server's
	scheduler   scheduler.Config
	maxRequest  time.Duration
	body        time.Duration
	list        time.Duration
	shutdown    time.Duration // for running requests to finish
}

func timingsFrom(cfg config.Config) timings {
	s := cfg.Scheduler
	return timings{
		read:  config.Seconds(cfg.HTTP.ReadTimeoutSecs),
		write: config.Seconds(cfg.HTTP.WriteTimeoutSecs),
		scheduler: scheduler.Config{
			FairnessWait:  config.Seconds(s.FairnessWaitSecs),
			MinTurn:       config.Seconds(s.MinTurnSecs),
			LoadTimeout:   config.Seconds(s.LoadTimeoutSecs),
			UnloadTimeout: config.Seconds(s.UnloadTimeoutSecs),
			ProbeTimeout:  config.Seconds(s.ProbeTimeoutSecs),
			IdleUnload:    config.Seconds(s.IdleUnloadSecs),
		},
		maxRequest: config.Seconds(cfg.Limits.MaxRequestSecs),
		body:       2 * time.Minute,
		list:       12 * time.Second, // covers the list's 10 s retry window
		shutdown:   shutdownTimeout,
	}
}

// service is the proxy with everything behind it.
type service struct {
	server    *http.Server
	proxy     *proxy.Proxy
	scheduler *scheduler.Scheduler
	handlers  sync.WaitGroup
	shutdown  time.Duration
}

func newService(cfg config.Config, t timings) (*service, error) {
	upstream, err := url.Parse(cfg.Upstream.URL)
	if err != nil {
		return nil, errors.New("invalid upstream.url")
	}
	client := lmstudio.New(upstream, cfg.Upstream.APIKey)

	sc := t.scheduler
	sc.Chat, sc.Embedding = map[string]int{}, map[string]int{}
	for _, m := range cfg.Models {
		if m.Type == config.TypeChat {
			sc.Chat[m.Name] = m.Parallel
		} else {
			sc.Embedding[m.Name] = m.Parallel
		}
	}
	sc.MaxParallel = map[string]int{}
	for _, a := range cfg.Apps {
		sc.MaxParallel[a.Name] = a.MaxParallel
	}
	sched, err := scheduler.New(sc, client)
	if err != nil {
		return nil, err
	}

	api := proxy.New(proxy.Options{
		Upstream:    upstream,
		UpstreamKey: cfg.Upstream.APIKey,
		Transport:   lmstudio.NewTransport(),
		Models:      cfg.Models,
		Apps:        cfg.Apps,
		MaxRequest:  t.maxRequest,
		MaxBody:     int64(cfg.Limits.MaxBodyMiB) << 20,
		MaxBuffered: int64(cfg.Limits.MaxBufferedMiB) << 20,
		BodyTimeout: t.body,
		ListTimeout: t.list,
	}, sched, client)

	s := &service{proxy: api, scheduler: sched, shutdown: t.shutdown}
	handler, err := routes(cfg, sched, api)
	if err != nil {
		sched.Close()
		return nil, err
	}
	s.server = httpapi.New(cfg, handler)
	inner := s.server.Handler
	s.server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.handlers.Add(1)
		defer s.handlers.Done()
		inner.ServeHTTP(w, r)
	})
	s.server.ReadTimeout, s.server.WriteTimeout = t.read, t.write
	// Queued requests would otherwise wait out the whole shutdown timeout.
	// net/http runs this once it has stopped accepting connections.
	s.server.RegisterOnShutdown(sched.Close)
	return s, nil
}

// routes is the proxy, with the status page in front of it if that is on. When
// it is off, its paths are unknown endpoints like any other.
func routes(cfg config.Config, sched *scheduler.Scheduler, api *proxy.Proxy) (http.Handler, error) {
	if !cfg.Status.Enabled {
		return api, nil
	}
	page, err := status.New(status.Options{
		Password:      cfg.Status.Password,
		Models:        cfg.Models,
		Snapshot:      sched.Snapshot,
		Buffered:      api.Buffered,
		BufferedLimit: int64(cfg.Limits.MaxBufferedMiB) << 20,
	})
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("/", api)
	for _, path := range status.Paths {
		mux.Handle(path, page)
	}
	return mux, nil
}

// serve runs on l until ctx is done, which is a clean shutdown (nil), or until
// the server fails.
func (s *service) serve(ctx context.Context, l net.Listener) error {
	defer s.scheduler.Close()

	serveErr := make(chan error, 1)
	go func() { serveErr <- s.server.Serve(l) }()

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	slog.Info("shutting down")

	// Stop accepting, fail what is queued, and give the running requests time.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.shutdown)
	defer cancel()
	switch err := s.server.Shutdown(shutdownCtx); {
	case errors.Is(err, context.DeadlineExceeded):
		// Long generations are normal here, so this is not a failure.
		slog.Warn("cutting off requests that are still running")
		if err := s.server.Close(); err != nil {
			return fmt.Errorf("close: %w", err)
		}
		s.awaitHandlers(time.Second) // for their log lines
	case err != nil:
		return fmt.Errorf("shutdown: %w", err)
	}
	// Serve may have failed just as ctx was done.
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}

	slog.Info("server stopped")
	return nil
}

func (s *service) awaitHandlers(limit time.Duration) {
	done := make(chan struct{})
	go func() {
		s.handlers.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(limit):
	}
}
