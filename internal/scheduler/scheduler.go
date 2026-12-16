// Package scheduler decides which request may use the model server, and is the
// only thing that loads or unloads its models.
//
// The server holds one large chat model at a time and swaps as soon as a request
// names another one, killing whatever is running. So every request first takes a
// Lease with Acquire, and a swap happens only while nothing is in flight.
//
// The scheduler counts a request as in flight until its Lease is released. It
// relies on every lease being released: one that is not blocks all further loads
// and unloads. The caller bounds a request's run time, by cancelling its
// upstream call and then releasing.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"
)

// Backend is the model server. Calls must return when their context is done, or
// the scheduler stalls.
type Backend interface {
	// Loaded reports the models that are currently loaded.
	Loaded(ctx context.Context) ([]string, error)
	Load(ctx context.Context, model string) error
	Unload(ctx context.Context, model string) error
}

// Config names the models the scheduler serves. A zero duration selects its
// default.
type Config struct {
	// Chat maps each chat model to the number of requests it serves at once.
	// Only one chat model is loaded at a time.
	Chat map[string]int
	// Embedding does the same for embedding models, which stay loaded
	// alongside the chat model.
	Embedding map[string]int

	// FairnessWait is how long a request for a model that is not loaded waits
	// before it overrides priorities and forces a swap: admissions for the
	// loaded chat model stop, and the swap follows once its requests have
	// finished. Default 2 minutes.
	FairnessWait time.Duration
	// MinTurn is how long a chat model that was just loaded is served before an
	// overdue request can stop its admissions, so that two busy sides do not
	// swap after every few requests. It never keeps a model with nothing to do
	// loaded. Default 30 seconds.
	MinTurn       time.Duration
	LoadTimeout   time.Duration // default 5 minutes
	UnloadTimeout time.Duration // default 1 minute
	ProbeTimeout  time.Duration // default 10 seconds
}

// Errors returned by Acquire, possibly wrapping the backend's own error. A load
// that times out matches both ErrLoadFailed and context.DeadlineExceeded, so
// test for these before the context errors.
var (
	ErrUnknownModel       = errors.New("unknown model")
	ErrBackendUnavailable = errors.New("model backend unavailable")
	ErrLoadFailed         = errors.New("model load failed")
	ErrClosed             = errors.New("scheduler closed")
)

// Request describes who wants to use which model.
type Request struct {
	App      string
	Priority int // higher is served first
	Model    string
}

// Outcome is what the caller learned about the backend while using a lease.
type Outcome int

const (
	// OutcomeDone says nothing about the loaded models.
	OutcomeDone Outcome = iota
	// OutcomeModelLost says the backend no longer had the model loaded.
	OutcomeModelLost
)

// Lease is permission to send one request to the backend.
type Lease struct {
	s       *Scheduler
	req     Request
	seq     uint64
	started time.Time
}

// Release ends the lease. Calls after the first do nothing.
func (l *Lease) Release(outcome Outcome) {
	l.s.do(func() { l.s.release(l, outcome) })
}

// Scheduler grants leases. Create one with New.
type Scheduler struct {
	cfg     Config
	backend Backend

	// ctx bounds backend calls. It is the scheduler's own, so that no client
	// can cancel a load.
	ctx    context.Context
	cancel context.CancelFunc

	events    chan func()   // changes to the state, run by the loop
	results   chan opResult // finished backend operations
	done      chan struct{} // closed when the loop has exited
	closeOnce sync.Once

	state // owned by the loop goroutine
}

// New starts a scheduler. Call Close to stop it.
func New(cfg Config, backend Backend) (*Scheduler, error) {
	seen := map[string]bool{}
	for _, models := range []map[string]int{cfg.Chat, cfg.Embedding} {
		for name, limit := range models {
			switch {
			case name == "":
				return nil, errors.New("scheduler: empty model name")
			case seen[name]:
				return nil, fmt.Errorf("scheduler: model %q is configured as both chat and embedding", name)
			case limit < 1:
				return nil, fmt.Errorf("scheduler: model %q: limit must be at least 1", name)
			}
			seen[name] = true
		}
	}
	cfg.Chat = maps.Clone(cfg.Chat)
	cfg.Embedding = maps.Clone(cfg.Embedding)
	for _, d := range []struct {
		value    *time.Duration
		fallback time.Duration
	}{
		{&cfg.FairnessWait, 2 * time.Minute},
		{&cfg.MinTurn, 30 * time.Second},
		{&cfg.LoadTimeout, 5 * time.Minute},
		{&cfg.UnloadTimeout, time.Minute},
		{&cfg.ProbeTimeout, 10 * time.Second},
	} {
		if *d.value < 0 {
			return nil, errors.New("scheduler: negative duration")
		}
		if *d.value == 0 {
			*d.value = d.fallback
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Scheduler{
		cfg:     cfg,
		backend: backend,
		ctx:     ctx,
		cancel:  cancel,
		events:  make(chan func()),
		results: make(chan opResult),
		done:    make(chan struct{}),
		state: state{
			running: map[*Lease]bool{},
			loaded:  map[string]bool{},
		},
	}
	go s.loop()
	return s, nil
}

// Acquire waits until req may be sent to the backend. The returned lease must be
// released. If ctx is done first, Acquire returns ctx.Err and holds nothing.
func (s *Scheduler) Acquire(ctx context.Context, req Request) (*Lease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.limit(req.Model) == 0 {
		return nil, fmt.Errorf("%w: %q", ErrUnknownModel, req.Model)
	}
	w := &waiter{req: req, reply: make(chan reply, 1)}
	if !s.do(func() { s.enqueue(w) }) {
		return nil, ErrClosed
	}
	select {
	case r := <-w.reply:
		return r.lease, r.err
	case <-ctx.Done():
		// The loop may have granted the lease already; only it can tell.
		s.do(func() { s.abandon(w) })
		return nil, ctx.Err()
	}
}

// Close fails all queued requests with ErrClosed, cancels any backend call and
// waits for it to return. It does not wait for leases to be released.
func (s *Scheduler) Close() {
	s.closeOnce.Do(func() { s.do(s.shutdown) })
	<-s.done
}

// do hands f to the loop, which runs it before anything else. It reports false
// if the loop has exited.
func (s *Scheduler) do(f func()) bool {
	select {
	case s.events <- f:
		return true
	case <-s.done:
		return false
	}
}

// limit is the model's parallel limit, or 0 if it is not configured.
func (s *Scheduler) limit(model string) int {
	return max(s.cfg.Chat[model], s.cfg.Embedding[model])
}

func (s *Scheduler) isChat(model string) bool {
	return s.cfg.Chat[model] > 0
}
