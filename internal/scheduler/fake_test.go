package scheduler_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

// config has chat models a, b, c and d, and embedding models e and f.
func config() scheduler.Config {
	return scheduler.Config{
		Chat:      map[string]int{"a": 2, "b": 1, "c": 1, "d": 4},
		Embedding: map[string]int{"e": 2, "f": 1},
	}
}

// fake is an in-memory model server that fails the test when the scheduler
// breaks one of its rules, rather than only returning errors.
type fake struct {
	t   testing.TB
	cfg scheduler.Config

	mu       sync.Mutex
	loaded   map[string]bool
	changed  map[string]int // altered from outside, not yet seen by a probe
	changes  int            // numbers the outside changes
	inFlight map[string]int
	busy     string   // the backend call under way
	calls    []string // loads and unloads, in order

	loadTime  time.Duration // for loading and unloading
	probeTime time.Duration
	// fail, if set, decides the error of a call: "probe", "load x" or
	// "unload x".
	fail       func(call string) error
	forgetLoad bool            // Load succeeds but loads nothing
	notLLM     map[string]bool // models of a type that is not "llm", configured or not
	asLLM      map[string]bool // models reported as "llm" whatever the config says
}

// llm reports whether the server calls the model a large language model.
func (f *fake) llm(model string) bool {
	return f.asLLM[model] || f.cfg.Embedding[model] == 0 && !f.notLLM[model]
}

func newFake(t testing.TB, cfg scheduler.Config) *fake {
	return &fake{
		t:         t,
		cfg:       cfg,
		loaded:    map[string]bool{},
		changed:   map[string]int{},
		notLLM:    map[string]bool{},
		asLLM:     map[string]bool{},
		inFlight:  map[string]int{},
		loadTime:  5 * time.Second,
		probeTime: 10 * time.Millisecond,
	}
}

func (f *fake) Loaded(ctx context.Context) ([]scheduler.LoadedModel, error) {
	var models []scheduler.LoadedModel
	var seen map[string]int
	err := f.call(ctx, "probe", f.probeTime, func() {
		for _, name := range slices.Sorted(maps.Keys(f.loaded)) {
			// The embedding models are the ones the config says; any other is a
			// large model, configured or not.
			models = append(models, scheduler.LoadedModel{Name: name, LLM: f.llm(name)})
		}
		seen = maps.Clone(f.changed)
	}, func() error {
		// The scheduler learns of a change only when a probe that saw it
		// succeeds. Until then, leases already granted may still run into it.
		for model, change := range seen {
			if f.changed[model] == change {
				delete(f.changed, model)
			}
		}
		return nil
	})
	return models, err
}

func (f *fake) Load(ctx context.Context, model string) error {
	return f.call(ctx, "load "+model, f.loadTime, f.checkIdle, func() error {
		f.checkIdle()
		if f.cfg.Chat[model] > 0 {
			// An explicit load evicts nothing. A model unknown to the scheduler is
			// a large one too.
			for other := range f.loaded {
				if other != model && f.cfg.Embedding[other] == 0 && f.llm(other) && f.changed[other] == 0 {
					f.t.Errorf("loading chat model %q while %q is loaded", model, other)
				}
			}
		}
		if !f.forgetLoad {
			f.loaded[model] = true
			delete(f.changed, model)
		}
		return nil
	})
}

func (f *fake) Unload(ctx context.Context, model string) error {
	return f.call(ctx, "unload "+model, f.loadTime, f.checkIdle, func() error {
		f.checkIdle()
		if !f.loaded[model] {
			return errors.New("not loaded")
		}
		delete(f.loaded, model)
		return nil
	})
}

// call runs one backend operation: before and after run locked, at either end
// of the time it takes.
func (f *fake) call(ctx context.Context, name string, takes time.Duration, before func(), after func() error) error {
	f.mu.Lock()
	if f.busy != "" {
		f.t.Errorf("%q overlaps %q", name, f.busy)
	}
	f.busy = name
	if name != "probe" {
		f.calls = append(f.calls, name)
	}
	before()
	f.mu.Unlock()

	var err error
	select {
	case <-time.After(takes):
	case <-ctx.Done():
		err = ctx.Err()
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.busy = ""
	if err == nil && f.fail != nil {
		err = f.fail(name)
	}
	if err != nil {
		return err
	}
	return after()
}

func (f *fake) checkIdle() {
	for model, n := range f.inFlight {
		if n > 0 {
			f.t.Errorf("%q while %d requests run on %q", f.busy, n, model)
		}
	}
}

// begin sends a request to the model. It reports false if the model was lost
// through a change the scheduler cannot know about.
func (f *fake) begin(model string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.busy != "" && f.busy != "probe" {
		f.t.Errorf("request for %q started during %q", model, f.busy)
	}
	if !f.loaded[model] {
		if f.changed[model] == 0 {
			f.t.Errorf("request for %q, which is not loaded", model)
		}
		return false
	}
	f.inFlight[model]++
	if limit := max(f.cfg.Chat[model], f.cfg.Embedding[model]); f.inFlight[model] > limit {
		f.t.Errorf("%d requests run on %q, limit %d", f.inFlight[model], model, limit)
	}
	return true
}

func (f *fake) end(model string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inFlight[model]--
}

// add and drop change the loaded models behind the scheduler's back.
func (f *fake) add(model string)  { f.outside(model, true) }
func (f *fake) drop(model string) { f.outside(model, false) }

func (f *fake) outside(model string, loaded bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if loaded {
		f.loaded[model] = true
	} else {
		delete(f.loaded, model)
	}
	f.changes++
	f.changed[model] = f.changes
}

func (f *fake) history() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.calls, ", ")
}

func (f *fake) failOn(calls ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = func(call string) error {
		if slices.Contains(calls, call) {
			return fmt.Errorf("injected: %s", call)
		}
		return nil
	}
}

type harness struct {
	t *testing.T
	f *fake
	s *scheduler.Scheduler
}

// run tests a fresh scheduler in a synctest bubble, which also fails the test
// if goroutines are left behind after Close.
func run(t *testing.T, test func(h *harness)) {
	t.Helper()
	runWith(t, config(), test)
}

func runWith(t *testing.T, cfg scheduler.Config, test func(h *harness)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		f := newFake(t, cfg)
		s, err := scheduler.New(f.cfg, f)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		test(&harness{t: t, f: f, s: s})
	})
}

// wait lets virtual time pass and everything settle.
func (h *harness) wait(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// pending is one Acquire call.
type pending struct {
	h      *harness
	model  string
	cancel context.CancelFunc
	done   chan struct{}
	lease  *scheduler.Lease
	sent   bool // the request reached a loaded model
	err    error
}

func (h *harness) acquire(model string) *pending {
	return h.acquireAt(scheduler.PriorityNormal, model)
}

func (h *harness) acquireAt(priority scheduler.Priority, model string) *pending {
	return h.acquireAs("app", priority, model)
}

func (h *harness) acquireAs(app string, priority scheduler.Priority, model string) *pending {
	ctx, cancel := context.WithCancel(h.t.Context())
	p := &pending{h: h, model: model, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(p.done)
		p.lease, p.err = h.s.Acquire(ctx, scheduler.Request{App: app, Priority: priority, Model: model})
		if p.err == nil {
			p.sent = h.f.begin(model)
		}
	}()
	synctest.Wait() // so that arrival order is the order of the calls
	return p
}

func (p *pending) finished() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *pending) wantGranted() {
	p.h.t.Helper()
	switch {
	case !p.finished():
		p.h.t.Fatalf("%q: still waiting, want a lease", p.model)
	case p.err != nil:
		p.h.t.Fatalf("%q: %v, want a lease", p.model, p.err)
	case !p.sent:
		p.h.t.Fatalf("%q: granted a model that was lost", p.model)
	}
}

func (p *pending) wantWaiting() {
	p.h.t.Helper()
	if p.finished() {
		p.h.t.Fatalf("%q: finished (error %v), want it waiting", p.model, p.err)
	}
}

func (p *pending) wantError(target error) {
	p.h.t.Helper()
	if !p.finished() {
		p.h.t.Fatalf("%q: still waiting, want %v", p.model, target)
	}
	if !errors.Is(p.err, target) {
		p.h.t.Fatalf("%q: error %v, want %v", p.model, p.err, target)
	}
}

// releaseAfter lets the lease be granted and then ends it.
func (p *pending) releaseAfter(d time.Duration) {
	p.h.t.Helper()
	p.h.wait(d)
	p.release()
}

func (p *pending) release() { p.releaseWith(scheduler.OutcomeDone) }

func (p *pending) releaseWith(outcome scheduler.Outcome) {
	p.h.t.Helper()
	p.wantGranted()
	p.h.f.end(p.model)
	p.lease.Release(outcome)
	synctest.Wait()
}

func (h *harness) wantCalls(want string) {
	h.t.Helper()
	if got := h.f.history(); got != want {
		h.t.Fatalf("backend calls = %q, want %q", got, want)
	}
}
