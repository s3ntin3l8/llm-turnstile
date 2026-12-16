package scheduler

// Everything in this file runs on the loop goroutine, except change. Events
// only record what happened; step alone decides what to do about it.

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"time"
)

type state struct {
	queue   []*waiter // in arrival order
	running map[*Lease]bool
	seq     uint64

	// loaded holds the configured models the backend last reported. Nothing is
	// granted from it unless confirmed is true.
	loaded    map[string]bool
	confirmed bool
	// lost is set when a model is reported lost, so that a probe which was
	// already under way does not count as confirmation.
	lost bool
	// embeddingsDue is set when a switch ends, however it ends: waiting
	// embeddings run before the next one starts.
	embeddingsDue bool
	// turnModel is the chat model the last switch loaded, which keeps being
	// admitted until turnEnd. Empty once that model was lost or a switch failed.
	turnModel string
	turnEnd   time.Time

	op       *operation // the backend operation under way, if any
	draining string     // the model waiting for requests to finish, if any
	closing  bool
}

type waiter struct {
	req   Request
	since time.Time
	lease *Lease // set when granted
	reply chan reply
}

type reply struct {
	lease *Lease
	err   error
}

// operation is a probe (empty model), or a switch that makes model loaded.
type operation struct {
	model string
}

type opResult struct {
	changeErr error // unload or load failed
	probeErr  error // the loaded models could not be read
	loaded    []string
}

func (s *Scheduler) loop() {
	defer close(s.done)
	defer s.cancel()
	// On closing, stay until the helper goroutine has reported back.
	for !s.closing || s.op != nil {
		var wake <-chan time.Time
		if d, ok := s.untilForced(); ok {
			wake = time.After(d)
		}
		select {
		case event := <-s.events:
			event()
		case r := <-s.results:
			s.finish(r)
		case <-wake:
		}
		s.step()
	}
}

func (s *Scheduler) enqueue(w *waiter) {
	if s.closing {
		w.reply <- reply{err: ErrClosed}
		return
	}
	// After an idle spell someone may have loaded a model by hand, or the
	// loaded one may have expired.
	if len(s.queue) == 0 && len(s.running) == 0 && s.op == nil {
		s.confirmed = false
	}
	w.since = time.Now()
	s.queue = append(s.queue, w)
}

// abandon gives up whatever a cancelled Acquire holds: its place in the queue,
// or the lease it was granted but will never see.
func (s *Scheduler) abandon(w *waiter) {
	s.dequeue(w)
	if w.lease != nil {
		delete(s.running, w.lease)
	}
}

func (s *Scheduler) release(l *Lease, outcome Outcome) {
	if !s.running[l] {
		return
	}
	delete(s.running, l)
	if outcome == OutcomeModelLost {
		delete(s.loaded, l.req.Model)
		if l.req.Model == s.turnModel {
			s.turnModel = ""
		}
		s.confirmed, s.lost = false, true
	}
}

func (s *Scheduler) shutdown() {
	s.closing = true
	s.fail(ErrClosed, func(*waiter) bool { return true })
	s.cancel()
}

// step grants what can be granted and starts at most one backend operation.
func (s *Scheduler) step() {
	s.draining = ""
	if s.closing || s.op != nil {
		// While an operation runs nothing is granted: a request competing with a
		// load cancels it.
		return
	}
	if len(s.queue) == 0 {
		s.embeddingsDue = false // nobody is waiting for it
		return
	}
	if !s.confirmed {
		s.start("", nil)
		return
	}

	order := s.order()
	isEmbedding := func(w *waiter) bool { return !s.isChat(w.req.Model) }
	if s.embeddingsDue {
		s.admit(order, isEmbedding)
		s.embeddingsDue = false
	}

	// The next model to load is that of the first waiter, in serving order,
	// whose model is not loaded.
	var next *waiter
	if i := slices.IndexFunc(order, func(w *waiter) bool { return !s.loaded[w.req.Model] }); i >= 0 {
		next = order[i]
	}
	// An overdue one stops admissions for the loaded chat model, once that model
	// has had its minimum turn.
	forced := next != nil && s.overdue(next) && !s.inTurn()
	if !forced {
		s.admit(order, func(w *waiter) bool { return s.isChat(w.req.Model) })
	}
	chatBusy := s.chatRunning()
	if !forced && chatBusy {
		next = nil // the loaded model keeps its turn
	}
	// Embeddings carry on while chat requests drain. Once only they are in the
	// way of an operation, they are held back too.
	if next == nil || chatBusy {
		s.admit(order, isEmbedding)
	}
	if next == nil {
		return
	}
	model := next.req.Model
	if len(s.running) > 0 {
		s.draining = model
		return
	}
	var unload []string
	if s.isChat(model) {
		for _, m := range slices.Sorted(maps.Keys(s.loaded)) {
			if s.isChat(m) {
				unload = append(unload, m)
			}
		}
	}
	s.start(model, unload)
}

// start runs a backend operation in a helper goroutine, so that the loop keeps
// serving cancellations, releases and snapshots meanwhile.
func (s *Scheduler) start(model string, unload []string) {
	s.op = &operation{model: model}
	s.lost = false
	go func() { s.results <- s.change(model, unload) }()
}

// change runs on the helper goroutine and touches no state. A switch is one
// operation, so that nothing can change the target halfway through.
func (s *Scheduler) change(model string, unload []string) opResult {
	call := func(timeout time.Duration, f func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(s.ctx, timeout)
		defer cancel()
		return f(ctx)
	}
	for _, m := range unload {
		if err := call(s.cfg.UnloadTimeout, func(ctx context.Context) error { return s.backend.Unload(ctx, m) }); err != nil {
			return opResult{changeErr: fmt.Errorf("unload %q: %w", m, err)}
		}
	}
	if model != "" {
		if err := call(s.cfg.LoadTimeout, func(ctx context.Context) error { return s.backend.Load(ctx, model) }); err != nil {
			return opResult{changeErr: fmt.Errorf("load %q: %w", model, err)}
		}
	}
	var r opResult
	r.probeErr = call(s.cfg.ProbeTimeout, func(ctx context.Context) (err error) {
		r.loaded, err = s.backend.Loaded(ctx)
		return err
	})
	return r
}

func (s *Scheduler) finish(r opResult) {
	model := s.op.model
	s.op = nil
	s.embeddingsDue = s.embeddingsDue || model != ""
	forTarget := func(w *waiter) bool { return w.req.Model == model }
	// A failed chat switch may have left any chat model loaded, or none.
	if (r.changeErr != nil || r.probeErr != nil) && s.isChat(model) {
		s.turnModel = ""
	}
	switch {
	case s.closing:
	case r.changeErr != nil:
		// The models may be in any state now: probe before the next grant.
		s.confirmed = false
		s.fail(fmt.Errorf("%w: %w", ErrLoadFailed, r.changeErr), forTarget)
	case r.probeErr != nil:
		// Nobody can be served. The next arrival probes again.
		s.confirmed = false
		s.fail(fmt.Errorf("%w: %w", ErrBackendUnavailable, r.probeErr), func(*waiter) bool { return true })
	default:
		clear(s.loaded)
		for _, m := range r.loaded {
			if s.limit(m) > 0 {
				s.loaded[m] = true
			}
		}
		if !s.loaded[s.turnModel] {
			s.turnModel = ""
		}
		s.confirmed = !s.lost
		switch {
		case model == "":
		case !s.loaded[model]:
			s.fail(fmt.Errorf("%w: %q is not loaded after loading it", ErrLoadFailed, model), forTarget)
		default:
			if s.isChat(model) {
				s.turnModel, s.turnEnd = model, time.Now().Add(s.cfg.MinTurn)
			}
			// The new model's waiters go first, however short the turn. Otherwise an
			// overdue waiter for another model could swap back before anything ran.
			s.admit(s.order(), forTarget)
		}
	}
}

// order lists the queue in serving order: overdue waiters, longest waiting
// first, then the rest by priority and arrival. Fairness overrides priority.
func (s *Scheduler) order() []*waiter {
	order := slices.Clone(s.queue)
	slices.SortStableFunc(order, func(a, b *waiter) int {
		switch x, y := s.overdue(a), s.overdue(b); {
		case x && y:
			return 0
		case x:
			return -1
		case y:
			return 1
		}
		return cmp.Compare(b.req.Priority, a.req.Priority)
	})
	return order
}

func (s *Scheduler) overdue(w *waiter) bool {
	return time.Since(w.since) >= s.cfg.FairnessWait
}

// inTurn reports whether the model the last switch loaded is still within its
// minimum turn.
func (s *Scheduler) inTurn() bool {
	return s.turnModel != "" && time.Now().Before(s.turnEnd)
}

// untilForced is the time until a waiter for an unloaded model starts to stop
// admissions: when it is overdue and the current turn is over.
func (s *Scheduler) untilForced() (time.Duration, bool) {
	for _, w := range s.queue {
		if s.loaded[w.req.Model] {
			continue
		}
		d := s.cfg.FairnessWait - time.Since(w.since)
		if s.inTurn() {
			d = max(d, time.Until(s.turnEnd))
		}
		if d > 0 {
			return d, true // the queue is in arrival order
		}
	}
	return 0, false
}

// admit grants leases to the matching waiters whose model is loaded and below
// its limit.
func (s *Scheduler) admit(order []*waiter, match func(*waiter) bool) {
	for _, w := range order {
		model := w.req.Model
		if w.lease != nil || !s.confirmed || !s.loaded[model] || !match(w) || s.runningFor(model) >= s.limit(model) {
			continue
		}
		s.seq++
		w.lease = &Lease{s: s, req: w.req, seq: s.seq, started: time.Now()}
		s.running[w.lease] = true
		s.dequeue(w)
		w.reply <- reply{lease: w.lease}
	}
}

func (s *Scheduler) dequeue(w *waiter) {
	s.queue = slices.DeleteFunc(s.queue, func(q *waiter) bool { return q == w })
}

func (s *Scheduler) fail(err error, match func(*waiter) bool) {
	s.queue = slices.DeleteFunc(s.queue, func(w *waiter) bool {
		if !match(w) {
			return false
		}
		w.reply <- reply{err: err}
		return true
	})
}

func (s *Scheduler) runningFor(model string) (n int) {
	for l := range s.running {
		if l.req.Model == model {
			n++
		}
	}
	return n
}

func (s *Scheduler) chatRunning() bool {
	for l := range s.running {
		if s.isChat(l.req.Model) {
			return true
		}
	}
	return false
}
