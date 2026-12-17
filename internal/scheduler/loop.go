package scheduler

// Everything in this file runs on the loop goroutine, except change. Events
// only record what happened; step alone decides what to do about it.

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"
)

type state struct {
	queue   []*waiter // in arrival order
	running map[*Lease]bool
	seq     uint64
	// served is when each app last had a request on a model end.
	served map[share]time.Time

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

	// started is when the process began, from when a model counts as idle after
	// a restart. active is when each configured model last had a request running
	// or waiting, or arriving or ending.
	started time.Time
	active  map[string]time.Time

	op       *operation // the backend operation under way, if any
	draining string     // the model waiting for requests to finish, if any
	closing  bool
}

// share is what slots are shared by: one app on one model.
type share struct {
	app, model string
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

// operation is a probe (empty model, no idle), a switch that makes model
// loaded, or the unloading of models that have been idle.
type operation struct {
	model   string
	idle    []string // the models to unload for being idle
	started time.Time
}

type opResult struct {
	changeErr error // unload or load failed
	probeErr  error // the loaded models could not be read
	loaded    []LoadedModel
}

func (s *Scheduler) loop() {
	defer close(s.done)
	defer s.cancel()
	// On closing, stay until the helper goroutine has reported back.
	for !s.closing || s.op != nil {
		var wake <-chan time.Time
		d, ok := s.untilForced()
		if i, idle := s.untilIdle(); idle && (!ok || i < d) {
			d, ok = i, true
		}
		if ok {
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
	s.touch(w.req.Model)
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
	s.touch(l.req.Model)
	s.served[share{l.req.App, l.req.Model}] = time.Now()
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
		s.unloadIdle()
		return
	}
	if !s.confirmed {
		s.start("", nil)
		return
	}

	isChat := func(w *waiter) bool { return s.isChat(w.req.Model) }
	isEmbedding := func(w *waiter) bool { return !s.isChat(w.req.Model) }
	if s.embeddingsDue {
		s.admit(isEmbedding)
		s.embeddingsDue = false
	}

	// An overdue or urgent waiter stops admissions for the loaded chat model.
	// Asked before every grant, because granting the last high request of the
	// loaded model can make another one urgent.
	for s.forcing() == nil && s.grant(isChat) {
	}
	next := s.forcing()
	chatBusy := s.chatRunning()
	// Without one, the loaded model keeps its turn while it has requests. After
	// that the next model is that of the first waiter, in swap order, whose
	// model is not loaded.
	if next == nil && !chatBusy {
		order := s.swapOrder()
		if i := slices.IndexFunc(order, func(w *waiter) bool { return !s.loaded[w.req.Model] }); i >= 0 {
			next = order[i]
		}
	}
	// Embeddings carry on while chat requests drain. Once only they are in the
	// way of an operation, they are held back too.
	if next == nil || chatBusy {
		s.admit(isEmbedding)
	}
	if next == nil {
		return
	}
	model := next.req.Model
	if len(s.running) > 0 {
		s.draining = model
		return
	}
	s.start(model, nil)
}

// unloadIdle starts unloading the configured models that have had nothing to do
// for IdleUnload, if nothing runs and nothing waits. If it cannot start now, it
// is tried again at the next event or when the next model falls idle.
func (s *Scheduler) unloadIdle() {
	if s.closing || s.op != nil || len(s.running) > 0 {
		return
	}
	var due []string
	for _, m := range s.idleCandidates() {
		if s.idleIn(m) <= 0 {
			due = append(due, m)
			// Whatever happens next, the next try is a whole period away: a model
			// that stays loaded must not be tried again at once.
			s.touch(m)
		}
	}
	if len(due) > 0 {
		s.start("", due)
	}
}

// idleCandidates lists the configured models that may be unloaded for being
// idle: the loaded ones, or all of them if the loaded ones are not known, as
// after a restart.
func (s *Scheduler) idleCandidates() []string {
	if s.cfg.IdleUnload == 0 {
		return nil
	}
	out := slices.Sorted(maps.Keys(s.cfg.Chat))
	out = append(out, slices.Sorted(maps.Keys(s.cfg.Embedding))...)
	return slices.DeleteFunc(out, func(m string) bool { return s.confirmed && !s.loaded[m] })
}

// idleIn is how long until the model counts as idle.
func (s *Scheduler) idleIn(model string) time.Duration {
	since := s.started
	if t := s.active[model]; t.After(since) {
		since = t
	}
	return s.cfg.IdleUnload - time.Since(since)
}

// untilIdle is the time until the next model falls idle, while nothing runs and
// nothing waits. Only time passing is covered: every other change is an event.
func (s *Scheduler) untilIdle() (next time.Duration, ok bool) {
	if s.closing || s.op != nil || len(s.running) > 0 || len(s.queue) > 0 {
		return 0, false
	}
	for _, m := range s.idleCandidates() {
		if d := s.idleIn(m); d > 0 && (!ok || d < next) {
			next, ok = d, true
		}
	}
	return next, ok
}

// touch records that the model had something to do just now.
func (s *Scheduler) touch(model string) { s.active[model] = time.Now() }

// start runs a backend operation in a helper goroutine, so that the loop keeps
// serving cancellations, releases and snapshots meanwhile.
func (s *Scheduler) start(model string, idle []string) {
	s.op = &operation{model: model, idle: idle, started: time.Now()}
	s.lost = false
	go func() { s.results <- s.change(model, idle) }()
}

// change runs on the helper goroutine and touches no state. A switch is one
// operation, so that nothing can change the target halfway through.
func (s *Scheduler) change(model string, idle []string) opResult {
	call := func(timeout time.Duration, f func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(s.ctx, timeout)
		defer cancel()
		return f(ctx)
	}
	list := func() (models []LoadedModel, err error) {
		err = call(s.cfg.ProbeTimeout, func(ctx context.Context) (err error) {
			models, err = s.backend.Loaded(ctx)
			return err
		})
		return models, err
	}
	unload := func(m string) error {
		if err := call(s.cfg.UnloadTimeout, func(ctx context.Context) error { return s.backend.Unload(ctx, m) }); err != nil {
			return fmt.Errorf("unload %q: %w", m, err)
		}
		return nil
	}
	// Which models to unload is decided from a list read now. Loading a model
	// evicts nothing, so a chat switch unloads every other large model, whether
	// it is configured or not. A configured chat model goes whatever type the
	// server gives it, and a configured embedding model stays.
	var unloads []string
	switch {
	case len(idle) > 0:
		models, err := list()
		if err != nil {
			return opResult{changeErr: fmt.Errorf("list models: %w", err)}
		}
		for _, m := range models {
			if slices.Contains(idle, m.Name) {
				unloads = append(unloads, m.Name)
			}
		}
	case s.isChat(model):
		models, err := list()
		if err != nil {
			return opResult{changeErr: fmt.Errorf("list models: %w", err)}
		}
		for _, m := range models {
			// A configured chat model goes whatever type the server reports; one
			// that is not configured only if it is an llm; an embedding model
			// that is configured never.
			if m.Name == model || s.limit(m.Name) > 0 && !s.isChat(m.Name) || s.limit(m.Name) == 0 && !m.LLM {
				continue
			}
			if s.limit(m.Name) == 0 {
				slog.Info("unloading a model that is not configured, so that only one large model is loaded", "model", m.Name)
			}
			unloads = append(unloads, m.Name)
		}
	}
	for _, m := range unloads {
		if err := unload(m); err != nil {
			return opResult{changeErr: err}
		}
	}
	if model != "" {
		if err := call(s.cfg.LoadTimeout, func(ctx context.Context) error { return s.backend.Load(ctx, model) }); err != nil {
			return opResult{changeErr: fmt.Errorf("load %q: %w", model, err)}
		}
	}
	var r opResult
	r.loaded, r.probeErr = list()
	return r
}

func (s *Scheduler) finish(r opResult) {
	model, idle := s.op.model, s.op.idle != nil
	s.op = nil
	s.embeddingsDue = s.embeddingsDue || model != ""
	forTarget := func(w *waiter) bool { return w.req.Model == model }
	// A failed chat switch may have left any chat model loaded, or none.
	if (r.changeErr != nil || r.probeErr != nil) && s.isChat(model) {
		s.turnModel = ""
	}
	switch {
	case s.closing:
	case idle && (r.changeErr != nil || r.probeErr != nil):
		// Nobody waited for this, so nobody fails. It is tried again when the
		// models have been idle for another period.
		s.confirmed = false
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
			if s.limit(m.Name) > 0 {
				s.loaded[m.Name] = true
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
			s.touch(model)
			if s.isChat(model) {
				s.turnModel, s.turnEnd = model, time.Now().Add(s.cfg.MinTurn)
			}
			// The new model's waiters go first, however short the turn. Otherwise an
			// overdue waiter for another model could swap back before anything ran.
			s.admit(forTarget)
		}
	}
}

// swapOrder lists the queue in the order that chooses the next model: overdue
// waiters, longest waiting first, then the rest by priority and arrival.
func (s *Scheduler) swapOrder() []*waiter {
	order := slices.Clone(s.queue)
	slices.SortStableFunc(order, func(a, b *waiter) int {
		x, y := s.overdue(a), s.overdue(b)
		if x || y {
			return trueFirst(x, y)
		}
		return cmp.Compare(b.req.Priority, a.req.Priority)
	})
	return order
}

// compareSlot orders two waiters for a free slot of a loaded model; equal ones
// go by arrival. A starved one comes first, then the higher priority, then the
// app with the fewest requests on the model, then the app whose last request on
// it ended longest ago, so that apps take turns. The counts change with every
// grant.
func (s *Scheduler) compareSlot(a, b *waiter) int {
	x, y := s.starved(a), s.starved(b)
	if x || y {
		return trueFirst(x, y)
	}
	return cmp.Or(
		cmp.Compare(b.req.Priority, a.req.Priority),
		cmp.Compare(s.runningShare(a.req), s.runningShare(b.req)),
		s.lastServed(a.req).Compare(s.lastServed(b.req)),
	)
}

func trueFirst(a, b bool) int {
	switch {
	case a == b:
		return 0
	case a:
		return -1
	}
	return 1
}

func (s *Scheduler) overdue(w *waiter) bool {
	return time.Since(w.since) >= s.cfg.FairnessWait
}

// starved reports whether an overdue waiter's app has had nothing on the model
// for FairnessWait. Looking only at what runs now would let a backlog take
// every slot of a model that serves one request at a time.
func (s *Scheduler) starved(w *waiter) bool {
	return s.overdue(w) && s.runningShare(w.req) == 0 &&
		time.Since(s.lastServed(w.req)) >= s.cfg.FairnessWait
}

// lastServed is when a request of req's app on req's model last ended, or the
// zero time if none has.
func (s *Scheduler) lastServed(req Request) time.Time {
	return s.served[share{req.App, req.Model}]
}

// inTurn reports whether the model the last switch loaded is still within its
// minimum turn.
func (s *Scheduler) inTurn() bool {
	return s.turnModel != "" && time.Now().Before(s.turnEnd)
}

// forcesIn is how long until w, which waits for a model that is not loaded,
// stops admissions for the loaded chat model: when it is overdue, or at once if
// it is urgent, but not before the current turn is over. highWaiting is
// s.highWaiting().
func (s *Scheduler) forcesIn(w *waiter, highWaiting bool) time.Duration {
	d := s.cfg.FairnessWait - time.Since(w.since)
	if w.req.Priority == PriorityHigh && s.isChat(w.req.Model) && !highWaiting {
		d = 0 // urgent
	}
	if s.inTurn() {
		d = max(d, time.Until(s.turnEnd))
	}
	return d
}

// highWaiting reports whether a high request waits for a loaded chat model and
// is not held back by its app's limit.
func (s *Scheduler) highWaiting() bool {
	return slices.ContainsFunc(s.queue, func(w *waiter) bool {
		return w.req.Priority == PriorityHigh && s.isChat(w.req.Model) && s.loaded[w.req.Model] && !s.capped(w.req)
	})
}

// forcing returns the first waiter in swap order that stops admissions now, or
// nil.
func (s *Scheduler) forcing() *waiter {
	high := s.highWaiting()
	forces := func(w *waiter) bool { return !s.loaded[w.req.Model] && s.forcesIn(w, high) <= 0 }
	// This is asked before every grant, and mostly nobody forces: do not sort
	// the queue for that.
	if !slices.ContainsFunc(s.queue, forces) {
		return nil
	}
	order := s.swapOrder()
	return order[slices.IndexFunc(order, forces)]
}

// untilForced is the time until the next waiter starts to stop admissions. Only
// time passing is covered: every other change is an event, after which step runs.
func (s *Scheduler) untilForced() (next time.Duration, ok bool) {
	high := s.highWaiting()
	for _, w := range s.queue {
		if s.loaded[w.req.Model] {
			continue
		}
		if d := s.forcesIn(w, high); d > 0 && (!ok || d < next) {
			next, ok = d, true
		}
	}
	return next, ok
}

// admit grants leases to the matching waiters for as long as there is room.
func (s *Scheduler) admit(match func(*waiter) bool) {
	for s.grant(match) {
	}
}

// grant gives one lease to the matching waiter that is next for a slot, and
// reports whether there was one.
func (s *Scheduler) grant(match func(*waiter) bool) bool {
	var free []*waiter // in arrival order
	for _, w := range s.queue {
		model := w.req.Model
		if s.confirmed && s.loaded[model] && match(w) && s.runningFor(model) < s.limit(model) && !s.capped(w.req) {
			free = append(free, w)
		}
	}
	if len(free) == 0 {
		return false
	}
	w := slices.MinFunc(free, s.compareSlot)
	s.seq++
	w.lease = &Lease{s: s, req: w.req, seq: s.seq, started: time.Now()}
	s.running[w.lease] = true
	s.dequeue(w)
	w.reply <- reply{lease: w.lease}
	return true
}

// capped reports whether the app's own limit keeps the request from running.
func (s *Scheduler) capped(req Request) bool {
	limit := s.cfg.MaxParallel[req.App]
	if limit == 0 || !s.isChat(req.Model) {
		return false
	}
	n := 0
	for l := range s.running {
		if l.req.App == req.App && s.isChat(l.req.Model) {
			n++
		}
	}
	return n >= limit
}

// runningShare counts the requests of req's app on req's model.
func (s *Scheduler) runningShare(req Request) (n int) {
	for l := range s.running {
		if l.req.App == req.App && l.req.Model == req.Model {
			n++
		}
	}
	return n
}

func (s *Scheduler) dequeue(w *waiter) {
	s.touch(w.req.Model)
	s.queue = slices.DeleteFunc(s.queue, func(q *waiter) bool { return q == w })
}

func (s *Scheduler) fail(err error, match func(*waiter) bool) {
	s.queue = slices.DeleteFunc(s.queue, func(w *waiter) bool {
		if !match(w) {
			return false
		}
		s.touch(w.req.Model)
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
