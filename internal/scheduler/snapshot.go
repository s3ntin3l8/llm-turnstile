package scheduler

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

// State is what the scheduler is doing.
type State string

const (
	StateReady     State = "ready"     // serving, or idle
	StateDraining  State = "draining"  // waiting for requests to finish
	StateProbing   State = "probing"   // reading the loaded models
	StateLoading   State = "loading"   // unloading and loading
	StateUnloading State = "unloading" // unloading models that have been idle
	StateClosed    State = "closed"
)

// Snapshot is a view of the scheduler at one moment.
type Snapshot struct {
	State  State
	Target string // the model being drained for or loaded
	// OperationElapsed is how long the load or probe under way has run, or zero.
	OperationElapsed time.Duration
	// Loaded lists the configured models the backend last reported.
	Loaded  []string
	Running []Entry // oldest lease first
	Queued  []Entry // in arrival order
}

// Entry is one running or queued request.
type Entry struct {
	App      string
	Model    string
	Priority Priority
	Elapsed  time.Duration // time spent running, or waiting
}

// Snapshot reports the current state. It does not wait for backend calls.
func (s *Scheduler) Snapshot() Snapshot {
	reply := make(chan Snapshot, 1)
	if !s.do(func() { reply <- s.snapshot() }) {
		return Snapshot{State: StateClosed}
	}
	return <-reply
}

func (s *Scheduler) snapshot() Snapshot {
	snap := Snapshot{State: StateReady, Loaded: slices.Sorted(maps.Keys(s.loaded))}
	if s.op != nil {
		snap.OperationElapsed = time.Since(s.op.started)
	}
	switch {
	case s.closing:
		snap.State = StateClosed
	case s.op != nil && s.op.idle != nil:
		snap.State = StateUnloading
	case s.op != nil && s.op.model == "":
		snap.State = StateProbing
	case s.op != nil:
		snap.State, snap.Target = StateLoading, s.op.model
	case s.draining != "":
		snap.State, snap.Target = StateDraining, s.draining
	}
	entry := func(req Request, since time.Time) Entry {
		return Entry{App: req.App, Model: req.Model, Priority: req.Priority, Elapsed: time.Since(since)}
	}
	leases := slices.SortedFunc(maps.Keys(s.running), func(a, b *Lease) int { return cmp.Compare(a.seq, b.seq) })
	for _, l := range leases {
		snap.Running = append(snap.Running, entry(l.req, l.started))
	}
	for _, w := range s.queue {
		snap.Queued = append(snap.Queued, entry(w.req, w.since))
	}
	return snap
}
