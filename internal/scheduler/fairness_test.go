package scheduler_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

// Model d serves four requests at once.

func (h *harness) backlog(n int, app string, priority scheduler.Priority, model string) []*pending {
	h.t.Helper()
	calls := make([]*pending, n)
	for i := range calls {
		calls[i] = h.acquireAs(app, priority, model)
	}
	return calls
}

// running counts the requests each app has running.
func (h *harness) running() map[string]int {
	n := map[string]int{}
	for _, e := range h.s.Snapshot().Running {
		n[e.App]++
	}
	return n
}

func (h *harness) wantRunning(one, two int) {
	h.t.Helper()
	if got := h.running(); got["app-one"] != one || got["app-two"] != two {
		h.t.Fatalf("running = %v, want app-one %d and app-two %d", got, one, two)
	}
}

// releaseOldest ends the longest running request of the app.
func (h *harness) releaseOldest(calls []*pending) []*pending {
	h.t.Helper()
	i := slices.IndexFunc(calls, func(p *pending) bool { return p.finished() })
	if i < 0 {
		h.t.Fatal("none of the requests is running")
	}
	calls[i].release()
	return slices.Delete(calls, i, i+1)
}

func TestOneAppAloneFillsEverySlot(t *testing.T) {
	run(t, func(h *harness) {
		h.backlog(6, "app-one", prioNorm, "d")
		h.wait(load)
		h.wantRunning(4, 0)
	})
}

func TestTwoBacklogsShareTheSlots(t *testing.T) {
	run(t, func(h *harness) {
		one := h.backlog(10, "app-one", prioNorm, "d")
		h.wait(load)
		two := h.backlog(10, "app-two", prioNorm, "d")
		h.wantRunning(4, 0)

		one = h.releaseOldest(one)
		h.wantRunning(3, 1) // the late app gets the next free slot
		one = h.releaseOldest(one)
		h.wantRunning(2, 2)
		for range 3 {
			one = h.releaseOldest(one)
			h.wantRunning(2, 2)
			two = h.releaseOldest(two)
			h.wantRunning(2, 2)
		}
	})
}

// Both queued before the model is loaded, so the first grants share at once.
func TestSlotsAreSharedAtTheFirstGrant(t *testing.T) {
	run(t, func(h *harness) {
		h.backlog(5, "app-one", prioNorm, "d")
		h.backlog(5, "app-two", prioNorm, "d")
		h.wait(load)
		h.wantRunning(2, 2)
	})
}

func TestEmbeddingSlotsAreShared(t *testing.T) {
	run(t, func(h *harness) {
		one := h.backlog(4, "app-one", prioNorm, "e")
		h.wait(load)
		h.backlog(4, "app-two", prioNorm, "e")
		h.releaseOldest(one)
		h.wantRunning(1, 1)
	})
}

func TestPriorityBeatsTheFewestRunning(t *testing.T) {
	run(t, func(h *harness) {
		one := h.backlog(4, "app-one", prioNorm, "d")
		h.wait(load)
		h.backlog(1, "app-two", prioNorm, "d")
		h.backlog(1, "app-one", prioHigh, "d")
		h.releaseOldest(one)
		h.wantRunning(4, 0)
	})
}

func TestOldBacklogDoesNotDefeatSharingOrPriority(t *testing.T) {
	run(t, func(h *harness) {
		one := h.backlog(12, "app-one", prioNorm, "d")
		h.wait(load)
		h.wait(overdue)
		h.backlog(2, "app-two", prioNorm, "d")
		one = h.releaseOldest(one)
		h.wantRunning(3, 1)
		h.releaseOldest(one)
		h.wantRunning(2, 2)
	})
}

// With one slot an app has nothing running whenever the slot is free, so what
// counts is how long it has had nothing.
func TestOldBacklogDoesNotTakeOverASingleSlot(t *testing.T) {
	run(t, func(h *harness) {
		one := h.backlog(5, "app-one", prioNorm, "b")
		h.wait(load)
		h.wait(overdue)
		high := h.acquireAs("app-two", prioHigh, "b")
		h.releaseOldest(one)
		high.wantGranted()
	})
}

func TestLowPriorityIsNotStarved(t *testing.T) {
	run(t, func(h *harness) {
		running := h.acquireAs("app-one", prioHigh, "b")
		h.wait(load)
		low := h.acquireAs("app-two", prioLow, "b")
		start := time.Now()
		for !low.finished() {
			next := h.acquireAs("app-one", prioHigh, "b")
			h.wait(10 * time.Second)
			running.release()
			running = next
			if time.Since(start) > 2*overdue {
				t.Fatal("the low request never ran")
			}
		}
		low.wantGranted()
		if waited := time.Since(start); waited < 2*time.Minute {
			t.Errorf("the low request ran after %v, ahead of higher ones", waited)
		}
	})
}

// patient has a fairness wait that no test reaches, and a long turn.
func patient() scheduler.Config {
	cfg := config()
	cfg.FairnessWait, cfg.MinTurn = time.Hour, time.Minute
	return cfg
}

func TestUrgentSwapWaitsForTheTurnAndNoLonger(t *testing.T) {
	runWith(t, patient(), func(h *harness) {
		a1 := h.acquire("a")
		h.wait(load)
		b := h.acquireAt(prioHigh, "b")
		h.wait(30 * time.Second)
		a2 := h.acquire("a")
		a2.wantGranted() // within the turn
		a2.release()
		if state := h.s.Snapshot().State; state != scheduler.StateReady {
			t.Fatalf("state %q during the turn, want ready", state)
		}

		h.wait(30 * time.Second) // the turn ends; nothing else happens
		if snap := h.s.Snapshot(); snap.State != scheduler.StateDraining || snap.Target != "b" {
			t.Fatalf("state %q target %q, want draining b", snap.State, snap.Target)
		}
		h.acquire("a").wantWaiting()
		a1.release()
		h.wait(load)
		b.wantGranted()
	})
}

func TestNormalPriorityDoesNotSwapEarly(t *testing.T) {
	runWith(t, patient(), func(h *harness) {
		h.acquire("a")
		h.wait(load)
		h.acquire("b")
		h.wait(10 * time.Minute)
		h.acquire("a").wantGranted()
	})
}

func TestHighWaiterOfTheLoadedModelHoldsOffAnUrgentSwap(t *testing.T) {
	runWith(t, patient(), func(h *harness) {
		a1, a2 := h.acquireAt(prioHigh, "a"), h.acquireAt(prioHigh, "a")
		h.wait(load)
		a3 := h.acquireAt(prioHigh, "a")
		a4 := h.acquire("a")
		b := h.acquireAt(prioHigh, "b")
		h.wait(2 * time.Minute)
		if state := h.s.Snapshot().State; state != scheduler.StateReady {
			t.Fatalf("state %q, want ready", state)
		}

		// Once the last high request of a has its slot, b is urgent.
		h.f.end("a")
		h.f.end("a")
		a1.lease.Release(scheduler.OutcomeDone)
		a2.lease.Release(scheduler.OutcomeDone)
		h.wait(0)
		a3.wantGranted()
		a4.wantWaiting()
		a3.release()
		h.wait(load)
		b.wantGranted()
	})
}

func TestHighEmbeddingDoesNotHideAnUrgentSwap(t *testing.T) {
	runWith(t, patient(), func(h *harness) {
		h.acquire("a")
		h.wait(load)
		h.acquireAt(prioHigh, "f")
		h.acquireAt(prioHigh, "b")
		h.wait(time.Minute)
		if snap := h.s.Snapshot(); snap.State != scheduler.StateDraining || snap.Target != "b" {
			t.Fatalf("state %q target %q, want draining b", snap.State, snap.Target)
		}
	})
}

func TestSteadyHighTrafficSwapsNoMoreThanOncePerTurn(t *testing.T) {
	runWith(t, patient(), func(h *harness) {
		const lasts = 10 * time.Minute
		ctx, cancel := context.WithTimeout(h.t.Context(), lasts)
		defer cancel()
		var clients sync.WaitGroup
		for _, model := range []string{"b", "c"} {
			for range 3 {
				clients.Go(func() {
					for ctx.Err() == nil {
						lease, err := h.s.Acquire(ctx, scheduler.Request{Priority: prioHigh, Model: model})
						if err != nil {
							return
						}
						h.f.begin(model)
						time.Sleep(7 * time.Second)
						h.f.end(model)
						lease.Release(scheduler.OutcomeDone)
						time.Sleep(time.Second)
					}
				})
			}
		}
		clients.Wait()
		loads := strings.Count(", "+h.f.history(), ", load ")
		h.t.Logf("%d loads in %v", loads, lasts)
		// FairnessWait is an hour, so only a high request can have swapped, and
		// only where the other side had none queued.
		if most := int(lasts/patient().MinTurn) + 1; loads > most {
			t.Errorf("%d loads in %v, want at most %d", loads, lasts, most)
		}
	})
}

// Normal requests keep the loaded model busy, and a high one arrives only now
// and then, so the other side is urgent as soon as the turn ends.
func TestUrgentSwapsNoMoreThanOncePerTurn(t *testing.T) {
	runWith(t, patient(), func(h *harness) {
		const lasts = 10 * time.Minute
		ctx, cancel := context.WithTimeout(h.t.Context(), lasts)
		defer cancel()
		var clients sync.WaitGroup
		client := func(model string, priority scheduler.Priority, takes, pause time.Duration) {
			clients.Go(func() {
				for ctx.Err() == nil {
					lease, err := h.s.Acquire(ctx, scheduler.Request{Priority: priority, Model: model})
					if err != nil {
						return
					}
					h.f.begin(model)
					time.Sleep(takes)
					h.f.end(model)
					lease.Release(scheduler.OutcomeDone)
					time.Sleep(pause)
				}
			})
		}
		for _, model := range []string{"a", "d"} {
			// Different lengths, so that the model is never idle for a moment.
			client(model, prioNorm, 7*time.Second, 0)
			client(model, prioNorm, 11*time.Second, 0)
			client(model, prioHigh, time.Second, 29*time.Second)
		}
		clients.Wait()
		loads := strings.Count(", "+h.f.history(), ", load ")
		h.t.Logf("%d loads in %v", loads, lasts)
		most := int(lasts/patient().MinTurn) + 1
		if loads > most || loads < most/2 {
			t.Errorf("%d loads in %v, want at most %d, and swaps to happen", loads, lasts, most)
		}
	})
}

// capped limits app-one to one chat request.
func capped() scheduler.Config {
	cfg := patient()
	cfg.MaxParallel = map[string]int{"app-one": 1}
	return cfg
}

func TestMaxParallelDoesNotBlockOtherApps(t *testing.T) {
	runWith(t, capped(), func(h *harness) {
		one := h.backlog(3, "app-one", prioHigh, "d")
		h.wait(load)
		h.wantRunning(1, 0) // three slots stay free
		h.backlog(2, "app-two", prioLow, "d")
		h.wantRunning(1, 2)
		h.releaseOldest(one)
		h.wantRunning(1, 2)
	})
}

func TestMaxParallelDoesNotCountEmbeddings(t *testing.T) {
	runWith(t, capped(), func(h *harness) {
		h.f.add("d")
		h.f.add("e")
		h.backlog(2, "app-one", prioNorm, "e")
		h.wait(load)
		h.wantRunning(2, 0)
		h.backlog(1, "app-one", prioNorm, "d")
		h.wait(load)
		h.wantRunning(3, 0)
	})
}

// A high request that only waits for its app's limit could not be served, so it
// does not hold off an urgent swap.
func TestCappedHighWaiterDoesNotHoldOffAnUrgentSwap(t *testing.T) {
	runWith(t, capped(), func(h *harness) {
		h.acquireAs("app-one", prioHigh, "d")
		h.wait(load)
		h.acquireAs("app-one", prioHigh, "d").wantWaiting()
		h.acquireAs("app-two", prioHigh, "b")
		h.wait(time.Minute)
		if snap := h.s.Snapshot(); snap.State != scheduler.StateDraining || snap.Target != "b" {
			t.Fatalf("state %q target %q, want draining b", snap.State, snap.Target)
		}
	})
}

// The timer alone must act for a waiter that arrived after a patient one.
func TestLaterUrgentWaiterWakesTheScheduler(t *testing.T) {
	runWith(t, patient(), func(h *harness) {
		h.acquire("a")
		h.wait(load)
		h.acquire("b")
		h.acquireAt(prioHigh, "c")
		h.wait(time.Minute)
		if snap := h.s.Snapshot(); snap.State != scheduler.StateDraining || snap.Target != "c" {
			t.Fatalf("state %q target %q, want draining c", snap.State, snap.Target)
		}
	})
}

// Both slots are free in the same step, after a probe. Granting the last high
// request of a makes b urgent at once, so the normal one does not get the other.
func TestUrgencyIsAskedBeforeEveryGrant(t *testing.T) {
	runWith(t, patient(), func(h *harness) {
		a1, a2 := h.acquire("a"), h.acquire("a")
		h.wait(load)
		a3 := h.acquireAt(prioHigh, "a")
		a4 := h.acquire("a")
		h.acquireAt(prioHigh, "b")

		h.f.probeTime = time.Second
		a1.releaseWith(scheduler.OutcomeModelLost) // starts a probe
		a2.release()
		h.wait(load)
		a3.wantGranted()
		a4.wantWaiting()
	})
}

// wantTurns releases the running request of model b, one at a time, and checks
// which app gets the slot next.
func (h *harness) wantTurns(running *pending, queued map[string][]*pending, apps ...string) *pending {
	h.t.Helper()
	for _, app := range apps {
		h.wait(time.Second) // so that no two requests end at the same time
		running.release()
		running, queued[app] = queued[app][0], queued[app][1:]
		running.wantGranted()
	}
	return running
}

func TestAppsTakeTurnsOnASingleSlot(t *testing.T) {
	run(t, func(h *harness) {
		one := h.backlog(6, "app-one", prioNorm, "b")
		h.wait(load)
		queued := map[string][]*pending{"app-one": one[1:]}
		// Alone, an app is served in the order of its requests.
		running := h.wantTurns(one[0], queued, "app-one", "app-one")

		// A late second app gets the next slot, and from then on they alternate.
		queued["app-two"] = h.backlog(3, "app-two", prioNorm, "b")
		running = h.wantTurns(running, queued, "app-two", "app-one", "app-two")

		queued["app-three"] = h.backlog(2, "app-three", prioNorm, "b")
		h.wantTurns(running, queued, "app-three", "app-one", "app-two", "app-three", "app-one")
	})
}

// With two slots and three apps the counts tie at every release.
func TestAppsTakeTurnsWhenTheCountsAreEqual(t *testing.T) {
	run(t, func(h *harness) {
		one := h.backlog(4, "app-one", prioNorm, "a")
		two := h.backlog(4, "app-two", prioNorm, "a")
		three := h.backlog(4, "app-three", prioNorm, "a")
		h.wait(load) // grants one of app-one and one of app-two
		for _, turn := range []struct{ ends, starts *pending }{
			{one[0], three[0]},
			{two[0], one[1]},
			{three[0], two[1]},
			{one[1], three[1]},
		} {
			turn.starts.wantWaiting()
			h.wait(time.Second)
			turn.ends.release()
			turn.starts.wantGranted()
		}
	})
}
