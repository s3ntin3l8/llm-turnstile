package scheduler_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

// load is long enough for any probe, unload and load to finish, and much
// shorter than the fairness wait.
const load = 20 * time.Second

// overdue is longer than the fairness wait.
const overdue = 3 * time.Minute

const (
	prioLow  = scheduler.PriorityLow
	prioNorm = scheduler.PriorityNormal
	prioHigh = scheduler.PriorityHigh
)

func TestLoadedModelRunsInParallelUpToItsLimit(t *testing.T) {
	run(t, func(h *harness) {
		first, second, third := h.acquire("a"), h.acquire("a"), h.acquire("a")
		h.wait(load)
		first.wantGranted()
		second.wantGranted()
		third.wantWaiting()
		first.release()
		third.wantGranted()
		h.wantCalls("load a")
	})
}

func TestSwapWaitsForRunningRequests(t *testing.T) {
	run(t, func(h *harness) {
		a1, a2 := h.acquire("a"), h.acquire("a")
		h.wait(load)
		b := h.acquire("b")
		h.wait(load)
		a1.release()
		h.wait(load)
		b.wantWaiting()
		h.wantCalls("load a")
		a2.release()
		h.wait(load)
		b.wantGranted()
		h.wantCalls("load a, unload a, load b")
	})
}

func TestPriorityThenArrivalOrdersWaiters(t *testing.T) {
	run(t, func(h *harness) {
		running := h.acquire("b")
		h.wait(load)
		low, high1, high2 := h.acquireAt(prioLow, "b"), h.acquireAt(prioHigh, "b"), h.acquireAt(prioHigh, "b")
		running.release()
		high1.wantGranted()
		high2.wantWaiting()
		high1.release()
		high2.wantGranted()
		low.wantWaiting()
		high2.release()
		low.wantGranted()
	})
}

func TestPriorityChoosesTheNextModelButDoesNotInterruptTheLoadedOne(t *testing.T) {
	run(t, func(h *harness) {
		a1 := h.acquire("a")
		h.wait(load)
		b, c := h.acquireAt(prioLow, "b"), h.acquireAt(prioHigh, "c")
		a2 := h.acquire("a")
		a2.wantGranted() // the loaded model keeps being admitted
		a1.release()
		a2.release()
		h.wait(load)
		c.wantGranted()
		b.wantWaiting()
	})
}

func TestOverdueWaiterStopsAdmissionsAndForcesASwap(t *testing.T) {
	run(t, func(h *harness) {
		a1 := h.acquire("a")
		h.wait(load)
		b := h.acquire("b")
		h.wait(2*time.Minute - time.Second)
		a2 := h.acquire("a")
		a2.wantGranted()
		a2.release()
		h.wait(time.Second)
		a3 := h.acquire("a")
		a3.wantWaiting()
		if snap := h.s.Snapshot(); snap.State != scheduler.StateDraining || snap.Target != "b" {
			t.Fatalf("state %q target %q, want draining b", snap.State, snap.Target)
		}
		a1.release()
		h.wait(load)
		b.wantGranted()
		a3.wantWaiting()
		b.release()
		h.wait(load)
		a3.wantGranted()
	})
}

// The timer alone must stop admissions: no other event happens at that moment.
func TestOverdueWaiterShowsAsDrainingWithoutAnyOtherEvent(t *testing.T) {
	run(t, func(h *harness) {
		h.acquire("a")
		h.wait(load)
		h.acquire("b")
		h.wait(2 * time.Minute)
		if snap := h.s.Snapshot(); snap.State != scheduler.StateDraining {
			t.Fatalf("state %q, want draining", snap.State)
		}
	})
}

func TestLongestOverdueWaiterChoosesTheModel(t *testing.T) {
	run(t, func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		b := h.acquireAt(prioLow, "b")
		h.wait(time.Second)
		c := h.acquireAt(prioHigh, "c")
		h.wait(overdue)
		a.release()
		h.wait(load)
		b.wantGranted()
		c.wantWaiting()
	})
}

// With overdue waiters on both sides, each swap must still serve somebody.
func TestOverdueWaitersOnBothSidesAllRun(t *testing.T) {
	run(t, func(h *harness) {
		a1, a2 := h.acquire("a"), h.acquire("a")
		h.wait(load)
		a3, b1, b2 := h.acquire("a"), h.acquire("b"), h.acquire("b")
		h.wait(overdue)
		a1.release()
		a2.release()
		h.wait(time.Minute) // past the minimum turn of b
		b1.wantGranted()
		b1.release()
		h.wait(time.Minute)
		a3.wantGranted()
		b2.wantWaiting()
		a3.release()
		h.wait(load)
		b2.wantGranted()
		h.wantCalls("load a, unload a, load b, unload b, load a, unload a, load b")
	})
}

func TestOverdueWaiterOfTheSameModelBeatsPriority(t *testing.T) {
	run(t, func(h *harness) {
		running := h.acquire("b")
		h.wait(load)
		low := h.acquireAs("app-two", prioLow, "b")
		h.wait(overdue)
		high := h.acquireAt(prioHigh, "b")
		running.release()
		low.wantGranted()
		high.wantWaiting()
	})
}

// turns has a fairness wait much shorter than the minimum turn.
func turns() scheduler.Config {
	cfg := config()
	cfg.FairnessWait, cfg.MinTurn = 10*time.Second, 5*time.Minute
	return cfg
}

func TestMinimumTurnSharesSwapsBetweenBusyModels(t *testing.T) {
	run(t, func(h *harness) {
		const each = 40
		var requests sync.WaitGroup
		for range each {
			for _, model := range []string{"b", "c"} {
				requests.Go(func() {
					lease, err := h.s.Acquire(h.t.Context(), scheduler.Request{Model: model})
					if err != nil {
						h.t.Error(err)
						return
					}
					h.f.begin(model)
					time.Sleep(10 * time.Second)
					h.f.end(model)
					lease.Release(scheduler.OutcomeDone)
				})
			}
		}
		requests.Wait()
		// Without the turn this takes about one load per request once both
		// sides are overdue.
		loads := strings.Count(", "+h.f.history(), ", load ")
		h.t.Logf("%d loads for %d requests", loads, 2*each)
		if loads > each {
			t.Errorf("%d loads for %d requests", loads, 2*each)
		}
	})
}

func TestOverdueWaiterDrainsWhenTheTurnEnds(t *testing.T) {
	cfg := turns()
	cfg.MinTurn = time.Minute
	runWith(t, cfg, func(h *harness) {
		a1 := h.acquire("a")
		h.wait(load)
		b := h.acquire("b")
		h.wait(30 * time.Second)

		// b is overdue, but a has its turn.
		a2 := h.acquire("a")
		a2.wantGranted()
		a2.release()
		if snap := h.s.Snapshot(); snap.State != scheduler.StateReady {
			t.Fatalf("state %q during the turn, want ready", snap.State)
		}

		h.wait(30 * time.Second) // the turn ends; nothing else happens
		if snap := h.s.Snapshot(); snap.State != scheduler.StateDraining || snap.Target != "b" {
			t.Fatalf("state %q target %q, want draining b", snap.State, snap.Target)
		}
		a3 := h.acquire("a")
		a3.wantWaiting()
		a1.release()
		h.wait(load)
		b.wantGranted()
	})
}

func TestTurnDoesNotKeepAnIdleModelLoaded(t *testing.T) {
	runWith(t, turns(), func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		b := h.acquire("b")
		h.wait(load)
		a.release()
		h.wait(load)
		b.wantGranted()
	})
}

// wantNoTurn checks that an overdue waiter for b stops admissions for a.
func (h *harness) wantNoTurn() {
	h.t.Helper()
	b := h.acquire("b")
	h.wait(load)
	b.wantWaiting()
	h.acquire("a").wantWaiting()
}

func TestLostModelEndsItsTurn(t *testing.T) {
	runWith(t, turns(), func(h *harness) {
		a1, _ := h.acquire("a"), h.acquire("a")
		h.wait(load)
		// The backend still lists a afterwards: someone loaded it again.
		a1.releaseWith(scheduler.OutcomeModelLost)
		h.wantNoTurn()
	})
}

func TestProbeWithoutTheModelEndsItsTurn(t *testing.T) {
	runWith(t, turns(), func(h *harness) {
		h.acquire("e").releaseAfter(load)
		h.acquire("a").releaseAfter(load)
		h.f.drop("a")
		h.acquire("e").releaseAfter(load) // the probe after idle finds a gone
		h.f.add("a")
		h.acquire("a")
		h.wait(load)
		h.wantNoTurn()
	})
}

func TestFailedSwitchEndsTheTurn(t *testing.T) {
	runWith(t, turns(), func(h *harness) {
		h.acquire("a").releaseAfter(load)
		h.f.failOn("unload a")
		b := h.acquire("b")
		h.wait(load)
		b.wantError(scheduler.ErrLoadFailed)
		h.acquire("a")
		h.wait(load)
		h.wantNoTurn()
	})
}

// The minimum turn normally covers this too, but a tiny one must not let two
// overdue sides swap forever without serving anyone. It uses real time: inside a
// bubble no time passes between a load and the next decision.
func TestEveryLoadServesHoweverShortTheTurn(t *testing.T) {
	cfg := config()
	cfg.FairnessWait, cfg.MinTurn = time.Nanosecond, time.Nanosecond
	f := newFake(t, cfg)
	f.loadTime, f.probeTime = 0, 0
	s, err := scheduler.New(cfg, f)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var requests sync.WaitGroup
	for range 20 {
		for _, model := range []string{"b", "c"} {
			requests.Go(func() {
				lease, err := s.Acquire(ctx, scheduler.Request{Model: model})
				if err != nil {
					t.Error(err)
					return
				}
				f.begin(model)
				f.end(model)
				lease.Release(scheduler.OutcomeDone)
			})
		}
	}
	requests.Wait()
}

func TestCancelledWhileQueued(t *testing.T) {
	run(t, func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		b := h.acquire("b")
		b.cancel()
		synctest.Wait()
		b.wantError(context.Canceled)
		if queued := h.s.Snapshot().Queued; len(queued) != 0 {
			t.Fatalf("queued = %v, want none", queued)
		}
		a.release()
		h.wait(load)
		h.wantCalls("load a")
	})
}

func TestCancelRacingAGrantLeaksNoSlot(t *testing.T) {
	run(t, func(h *harness) {
		for range 500 {
			running := h.acquire("b")
			h.wait(load)
			next := h.acquire("b")
			go next.cancel()
			running.release()
			if next.err == nil {
				next.release()
			} else {
				next.wantError(context.Canceled)
			}
			if snap := h.s.Snapshot(); len(snap.Running)+len(snap.Queued) != 0 {
				t.Fatalf("left over: %+v", snap)
			}
		}
	})
}

func TestCancelDuringASlowLoadLetsItFinish(t *testing.T) {
	run(t, func(h *harness) {
		h.f.loadTime = time.Minute
		a := h.acquire("a")
		h.wait(time.Second)

		start := time.Now()
		if snap := h.s.Snapshot(); snap.State != scheduler.StateLoading || snap.Target != "a" {
			t.Fatalf("state %q target %q, want loading a", snap.State, snap.Target)
		}
		a.cancel()
		synctest.Wait()
		a.wantError(context.Canceled)
		if waited := time.Since(start); waited != 0 {
			t.Fatalf("snapshot and cancel waited %v for the load", waited)
		}

		h.wait(2 * time.Minute)
		if snap := h.s.Snapshot(); !slices.Equal(snap.Loaded, []string{"a"}) {
			t.Fatalf("loaded = %v, want a", snap.Loaded)
		}
		h.wantCalls("load a")
	})
}

func TestLoadFailureFailsOnlyThatModel(t *testing.T) {
	run(t, func(h *harness) {
		h.f.failOn("load b")
		a := h.acquire("a")
		h.wait(load)
		b1, b2, c := h.acquire("b"), h.acquire("b"), h.acquire("c")
		a.release()
		h.wait(load)
		b1.wantError(scheduler.ErrLoadFailed)
		b2.wantError(scheduler.ErrLoadFailed)
		c.wantGranted()
	})
}

func TestUnloadFailure(t *testing.T) {
	run(t, func(h *harness) {
		h.f.failOn("unload a")
		a := h.acquire("a")
		h.wait(load)
		b := h.acquire("b")
		a.release()
		h.wait(load)
		b.wantError(scheduler.ErrLoadFailed)
		again := h.acquire("a")
		h.wait(load)
		again.wantGranted()
	})
}

func TestLoadThatDoesNotStickGrantsNothing(t *testing.T) {
	run(t, func(h *harness) {
		h.f.forgetLoad = true
		a := h.acquire("a")
		h.wait(load)
		a.wantError(scheduler.ErrLoadFailed)
	})
}

func TestLoadTimeout(t *testing.T) {
	run(t, func(h *harness) {
		h.f.loadTime = time.Hour
		a := h.acquire("a")
		h.wait(6 * time.Minute)
		a.wantError(scheduler.ErrLoadFailed)
		a.wantError(context.DeadlineExceeded)
	})
}

func TestUnreachableBackend(t *testing.T) {
	run(t, func(h *harness) {
		h.f.failOn("probe")
		a, b := h.acquire("a"), h.acquire("b")
		h.wait(load)
		a.wantError(scheduler.ErrBackendUnavailable)
		b.wantError(scheduler.ErrBackendUnavailable)
		h.f.failOn()
		again := h.acquire("a")
		h.wait(load)
		again.wantGranted()
	})
}

func TestUnknownModelIsRejectedAtOnce(t *testing.T) {
	run(t, func(h *harness) {
		h.acquire("nope").wantError(scheduler.ErrUnknownModel)
		h.wantCalls("")
	})
}

func TestAlreadyLoadedModelIsNotReloaded(t *testing.T) {
	run(t, func(h *harness) {
		h.f.add("a")
		a := h.acquire("a")
		h.wait(load)
		a.wantGranted()
		h.wantCalls("")
	})
}

func TestOtherLargeModelsAreUnloadedFirst(t *testing.T) {
	run(t, func(h *harness) {
		h.f.add("b")
		h.f.add("c")
		h.f.add("e")
		h.f.add("unconfigured")
		a := h.acquire("a")
		h.wait(time.Minute)
		a.wantGranted()
		// The embedding model stays; the unconfigured large model goes too.
		h.wantCalls("unload b, unload c, unload unconfigured, load a")
	})
}

func TestLoadedStateIsReadAgainAfterIdle(t *testing.T) {
	run(t, func(h *harness) {
		first := h.acquire("a")
		h.wait(load)
		first.release()
		h.f.drop("a") // it expired
		second := h.acquire("a")
		h.wait(load)
		second.wantGranted()
		h.wantCalls("load a, load a")
	})
}

func TestLostModelIsLoadedAgainBeforeTheNextGrant(t *testing.T) {
	run(t, func(h *harness) {
		a1, a2 := h.acquire("a"), h.acquire("a")
		h.wait(load)
		a3 := h.acquire("a")
		h.f.drop("a")
		a1.releaseWith(scheduler.OutcomeModelLost)
		h.wait(load)
		a3.wantWaiting() // a2 has not been released yet
		a2.release()
		h.wait(load)
		a3.wantGranted()
		h.wantCalls("load a, load a")
	})
}

func TestModelLostWhileProbingIsProbedAgain(t *testing.T) {
	run(t, func(h *harness) {
		a1, a2 := h.acquire("a"), h.acquire("a")
		h.wait(load)
		a3 := h.acquire("a")
		h.f.probeTime = time.Second
		a1.releaseWith(scheduler.OutcomeModelLost) // starts a probe that still sees a
		h.f.drop("a")
		a2.releaseWith(scheduler.OutcomeModelLost)
		h.wait(load)
		a3.wantGranted()
		h.wantCalls("load a, load a")
	})
}

func TestEmbeddingsRunAlongsideTheChatModel(t *testing.T) {
	run(t, func(h *harness) {
		h.acquire("e").releaseAfter(load)
		a := h.acquire("a")
		h.wait(load)
		e1, e2, e3 := h.acquire("e"), h.acquire("e"), h.acquire("e")
		a.wantGranted()
		e1.wantGranted()
		e2.wantGranted()
		e3.wantWaiting() // limit 2
		h.wantCalls("load e, load a")
	})
}

func TestEmbeddingsAndASwapTakeTurns(t *testing.T) {
	run(t, func(h *harness) {
		e1 := h.acquire("e")
		h.wait(load)
		e1.release()
		a := h.acquire("a")
		h.wait(load)
		b := h.acquire("b")
		h.wait(overdue)

		// While chat requests drain, embeddings carry on.
		e2 := h.acquire("e")
		e2.wantGranted()

		// Once only the embedding is in the way, no new one starts.
		a.release()
		e3 := h.acquire("e")
		h.wait(load)
		e3.wantWaiting()
		b.wantWaiting()

		h.f.loadTime = 30 * time.Second
		e2.release()
		h.wait(time.Second)
		e3.wantWaiting() // nothing starts during the unload and load
		h.wait(2 * time.Minute)
		b.wantGranted()
		e3.wantGranted()
	})
}

func TestWaitingEmbeddingsRunBeforeAnOverdueSwapBack(t *testing.T) {
	run(t, func(h *harness) {
		h.acquire("e").releaseAfter(load)
		a1, a2 := h.acquire("a"), h.acquire("a")
		h.wait(load)
		a3, b := h.acquire("a"), h.acquire("b")
		h.wait(overdue)
		a1.release()
		a2.release() // starts the swap to b
		e := h.acquire("e")
		e.wantWaiting()
		h.wait(load)
		// a3 is overdue too, but the embedding does not wait for a swap back.
		b.wantGranted()
		e.wantGranted()
		a3.wantWaiting()
	})
}

// Retries of a model that fails to load must not keep embeddings waiting.
func TestEmbeddingsRunBetweenFailingLoads(t *testing.T) {
	run(t, func(h *harness) {
		h.acquire("e").releaseAfter(load)
		h.f.failOn("load b", "load c")
		b, e, c := h.acquire("b"), h.acquire("e"), h.acquire("c")
		h.wait(6 * time.Second) // only the load of b has ended
		b.wantError(scheduler.ErrLoadFailed)
		e.wantGranted()
		c.wantWaiting()
	})
}

// A request competing with a load cancels it, even one for a loaded model.
func TestNothingIsGrantedDuringALoad(t *testing.T) {
	run(t, func(h *harness) {
		h.acquire("e").releaseAfter(load)
		h.acquire("a").releaseAfter(load)
		h.f.loadTime = 30 * time.Second
		f := h.acquire("f")
		h.wait(time.Second)
		a, e := h.acquire("a"), h.acquire("e")
		a.wantWaiting()
		e.wantWaiting()
		h.wait(time.Minute)
		f.wantGranted()
		a.wantGranted()
		e.wantGranted()
	})
}

// Loading an embedding model is a load like any other: it waits for chat
// requests, under the same fairness rule.
func TestEmbeddingLoadWaitsForChatRequests(t *testing.T) {
	run(t, func(h *harness) {
		a1 := h.acquire("a")
		h.wait(load)
		f := h.acquire("f")
		a2 := h.acquire("a")
		a2.wantGranted()
		a2.release()
		h.wait(overdue)
		a3 := h.acquire("a")
		a3.wantWaiting()
		h.wantCalls("load a")
		a1.release()
		h.wait(load)
		f.wantGranted()
		a3.wantGranted()
		h.wantCalls("load a, load f")
	})
}

func TestSnapshot(t *testing.T) {
	run(t, func(h *harness) {
		h.acquireAt(prioHigh, "a")
		h.wait(load)
		h.acquire("b")
		h.wait(10 * time.Second)
		snap := h.s.Snapshot()
		if snap.State != scheduler.StateReady || !slices.Equal(snap.Loaded, []string{"a"}) {
			t.Errorf("state %q loaded %v, want ready and a", snap.State, snap.Loaded)
		}
		// The lease was granted after a probe, a list, a load and a probe.
		running := scheduler.Entry{App: "app", Model: "a", Priority: prioHigh, Elapsed: 10*time.Second + load - 5030*time.Millisecond}
		if !slices.Equal(snap.Running, []scheduler.Entry{running}) {
			t.Errorf("running = %+v, want %+v", snap.Running, running)
		}
		queued := scheduler.Entry{App: "app", Model: "b", Elapsed: 10 * time.Second}
		if !slices.Equal(snap.Queued, []scheduler.Entry{queued}) {
			t.Errorf("queued = %+v, want %+v", snap.Queued, queued)
		}
	})
}

func TestDoubleReleaseFreesOneSlot(t *testing.T) {
	run(t, func(h *harness) {
		first := h.acquire("b")
		h.wait(load)
		second, third := h.acquire("b"), h.acquire("b")
		first.release()
		first.lease.Release(scheduler.OutcomeDone)
		first.lease.Release(scheduler.OutcomeModelLost)
		synctest.Wait()
		second.wantGranted()
		third.wantWaiting()
		if n := len(h.s.Snapshot().Running); n != 1 {
			t.Fatalf("%d running, want 1", n)
		}
	})
}

func TestClose(t *testing.T) {
	run(t, func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		a.release()
		held := h.acquire("a")
		h.wait(load)
		h.f.loadTime = time.Hour
		f := h.acquire("f")
		b := h.acquire("b")
		held.release()
		h.wait(time.Second) // loading

		start := time.Now()
		h.s.Close()
		h.s.Close()
		synctest.Wait()
		if waited := time.Since(start); waited != 0 {
			t.Fatalf("Close waited %v for the load", waited)
		}
		f.wantError(scheduler.ErrClosed)
		b.wantError(scheduler.ErrClosed)
		h.acquire("a").wantError(scheduler.ErrClosed)
		held.lease.Release(scheduler.OutcomeDone)
		if state := h.s.Snapshot().State; state != scheduler.StateClosed {
			t.Fatalf("state %q, want closed", state)
		}
	})
}

func TestCancelledContextIsNotQueued(t *testing.T) {
	run(t, func(h *harness) {
		ctx, cancel := context.WithCancel(h.t.Context())
		cancel()
		_, err := h.s.Acquire(ctx, scheduler.Request{Model: "a"})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error %v, want canceled", err)
		}
		h.wait(load)
		h.wantCalls("")
	})
}

func TestNewRejectsBadConfig(t *testing.T) {
	for name, cfg := range map[string]scheduler.Config{
		"empty name":     {Chat: map[string]int{"": 1}},
		"zero limit":     {Chat: map[string]int{"a": 0}},
		"both kinds":     {Chat: map[string]int{"a": 1}, Embedding: map[string]int{"a": 1}},
		"negative value": {FairnessWait: -1},
		"negative turn":  {MinTurn: -1},
		"negative cap":   {MaxParallel: map[string]int{"app": -1}},
	} {
		if s, err := scheduler.New(cfg, nil); err == nil {
			s.Close()
			t.Errorf("%s: no error", name)
		}
	}
}
