package scheduler_test

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

const idleAfter = 10 * time.Minute

func idleConfig() scheduler.Config {
	cfg := config()
	cfg.IdleUnload = idleAfter
	return cfg
}

func TestChatSwitchUnloadsAnyOtherLargeModelButNotEmbeddings(t *testing.T) {
	run(t, func(h *harness) {
		h.f.add("b")
		h.f.add("e")
		h.f.add("unconfigured")
		h.f.add("unconfigured-embedding")
		h.f.notLLM["unconfigured-embedding"] = true
		a := h.acquire("a")
		h.wait(time.Minute)
		a.wantGranted()
		h.wantCalls("unload b, unload unconfigured, load a")
	})
}

// Whatever type the server gives a model the config calls an embedding model,
// the config is what the proxy goes by.
func TestConfiguredEmbeddingModelStaysWhateverItsType(t *testing.T) {
	run(t, func(h *harness) {
		h.f.add("e")
		h.f.asLLM["e"] = true
		a := h.acquire("a")
		h.wait(load)
		a.wantGranted()
		h.wantCalls("load a")
	})
}

// A configured chat model is unloaded on a switch whatever type the server
// reports for it.
func TestConfiguredChatModelGoesWhateverItsType(t *testing.T) {
	run(t, func(h *harness) {
		h.f.add("b")
		h.f.notLLM["b"] = true
		h.f.add("e")
		a := h.acquire("a")
		h.wait(load)
		a.wantGranted()
		h.wantCalls("unload b, load a")
	})
}

func TestEmbeddingLoadUnloadsNothing(t *testing.T) {
	run(t, func(h *harness) {
		h.f.add("a")
		h.f.add("unconfigured")
		e := h.acquire("e")
		h.wait(load)
		e.wantGranted()
		h.wantCalls("load e")
	})
}

func TestUnloadsAreDecidedFromAListReadAtTheSwitch(t *testing.T) {
	run(t, func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		a.release()
		// Someone loads a model by hand after the scheduler last looked.
		h.f.add("unconfigured")
		b := h.acquire("b")
		h.wait(load)
		b.wantGranted()
		h.wantCalls("load a, unload a, unload unconfigured, load b")
	})
}

func TestFailedUnloadOfAnotherModelFailsTheSwitch(t *testing.T) {
	run(t, func(h *harness) {
		h.f.add("unconfigured")
		h.f.failOn("unload unconfigured")
		a := h.acquire("a")
		h.wait(load)
		a.wantError(scheduler.ErrLoadFailed)
		h.wantCalls("unload unconfigured")
	})
}

func TestIdleModelIsUnloaded(t *testing.T) {
	runWith(t, idleConfig(), func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		a.release()
		h.wait(idleAfter - time.Minute)
		h.wantCalls("load a")
		h.wait(2 * time.Minute)
		h.wantCalls("load a, unload a")
		if snap := h.s.Snapshot(); len(snap.Loaded) != 0 || snap.State != scheduler.StateReady {
			t.Errorf("snapshot after the unload = %+v", snap)
		}
	})
}

func TestIdleTimeIsPerModel(t *testing.T) {
	runWith(t, idleConfig(), func(h *harness) {
		h.f.add("a")
		e := h.acquire("e")
		h.wait(load)
		e.release()
		// Embeddings in use do not keep the chat model loaded.
		for range 15 {
			h.acquire("e").releaseAfter(time.Minute)
		}
		h.wantCalls("load e, unload a")
		if h.f.loaded["a"] || !h.f.loaded["e"] {
			t.Errorf("loaded = %v, want only e", h.f.loaded)
		}
	})
}

func TestBusyModelIsNotUnloaded(t *testing.T) {
	runWith(t, idleConfig(), func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		h.wait(3 * idleAfter) // the request runs for a long time
		h.s.Snapshot()        // any event makes the scheduler look again
		h.wait(time.Second)
		h.wantCalls("load a")
		a.release()
		h.wait(idleAfter + time.Minute)
		h.wantCalls("load a, unload a")
	})
}

func TestWaitingRequestKeepsIdleUnloadAway(t *testing.T) {
	cfg := idleConfig()
	cfg.FairnessWait = 5 * idleAfter
	runWith(t, cfg, func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		b := h.acquire("b")
		h.wait(2 * idleAfter)
		a.wantGranted()
		b.wantWaiting()
		h.wantCalls("load a")
	})
}

func TestRequestDuringIdleUnloadWaitsAndIsServed(t *testing.T) {
	runWith(t, idleConfig(), func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		a.release()
		h.wait(idleAfter) // the unload starts and takes five seconds
		a2 := h.acquire("a")
		a2.wantWaiting()
		if snap := h.s.Snapshot(); snap.State != scheduler.StateUnloading {
			t.Errorf("state = %q, want unloading", snap.State)
		}
		h.wait(load)
		a2.wantGranted()
		h.wantCalls("load a, unload a, load a")
	})
}

func TestIdleUnloadAfterARestartNeedsNoRequest(t *testing.T) {
	runWith(t, idleConfig(), func(h *harness) {
		h.f.add("a")
		h.f.add("e")
		h.f.add("unconfigured")
		h.wait(idleAfter - time.Minute)
		h.wantCalls("")
		h.wait(2 * time.Minute)
		h.wantCalls("unload a, unload e")
		if !h.f.loaded["unconfigured"] || h.f.loaded["a"] || h.f.loaded["e"] {
			t.Errorf("loaded = %v, want only the unconfigured model", h.f.loaded)
		}
		// Nothing is left to do, so nothing happens again.
		h.wait(24 * time.Hour)
		h.wantCalls("unload a, unload e")
	})
}

func TestFailedIdleUnloadIsNotRetriedAtOnceAndFailsNobody(t *testing.T) {
	runWith(t, idleConfig(), func(h *harness) {
		h.f.add("a")
		h.f.failOn("unload a")
		h.wait(idleAfter + time.Minute)
		h.wantCalls("unload a")
		h.wait(idleAfter - 2*time.Minute)
		h.wantCalls("unload a")
		// A request that comes in afterwards is served, not failed.
		a := h.acquire("a")
		h.wait(time.Minute)
		a.wantGranted()
		a.release()
		h.wait(idleAfter + time.Minute)
		h.wantCalls("unload a, unload a")
	})
}

// A probe that fails at the end of an idle unload is nobody's failure.
func TestFailedProbeAfterAnIdleUnloadFailsNoWaiter(t *testing.T) {
	runWith(t, idleConfig(), func(h *harness) {
		h.f.add("a")
		probes := 0
		h.f.mu.Lock()
		h.f.fail = func(call string) error {
			if call == "probe" {
				if probes++; probes == 2 { // the one after the unload
					return errors.New("injected: probe")
				}
			}
			return nil
		}
		h.f.mu.Unlock()
		h.wait(idleAfter + time.Second) // the list is read, and the unload under way
		a := h.acquire("a")
		h.wait(load)
		a.wantGranted()
		h.wantCalls("unload a, load a")
	})
}

func TestIdleUnloadCanBeOff(t *testing.T) {
	run(t, func(h *harness) {
		a := h.acquire("a")
		h.wait(load)
		a.release()
		h.f.add("e")
		h.wait(7 * 24 * time.Hour)
		h.wantCalls("load a")
	})
}

func TestIdleUnloadBeforeAnyRequestDoesNotBlockTheFirst(t *testing.T) {
	runWith(t, idleConfig(), func(h *harness) {
		h.wait(idleAfter + time.Minute) // a probe finds nothing loaded
		h.wantCalls("")
		a := h.acquire("a")
		h.wait(load)
		a.wantGranted()
		synctest.Wait()
	})
}
