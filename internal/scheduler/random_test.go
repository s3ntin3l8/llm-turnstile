package scheduler_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

var seedFlag = flag.Uint64("seed", 0, "replay one seed of TestRandom")

// TestRandom throws arrivals, cancellations, failing backend calls, lost models
// and outside changes at the scheduler. The fake checks the rules; this checks
// that every request ends.
func TestRandom(t *testing.T) {
	seeds := []uint64{*seedFlag}
	if *seedFlag == 0 {
		first := rand.Uint64()
		seeds = nil
		for i := range uint64(200) {
			seeds = append(seeds, first+i)
		}
	}
	for _, seed := range seeds {
		ok := t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { random(t, seed) })
		})
		if !ok {
			t.Fatalf("replay with: go test ./internal/scheduler -run TestRandom -seed=%d", seed)
		}
	}
}

func random(t *testing.T, seed uint64) {
	// The test is concurrent, so a seed fixes the choices but not every
	// interleaving.
	var mu sync.Mutex
	rng := rand.New(rand.NewPCG(seed, 0))
	n := func(limit int) int {
		mu.Lock()
		defer mu.Unlock()
		return rng.IntN(limit)
	}
	upTo := func(d time.Duration) time.Duration { return time.Duration(n(int(d))) }
	models := []string{"a", "a", "a", "b", "b", "c", "e", "e", "f"}

	cfg := config()
	cfg.LoadTimeout = 20 * time.Second
	f := newFake(t, cfg)
	f.loadTime = upTo(10 * time.Second)
	f.probeTime = upTo(time.Second)
	failures := n(20) // percent of backend calls
	f.fail = func(string) error {
		if n(100) < failures {
			return errors.New("injected")
		}
		return nil
	}
	s, err := scheduler.New(cfg, f)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Outside changes: models loaded and unloaded by hand, or expiring.
	stop := make(chan struct{})
	outside := func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(upTo(5 * time.Minute)):
			}
			model := models[n(len(models))]
			if n(2) == 0 {
				f.add(model)
			} else {
				f.drop(model)
			}
		}
	}
	go outside()

	// A burst shape per seed: from saturated to mostly idle.
	gap := time.Duration(1+n(30)) * time.Second
	closeEarly := n(10) == 0

	var requests sync.WaitGroup
	for range 80 {
		time.Sleep(upTo(gap))
		model := models[n(len(models))]
		req := scheduler.Request{App: "app", Priority: n(3), Model: model}
		ctx, cancel := context.WithCancel(t.Context())
		if n(5) == 0 {
			// A multiple of a second, to collide with grants now and then.
			ctx, cancel = context.WithTimeout(t.Context(), upTo(3*time.Minute).Truncate(time.Second))
		}
		requests.Go(func() {
			defer cancel()
			lease, err := s.Acquire(ctx, req)
			switch {
			case err == nil:
			case errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil,
				errors.Is(err, scheduler.ErrLoadFailed),
				errors.Is(err, scheduler.ErrBackendUnavailable),
				errors.Is(err, scheduler.ErrClosed) && closeEarly:
				return
			default:
				t.Errorf("Acquire: %v", err)
				return
			}
			outcome := scheduler.OutcomeDone
			if !f.begin(model) {
				outcome = scheduler.OutcomeModelLost
			} else {
				time.Sleep(upTo(time.Minute))
				if n(20) == 0 {
					f.drop(model)
					outcome = scheduler.OutcomeModelLost
				}
				f.end(model)
			}
			lease.Release(outcome)
			if n(10) == 0 {
				lease.Release(outcome)
			}
		})
	}
	if closeEarly {
		time.Sleep(upTo(time.Minute))
		s.Close()
	}

	ended := make(chan struct{})
	go func() {
		requests.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(24 * time.Hour):
		t.Errorf("requests never ended: %+v", s.Snapshot())
		s.Close()
		<-ended
	}
	if snap := s.Snapshot(); len(snap.Running)+len(snap.Queued) != 0 {
		t.Errorf("left over: %+v", snap)
	}
	close(stop)
	synctest.Wait()
}
