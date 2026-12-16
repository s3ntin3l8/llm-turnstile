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
	// One source per goroutine that draws from it, and each request's choices
	// drawn before it starts: a seed then fixes the whole script, though not
	// every interleaving.
	source := func(stream uint64) (n func(int) int, upTo func(time.Duration) time.Duration) {
		rng := rand.New(rand.NewPCG(seed, stream))
		return rng.IntN, func(d time.Duration) time.Duration { return time.Duration(rng.Int64N(int64(d))) }
	}
	n, upTo := source(0)
	outsideN, outsideUpTo := source(1)
	backendN, _ := source(2)
	models := []string{"a", "a", "a", "b", "b", "c", "e", "e", "f"}

	cfg := config()
	cfg.LoadTimeout = 20 * time.Second
	cfg.MinTurn = 1 + upTo(3*time.Minute) // shorter or longer than the fairness wait
	f := newFake(t, cfg)
	f.loadTime = upTo(10 * time.Second)
	f.probeTime = upTo(time.Second)
	failures := n(20) // percent of backend calls
	f.fail = func(string) error {
		if backendN(100) < failures {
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
			case <-time.After(outsideUpTo(5 * time.Minute)):
			}
			model := models[outsideN(len(models))]
			if outsideN(2) == 0 {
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
		hold := upTo(time.Minute)
		lose, releaseTwice := n(20) == 0, n(10) == 0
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
				time.Sleep(hold)
				if lose {
					f.drop(model)
					outcome = scheduler.OutcomeModelLost
				}
				f.end(model)
			}
			lease.Release(outcome)
			if releaseTwice {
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
