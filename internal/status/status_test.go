package status

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

// Equal counts are listed by app and model, so that a reload does not reshuffle
// the rows.
func TestWaitingCountsOrder(t *testing.T) {
	var queued []scheduler.Entry
	for _, w := range [][2]string{{"two", "a"}, {"one", "b"}, {"one", "a"}, {"three", "a"}, {"three", "a"}} {
		queued = append(queued, scheduler.Entry{App: w[0], Model: w[1]})
	}
	h, err := New(Options{
		Password: "placeholder-status", // pragma: allowlist secret
		Snapshot: func() scheduler.Snapshot { return scheduler.Snapshot{Queued: queued} },
		Buffered: func() int64 { return 0 },
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []count{{"three", "a", 2}, {"one", "a", 1}, {"one", "b", 1}, {"two", "a", 1}}
	// Several times, as the counts are collected in a map.
	for range 20 {
		if got := h.report().WaitingCounts; !slices.Equal(got, want) {
			t.Fatalf("counts = %v, want %v", got, want)
		}
	}
}

// The end-to-end tests in cmd/server never run for a minute.
func TestDuration(t *testing.T) {
	for seconds, want := range map[int64]string{
		0: "0s", 59: "59s", 60: "1m00s", 65: "1m05s", 3599: "59m59s", 3600: "1h00m00s", 3725: "1h02m05s",
	} {
		if got := duration(seconds); got != want {
			t.Errorf("duration(%d) = %q, want %q", seconds, got, want)
		}
	}
}

// An idle unload is shown as what it is, with the time it has run.
func TestUnloadingState(t *testing.T) {
	h, err := New(Options{
		Password: "placeholder-status", // pragma: allowlist secret
		Snapshot: func() scheduler.Snapshot {
			return scheduler.Snapshot{State: scheduler.StateUnloading, OperationElapsed: 5 * time.Second}
		},
		Buffered: func() int64 { return 0 },
	})
	if err != nil {
		t.Fatal(err)
	}
	if r := h.report(); r.State != "unloading" || r.Target != "" || r.OperationSeconds == nil {
		t.Errorf("report = %+v", r)
	}
	var out strings.Builder
	if err := page.Execute(&out, h.report()); err != nil || !strings.Contains(out.String(), "Unloading:") {
		t.Errorf("page = %v, %.300q", err, out.String())
	}
}
