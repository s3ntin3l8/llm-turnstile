package status

import "testing"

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
