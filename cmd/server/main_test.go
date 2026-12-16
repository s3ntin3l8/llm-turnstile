package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// minimalConfig has the sections without defaults.
const minimalConfig = `
upstream: {url: "http://lmstudio.example:1234"}
models: [{name: vendor/chat, type: chat, parallel: 1}]
apps: [{name: one, apiKey: placeholder-one}]
`

// testArgs returns run arguments for a config file with the given content, and
// restores the default logger that run replaces.
func testArgs(t *testing.T, content string, extra ...string) []string {
	t.Helper()
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })

	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return append([]string{"-config", path}, extra...)
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func TestRunErrors(t *testing.T) {
	busy := listen(t).Addr().String()

	cases := map[string]struct {
		config string
		extra  []string
		want   string
	}{
		"port in use":        {"", []string{"-addr", busy}, "address already in use"},
		"misspelled key":     {"logLevl: info\n", nil, "logLevl"},
		"invalid log level":  {"logLevel: loud\n", nil, "invalid logLevel"},
		"healthcheck config": {"logLevl: info\n", []string{"-healthcheck"}, "logLevl"},
		"healthcheck down":   {"", []string{"-healthcheck", "-addr", "127.0.0.1:1"}, "healthcheck failed"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			err := run(ctx, testArgs(t, tc.config+minimalConfig, tc.extra...))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("run error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestRunShutsDownCleanly(t *testing.T) {
	l := listen(t)
	addr := l.Addr().String()
	_ = l.Close() // free the port for run

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	args := testArgs(t, "logLevel: ERROR\n"+minimalConfig, "-addr", addr)
	done := make(chan error, 1)
	go func() { done <- run(ctx, args) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get("http://" + addr + "/health")
		if err == nil {
			_ = resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not come up: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if slog.Default().Enabled(ctx, slog.LevelWarn) {
		t.Error("default logger ignores logLevel")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("run = %v, want nil after cancel", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return")
	}
}
