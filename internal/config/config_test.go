package config

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadDefaults(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	if err := os.WriteFile(path, []byte(""), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.ListenAddr != ":8080" {
		t.Errorf("expected default :8080, got %s", cfg.ListenAddr)
	}
	if cfg.LogLevel != "info" {
		t.Errorf("expected default info, got %s", cfg.LogLevel)
	}
	if cfg.HTTP.ReadTimeoutSecs != 15 {
		t.Errorf("expected default 15, got %d", cfg.HTTP.ReadTimeoutSecs)
	}
}

func TestLoadOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")

	content := `
listenAddr: ":9090"
logLevel: "debug"
http:
  readTimeoutSecs: 30
  writeTimeoutSecs: 30
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}

	if cfg.ListenAddr != ":9090" {
		t.Errorf("expected :9090, got %s", cfg.ListenAddr)
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("expected debug, got %s", cfg.LogLevel)
	}
	if cfg.HTTP.ReadTimeoutSecs != 30 {
		t.Errorf("expected 30, got %d", cfg.HTTP.ReadTimeoutSecs)
	}
}

func TestExpandEnv(t *testing.T) {
	t.Setenv("TEST_PORT", ":7070")

	result := expandEnv("listenAddr: ${TEST_PORT}")
	if result != "listenAddr: :7070" {
		t.Errorf("expected env expansion, got %s", result)
	}
}

func TestExpandEnvMissing(t *testing.T) {
	result := expandEnv("listenAddr: ${MISSING_VARXYZ}")
	if result != "listenAddr: ${MISSING_VARXYZ}" {
		t.Errorf("expected unchanged for missing var, got %s", result)
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load("/nonexistent/path/config.yaml")
	if err == nil {
		t.Error("expected error for missing file")
	}
}

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadRejectsBadConfig(t *testing.T) {
	cases := map[string]struct{ content, want string }{
		"misspelled key":        {"listenAdr: \":9090\"\n", "listenAdr"},
		"misspelled nested key": {"http:\n  readTimeoutSec: 1\n", "readTimeoutSec"},
		"unknown log level":     {"logLevel: verbose\n", `invalid logLevel "verbose"`},
		"level with offset":     {"logLevel: info+2\n", "invalid logLevel"},
		"empty log level":       {`logLevel: ""`, "invalid logLevel"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tc.content))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Load error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestLoadCommentOnlyFile(t *testing.T) {
	cfg, err := Load(writeConfig(t, "# nothing set\n"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg != defaultConfig() {
		t.Errorf("Load = %+v, want defaults", cfg)
	}
}

func TestLoadExample(t *testing.T) {
	if _, err := Load("../../config.example.yaml"); err != nil {
		t.Fatal(err)
	}
}

func TestSlogLevel(t *testing.T) {
	cases := map[string]slog.Level{
		"debug": slog.LevelDebug,
		"INFO":  slog.LevelInfo,
		"Warn":  slog.LevelWarn,
		"error": slog.LevelError,
	}
	for in, want := range cases {
		got, err := Config{LogLevel: in}.SlogLevel()
		if err != nil || got != want {
			t.Errorf("SlogLevel(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
}
