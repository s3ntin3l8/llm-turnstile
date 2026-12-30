package config

import (
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

// The sections without defaults.
const (
	upstream = "upstream: {url: \"http://lmstudio.example:1234\"}\n"
	models   = "models: [{name: vendor/chat, type: chat, parallel: 2}]\n"
	apps     = "apps: [{name: one, apiKey: placeholder-one, priority: low}]\n"
	minimal  = upstream + models + apps
)

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(writeConfig(t, minimal))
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
	if cfg.Scheduler != defaultConfig().Scheduler || cfg.Limits != defaultConfig().Limits {
		t.Errorf("scheduler and limits = %+v %+v, want defaults", cfg.Scheduler, cfg.Limits)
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
	if err := os.WriteFile(path, []byte(content+minimal), 0o644); err != nil {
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

// A comment-only file keeps the defaults, which are not enough to run.
func TestLoadCommentOnlyFile(t *testing.T) {
	cfg, err := Load(writeConfig(t, "# nothing set\n"))
	if err == nil || !strings.Contains(err.Error(), "upstream.url is required") {
		t.Fatalf("Load error = %v, want the upstream to be required", err)
	}
	if !reflect.DeepEqual(cfg, defaultConfig()) {
		t.Errorf("Load = %+v, want defaults", cfg)
	}
}

// A second YAML document must not be silently ignored: the server would run
// with the first document's settings while the file appears to set others.
func TestLoadRejectsSecondDocument(t *testing.T) {
	cases := map[string]string{
		"second document":       minimal + "---\nlistenAddr: \":9999\"\n",
		"invalid second":        minimal + "---\n: : : not yaml [\n",
		"config in second only": "---\n# nothing here\n---\n" + minimal,
		"scalar second":         minimal + "---\njust a string\n",
	}
	for name, content := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(writeConfig(t, content)); err == nil {
				t.Error("Load succeeded, want an error")
			}
		})
	}
	// An empty trailing document sets nothing and stays allowed.
	if _, err := Load(writeConfig(t, minimal+"---\n# nothing after this\n")); err != nil {
		t.Errorf("empty trailing document: %v", err)
	}
}

func TestLoadExample(t *testing.T) {
	t.Setenv("APP_ONE_API_KEY", "placeholder-one")
	t.Setenv("APP_TWO_API_KEY", "placeholder-two")
	cfg, err := Load("../../config.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	// The example's literal values are meant to show the defaults.
	if cfg.Scheduler != defaultConfig().Scheduler || cfg.Limits != defaultConfig().Limits || cfg.HTTP != defaultConfig().HTTP {
		t.Errorf("example differs from the defaults: %+v %+v %+v", cfg.HTTP, cfg.Scheduler, cfg.Limits)
	}
}

func TestLoadRejectsBadSections(t *testing.T) {
	const secret = "sk-very-secret-value" // pragma: allowlist secret
	t.Setenv("EMPTY_KEY", "")
	app := func(fields string) string { return upstream + models + "apps: [{" + fields + "}]\n" }
	model := func(fields string) string { return upstream + apps + "models: [{" + fields + "}]\n" }
	server := func(fields string) string { return models + apps + "upstream: {" + fields + "}\n" }
	cases := map[string]struct{ content, want string }{
		"no listen address": {minimal + `listenAddr: ""`, "listenAddr must not be empty"},
		"no upstream":       {models + apps, "upstream.url is required"},
		"no scheme":         {server("url: \"lmstudio.example:1234\""), "upstream.url must be"},
		"url with password": {server("url: \"http://u:" + secret + "@lmstudio.example\""), "upstream.url must be"},
		"url unset":         {server("url: \"${NOT_SET_URL}\""), "upstream.url contains"},
		"upstream key unset": {server("url: \"http://lmstudio.example\", apiKey: \"${NOT_SET_KEY}\""),
			"upstream: apiKey contains"},
		"no models":              {upstream + apps, "models: at least one"},
		"model no name":          {model("type: chat, parallel: 1"), "name is required"},
		"model bad type":         {model("name: m, type: llm, parallel: 1"), "type must be chat or embedding"},
		"model no limit":         {model("name: m, type: chat"), "parallel must be at least 1"},
		"model twice":            {upstream + apps + "models: [{name: m, type: chat, parallel: 1}, {name: m, type: embedding, parallel: 1}]", "configured twice"},
		"no apps":                {upstream + models, "apps: at least one"},
		"app no name":            {app("apiKey: " + secret), "name is required"},
		"app no key":             {app("name: a"), "apiKey is required"},
		"app key empty":          {app("name: a, apiKey: \"${EMPTY_KEY}\""), "apiKey is required"},
		"app key unset":          {app("name: a, apiKey: \"${NOT_SET_KEY}\""), "apiKey contains an environment variable"},
		"app key partly":         {app("name: a, apiKey: \"sk-${NOT_SET_KEY}\""), "apiKey contains an environment variable"},
		"app key too long":       {app("name: a, apiKey: " + secret + strings.Repeat("x", MaxKeyLen)), "longer than"},
		"app key spaces":         {app("name: a, apiKey: \"" + secret + " x\""), "must not contain spaces"},
		"app name twice":         {upstream + models + "apps: [{name: a, apiKey: x}, {name: a, apiKey: y}]", "used twice"},
		"app key twice":          {upstream + models + "apps: [{name: a, apiKey: " + secret + "}, {name: b, apiKey: " + secret + "}]", "the same apiKey"},
		"key as priority":        {app("name: a, apiKey: x, priority: " + secret), "priority must be low, normal or high"},
		"key as max priority":    {app("name: a, apiKey: x, maxPriority: " + secret), "maxPriority must be low, normal or high"},
		"number as priority":     {app("name: a, apiKey: x, priority: 1"), "priority must be low, normal or high"},
		"max below priority":     {app("name: a, apiKey: x, priority: high, maxPriority: normal"), "maxPriority must not be below"},
		"max below default":      {app("name: a, apiKey: x, maxPriority: low"), "maxPriority must not be below"},
		"negative max parallel":  {app("name: a, apiKey: x, maxParallel: -1"), "maxParallel must not be negative"},
		"key as app":             {upstream + models + "apps: [" + secret + "]", "parse config"},
		"zero read timeout":      {minimal + "http: {readTimeoutSecs: 0}", "http.readTimeoutSecs"},
		"negative read timeout":  {minimal + "http: {readTimeoutSecs: -1}", "http.readTimeoutSecs"},
		"huge read timeout":      {minimal + "http: {readTimeoutSecs: 2000000}", "http.readTimeoutSecs"},
		"zero write timeout":     {minimal + "http: {writeTimeoutSecs: 0}", "http.writeTimeoutSecs"},
		"negative write timeout": {minimal + "http: {writeTimeoutSecs: -1}", "http.writeTimeoutSecs"},
		"zero buffer":            {minimal + "limits: {maxBufferedMiB: 0}", "limits.maxBufferedMiB"},
		"buffer under one body":  {minimal + "limits: {maxBodyMiB: 8, maxBufferedMiB: 7}", "at least limits.maxBodyMiB"},
		"body over the buffer":   {minimal + "limits: {maxBodyMiB: 513}", "at least limits.maxBodyMiB"},
		"zero wait":              {minimal + "scheduler: {fairnessWaitSecs: 0}", "scheduler.fairnessWaitSecs"},
		"negative idle unload":   {minimal + "scheduler: {idleUnloadSecs: -1}", "scheduler.idleUnloadSecs"},
		"huge idle unload":       {minimal + "scheduler: {idleUnloadSecs: 2000000}", "scheduler.idleUnloadSecs"},
		"negative request":       {minimal + "limits: {maxRequestSecs: -1}", "limits.maxRequestSecs"},
		"huge body":              {minimal + "limits: {maxBodyMiB: 100000000}", "limits.maxBodyMiB"},
		"unknown setting":        {minimal + "limits: {maxBodyMB: 1}", "maxBodyMB"},
		"status, no password":    {minimal + "status: {enabled: true}", "status.password is required"},
		"status password empty":  {minimal + "status: {enabled: true, password: \"${EMPTY_KEY}\"}", "status.password is required"},
		"status password unset":  {minimal + "status: {enabled: true, password: \"${NOT_SET_KEY}\"}", "status.password contains an environment variable"},
		"status password long":   {minimal + "status: {enabled: true, password: " + secret + strings.Repeat("x", MaxKeyLen) + "}", "status.password is longer"},
		"status password tab":    {minimal + "status: {enabled: true, password: \"" + secret + "\\t\"}", "control characters"},
		"status password is key": {upstream + models + "apps: [{name: a, apiKey: " + secret + "}]\nstatus: {enabled: true, password: " + secret + "}", `the apiKey of app "a"`},
		"status is upstream key": {server("url: \"http://lmstudio.example\", apiKey: "+secret) + "status: {enabled: true, password: " + secret + "}", "the upstream apiKey"},
		"misspelled status key":  {minimal + "status: {enable: true}", "enable"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tc.content))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Load error = %v, want it to contain %q", err, tc.want)
			}
			// Not even the start of a key.
			if strings.Contains(err.Error(), secret[:6]) {
				t.Errorf("error shows the key: %v", err)
			}
		})
	}
}

func TestLoadStatus(t *testing.T) {
	cfg, err := Load(writeConfig(t, minimal))
	if err != nil || cfg.Status.Enabled {
		t.Fatalf("status = %+v, %v; want off by default", cfg.Status, err)
	}
	// A page that is off needs no password, set or not.
	if _, err := Load(writeConfig(t, minimal+"status: {enabled: false, password: \"${NOT_SET_KEY}\"}")); err != nil {
		t.Errorf("disabled with an unset password: %v", err)
	}
	t.Setenv("TEST_STATUS_PASSWORD", "placeholder status") // pragma: allowlist secret
	cfg, err = Load(writeConfig(t, minimal+"status: {enabled: true, password: \"${TEST_STATUS_PASSWORD}\"}"))
	if err != nil || !cfg.Status.Enabled || cfg.Status.Password != "placeholder status" { // pragma: allowlist secret
		t.Errorf("status = %+v, %v", cfg.Status, err)
	}
}

func TestAppPriorities(t *testing.T) {
	const low, normal, high = scheduler.PriorityLow, scheduler.PriorityNormal, scheduler.PriorityHigh
	cases := map[string]struct {
		app          App
		def, highest scheduler.Priority
	}{
		"nothing set":   {App{}, normal, normal},
		"priority only": {App{Priority: "low"}, low, low},
		"both":          {App{Priority: "Low", MaxPriority: "HIGH"}, low, high},
		"max only":      {App{MaxPriority: "high"}, normal, high},
	}
	for name, tc := range cases {
		def, highest, err := tc.app.Priorities()
		if err != nil || def != tc.def || highest != tc.highest {
			t.Errorf("%s: %v, %v, %v; want %v, %v", name, def, highest, err, tc.def, tc.highest)
		}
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

func TestIdleUnloadSetting(t *testing.T) {
	cfg, err := Load(writeConfig(t, minimal))
	if err != nil || cfg.Scheduler.IdleUnloadSecs != 3600 {
		t.Errorf("default: %d, %v, want 3600", cfg.Scheduler.IdleUnloadSecs, err)
	}
	cfg, err = Load(writeConfig(t, minimal+"scheduler: {idleUnloadSecs: 0}\n"))
	if err != nil || cfg.Scheduler.IdleUnloadSecs != 0 {
		t.Errorf("zero: %d, %v, want 0 to stay 0", cfg.Scheduler.IdleUnloadSecs, err)
	}
}
