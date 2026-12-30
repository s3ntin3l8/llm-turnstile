package config

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
	"unicode"

	"gopkg.in/yaml.v3"

	"github.com/s3ntin3l8/llm-turnstile/internal/scheduler"
)

var envVarRe = regexp.MustCompile(`\$\{([^}]+)\}`)

type Config struct {
	ListenAddr string          `yaml:"listenAddr"`
	LogLevel   string          `yaml:"logLevel"`
	HTTP       HTTPConfig      `yaml:"http"`
	Upstream   UpstreamConfig  `yaml:"upstream"`
	Models     []Model         `yaml:"models"`
	Apps       []App           `yaml:"apps"`
	Scheduler  SchedulerConfig `yaml:"scheduler"`
	Limits     LimitsConfig    `yaml:"limits"`
	Status     StatusConfig    `yaml:"status"`
}

type HTTPConfig struct {
	ReadTimeoutSecs  int `yaml:"readTimeoutSecs"`
	WriteTimeoutSecs int `yaml:"writeTimeoutSecs"`
}

// StatusConfig is the status page. It is off unless enabled, and then needs a
// password of its own.
type StatusConfig struct {
	Enabled  bool   `yaml:"enabled"`
	Password string `yaml:"password"`
}

// UpstreamConfig is the LM Studio server.
type UpstreamConfig struct {
	URL    string `yaml:"url"`
	APIKey string `yaml:"apiKey"` // optional
}

// The model types.
const (
	TypeChat      = "chat"
	TypeEmbedding = "embedding"
)

// Model is a model that apps may ask for.
type Model struct {
	Name     string `yaml:"name"` // the model's key in LM Studio
	Type     string `yaml:"type"`
	Parallel int    `yaml:"parallel"`
}

// MaxKeyLen is the longest API key accepted.
const MaxKeyLen = 512

// App is a client of the proxy.
type App struct {
	Name   string `yaml:"name"`
	APIKey string `yaml:"apiKey"`
	// Priority is used for requests that ask for none: low, normal (the
	// default) or high.
	Priority string `yaml:"priority"`
	// MaxPriority is the highest a request may ask for. Default: Priority.
	MaxPriority string `yaml:"maxPriority"`
	// MaxParallel is how many chat requests may run at once; 0 is no limit.
	MaxParallel int `yaml:"maxParallel"`
}

// Priorities returns the app's default and highest priority. The errors do not
// quote the value: a key may have ended up there.
func (a App) Priorities() (def, highest scheduler.Priority, err error) {
	parse := func(setting, value string, unset scheduler.Priority) (scheduler.Priority, error) {
		if value == "" {
			return unset, nil
		}
		p, ok := scheduler.ParsePriority(value)
		if !ok {
			return 0, fmt.Errorf("%s must be low, normal or high", setting)
		}
		return p, nil
	}
	if def, err = parse("priority", a.Priority, scheduler.PriorityNormal); err != nil {
		return 0, 0, err
	}
	if highest, err = parse("maxPriority", a.MaxPriority, def); err != nil {
		return 0, 0, err
	}
	if highest < def {
		return 0, 0, errors.New("maxPriority must not be below priority")
	}
	return def, highest, nil
}

type SchedulerConfig struct {
	FairnessWaitSecs  int `yaml:"fairnessWaitSecs"`
	MinTurnSecs       int `yaml:"minTurnSecs"`
	LoadTimeoutSecs   int `yaml:"loadTimeoutSecs"`
	UnloadTimeoutSecs int `yaml:"unloadTimeoutSecs"`
	ProbeTimeoutSecs  int `yaml:"probeTimeoutSecs"`
	// IdleUnloadSecs is how long a configured model may have nothing running or
	// waiting before it is unloaded. 0 never unloads.
	IdleUnloadSecs int `yaml:"idleUnloadSecs"`
}

type LimitsConfig struct {
	MaxRequestSecs int `yaml:"maxRequestSecs"`
	MaxBodyMiB     int `yaml:"maxBodyMiB"`
	// MaxBufferedMiB bounds all request bodies held at once.
	MaxBufferedMiB int `yaml:"maxBufferedMiB"`
}

// Seconds converts a ...Secs setting.
func Seconds(n int) time.Duration { return time.Duration(n) * time.Second }

func defaultConfig() Config {
	return Config{
		ListenAddr: ":8080",
		LogLevel:   "info",
		HTTP: HTTPConfig{
			ReadTimeoutSecs:  15,
			WriteTimeoutSecs: 15,
		},
		Scheduler: SchedulerConfig{
			FairnessWaitSecs:  120,
			MinTurnSecs:       30,
			LoadTimeoutSecs:   300,
			UnloadTimeoutSecs: 60,
			ProbeTimeoutSecs:  30,
			IdleUnloadSecs:    3600,
		},
		Limits: LimitsConfig{
			MaxRequestSecs: 900,
			MaxBodyMiB:     64,
			MaxBufferedMiB: 512,
		},
	}
}

// SlogLevel converts LogLevel (debug, info, warn or error, in any case).
func (c Config) SlogLevel() (slog.Level, error) {
	switch strings.ToLower(c.LogLevel) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	}
	return 0, fmt.Errorf("invalid logLevel %q: want debug, info, warn or error", c.LogLevel)
}

func Load(path string) (Config, error) {
	cfg := defaultConfig()

	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config: %w", err)
	}

	expanded := expandEnv(string(data))

	dec := yaml.NewDecoder(strings.NewReader(expanded))
	dec.KnownFields(true)
	// io.EOF means there is no document at all: keep the defaults.
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return cfg, fmt.Errorf("parse config: %w", redact(err))
	}
	// The file is one document. Anything after it -- a second document from
	// concatenated files, say -- must not be silently ignored, or the server
	// would run with settings other than the ones the file appears to set.
	// An empty trailing document (a lone "---") sets nothing and is allowed.
	var extra any
	if err := dec.Decode(&extra); err != nil && !errors.Is(err, io.EOF) {
		return cfg, fmt.Errorf("parse config: %w", redact(err))
	} else if extra != nil {
		return cfg, errors.New("parse config: the file must contain a single YAML document")
	}

	if err := cfg.validate(); err != nil {
		return cfg, err
	}

	return cfg, nil
}

// quotedValueRe matches the value that yaml.v3 quotes in a type error. It may
// be an API key that ended up in the wrong place.
var quotedValueRe = regexp.MustCompile("(?s)`.*`")

func redact(err error) error {
	return errors.New(quotedValueRe.ReplaceAllString(err.Error(), "(value)"))
}

// validate checks what would otherwise fail later or, worse, work by accident.
// No message may contain a key.
func (c Config) validate() error {
	if _, err := c.SlogLevel(); err != nil {
		return err
	}
	if c.ListenAddr == "" {
		return errors.New("listenAddr must not be empty")
	}
	if err := c.Upstream.validate(); err != nil {
		return err
	}

	if len(c.Models) == 0 {
		return errors.New("models: at least one is required")
	}
	models := map[string]bool{}
	for i, m := range c.Models {
		switch {
		case m.Name == "":
			return fmt.Errorf("models[%d]: name is required", i)
		case unexpanded(m.Name):
			return fmt.Errorf("models[%d]: name contains an environment variable that is not set", i)
		case models[m.Name]:
			return fmt.Errorf("models[%d]: %q is configured twice", i, m.Name)
		case m.Type != TypeChat && m.Type != TypeEmbedding:
			return fmt.Errorf("model %q: type must be %s or %s", m.Name, TypeChat, TypeEmbedding)
		case m.Parallel < 1:
			return fmt.Errorf("model %q: parallel must be at least 1", m.Name)
		}
		models[m.Name] = true
	}

	if len(c.Apps) == 0 {
		return errors.New("apps: at least one is required")
	}
	names, keys := map[string]bool{}, map[string]string{}
	for i, a := range c.Apps {
		switch {
		case a.Name == "":
			return fmt.Errorf("apps[%d]: name is required", i)
		case names[a.Name]:
			return fmt.Errorf("apps[%d]: name %q is used twice", i, a.Name)
		}
		names[a.Name] = true
		if a.APIKey == "" {
			return fmt.Errorf("app %q: apiKey is required", a.Name)
		}
		if err := checkKey(a.APIKey); err != nil {
			return fmt.Errorf("app %q: %w", a.Name, err)
		}
		if other, ok := keys[a.APIKey]; ok {
			return fmt.Errorf("apps %q and %q have the same apiKey", other, a.Name)
		}
		if len(a.APIKey) > MaxKeyLen {
			return fmt.Errorf("app %q: apiKey is longer than %d bytes", a.Name, MaxKeyLen)
		}
		keys[a.APIKey] = a.Name // pragma: allowlist secret
		if _, _, err := a.Priorities(); err != nil {
			return fmt.Errorf("app %q: %w", a.Name, err)
		}
		if a.MaxParallel < 0 {
			return fmt.Errorf("app %q: maxParallel must not be negative", a.Name)
		}
	}

	if err := c.validateStatus(); err != nil {
		return err
	}

	for _, v := range []struct {
		name  string
		value int
	}{
		// net/http takes a timeout of zero or less as none at all.
		{"http.readTimeoutSecs", c.HTTP.ReadTimeoutSecs},
		{"http.writeTimeoutSecs", c.HTTP.WriteTimeoutSecs},
		{"scheduler.fairnessWaitSecs", c.Scheduler.FairnessWaitSecs},
		{"scheduler.minTurnSecs", c.Scheduler.MinTurnSecs},
		{"scheduler.loadTimeoutSecs", c.Scheduler.LoadTimeoutSecs},
		{"scheduler.unloadTimeoutSecs", c.Scheduler.UnloadTimeoutSecs},
		{"scheduler.probeTimeoutSecs", c.Scheduler.ProbeTimeoutSecs},
		{"limits.maxRequestSecs", c.Limits.MaxRequestSecs},
		{"limits.maxBodyMiB", c.Limits.MaxBodyMiB},
		{"limits.maxBufferedMiB", c.Limits.MaxBufferedMiB},
	} {
		// The upper bound keeps the conversion to a duration or to bytes from
		// overflowing.
		if v.value < 1 || v.value > 1_000_000 {
			return fmt.Errorf("%s must be between 1 and 1000000", v.name)
		}
	}
	// Zero is allowed: it never unloads.
	if v := c.Scheduler.IdleUnloadSecs; v < 0 || v > 1_000_000 {
		return errors.New("scheduler.idleUnloadSecs must be between 0 and 1000000")
	}
	if c.Limits.MaxBufferedMiB < c.Limits.MaxBodyMiB {
		return errors.New("limits.maxBufferedMiB must be at least limits.maxBodyMiB")
	}
	return nil
}

func (u UpstreamConfig) validate() error {
	if u.URL == "" {
		return errors.New("upstream.url is required")
	}
	if unexpanded(u.URL) {
		return errors.New("upstream.url contains an environment variable that is not set")
	}
	// The URL is not echoed: it could carry a password.
	parsed, err := url.Parse(u.URL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return errors.New("upstream.url must be an http or https URL without user, query or fragment")
	}
	if err := checkKey(u.APIKey); err != nil {
		return fmt.Errorf("upstream: %w", err)
	}
	return nil
}

// validateStatus checks the status page's password, if the page is on. No
// message may contain it. It is not checkKey on purpose: a password goes through
// Basic authentication encoded, so it may contain spaces.
func (c Config) validateStatus() error {
	password := c.Status.Password // pragma: allowlist secret
	switch {
	case !c.Status.Enabled:
		return nil
	case password == "":
		return errors.New("status.password is required when the status page is enabled")
	case unexpanded(password):
		return errors.New("status.password contains an environment variable that is not set")
	case len(password) > MaxKeyLen:
		return fmt.Errorf("status.password is longer than %d bytes", MaxKeyLen)
	case strings.IndexFunc(password, unicode.IsControl) >= 0:
		return errors.New("status.password must not contain control characters")
	case password == c.Upstream.APIKey: // pragma: allowlist secret
		return errors.New("status.password must not be the upstream apiKey")
	}
	for _, a := range c.Apps {
		if a.APIKey == password { // pragma: allowlist secret
			return fmt.Errorf("status.password must not be the apiKey of app %q", a.Name)
		}
	}
	return nil
}

// checkKey rejects keys that could not be sent in a header, and unexpanded
// variables: the literal text "${NAME}" must not become a valid key.
func checkKey(key string) error {
	if unexpanded(key) {
		return errors.New("apiKey contains an environment variable that is not set")
	}
	if strings.IndexFunc(key, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return errors.New("apiKey must not contain spaces or control characters")
	}
	return nil
}

// unexpanded reports whether expandEnv left a variable in s.
func unexpanded(s string) bool { return strings.Contains(s, "${") }

func expandEnv(s string) string {
	return envVarRe.ReplaceAllStringFunc(s, func(match string) string {
		key := strings.TrimSpace(envVarRe.FindStringSubmatch(match)[1])
		if v, ok := os.LookupEnv(key); ok {
			return v
		}
		return match
	})
}
