package config

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

var envVarRe = regexp.MustCompile(`\$\{([^}]+)\}`)

type Config struct {
	ListenAddr string     `yaml:"listenAddr"`
	LogLevel   string     `yaml:"logLevel"`
	HTTP       HTTPConfig `yaml:"http"`
}

type HTTPConfig struct {
	ReadTimeoutSecs  int `yaml:"readTimeoutSecs"`
	WriteTimeoutSecs int `yaml:"writeTimeoutSecs"`
}

func defaultConfig() Config {
	return Config{
		ListenAddr: ":8080",
		LogLevel:   "info",
		HTTP: HTTPConfig{
			ReadTimeoutSecs:  15,
			WriteTimeoutSecs: 15,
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
		return cfg, fmt.Errorf("parse config: %w", err)
	}

	if _, err := cfg.SlogLevel(); err != nil {
		return cfg, err
	}

	return cfg, nil
}

func expandEnv(s string) string {
	return envVarRe.ReplaceAllStringFunc(s, func(match string) string {
		key := strings.TrimSpace(envVarRe.FindStringSubmatch(match)[1])
		if v, ok := os.LookupEnv(key); ok {
			return v
		}
		return match
	})
}
