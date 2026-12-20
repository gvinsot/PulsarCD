// Package config loads the agent settings from AGENT_* environment variables
// (and Docker secrets mounted under /run/secrets).
package config

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// SecretsDir is where Docker Swarm mounts secrets.
const SecretsDir = "/run/secrets"

// Config holds the agent settings.
type Config struct {
	AgentID    string // unique agent identifier (node hostname)
	BackendURL string // PulsarCD backend, polled for actions
	DockerURL  string // unix:///path or tcp://host:port

	VictoriaLogsURL      string
	VictoriaLogsUsername string
	VictoriaLogsPassword string

	LogInterval        time.Duration
	MetricsInterval    time.Duration
	ActionPollInterval time.Duration
	LogLinesPerFetch   int

	AuthKey  string // bearer key for the backend agent API
	LogLevel slog.Level
}

var validName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// LoadSecrets copies files of dir into the environment. Existing variables
// win, invalid names and unreadable files are skipped, a single trailing
// newline is stripped.
func LoadSecrets(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		name := e.Name()
		if !validName.MatchString(name) {
			continue
		}
		if _, set := os.LookupEnv(name); set {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := os.Stat(path) // follows the symlinks Docker uses
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		os.Setenv(name, strings.TrimSuffix(string(data), "\n"))
	}
}

// ParseLevel maps DEBUG / INFO / WARNING / ERROR / CRITICAL to a slog level.
func ParseLevel(value string) (slog.Level, bool) {
	switch strings.ToUpper(strings.TrimSpace(value)) {
	case "DEBUG", "TRACE":
		return slog.LevelDebug, true
	case "INFO":
		return slog.LevelInfo, true
	case "WARNING", "WARN":
		return slog.LevelWarn, true
	case "ERROR", "CRITICAL", "FATAL":
		return slog.LevelError, true
	}
	return slog.LevelWarn, false
}

// Load reads the configuration from env (os.Getenv in production). Invalid
// values keep their default and are returned as warnings.
func Load(env func(string) string) (Config, []string) {
	cfg := Config{
		AgentID:            "agent-default",
		BackendURL:         "http://localhost:8000",
		DockerURL:          "unix:///var/run/docker.sock",
		VictoriaLogsURL:    "http://localhost:9428",
		LogInterval:        30 * time.Second,
		MetricsInterval:    15 * time.Second,
		ActionPollInterval: 2 * time.Second,
		LogLinesPerFetch:   500,
		LogLevel:           slog.LevelWarn,
	}
	var warnings []string

	str := func(target *string, name string) {
		if v := env(name); v != "" {
			*target = v
		}
	}
	str(&cfg.AgentID, "AGENT_AGENT_ID")
	str(&cfg.BackendURL, "AGENT_BACKEND_URL")
	str(&cfg.DockerURL, "AGENT_DOCKER_URL")
	str(&cfg.VictoriaLogsURL, "AGENT_VICTORIALOGS__URL")
	str(&cfg.VictoriaLogsUsername, "AGENT_VICTORIALOGS__USERNAME")
	str(&cfg.VictoriaLogsPassword, "AGENT_VICTORIALOGS__PASSWORD")
	str(&cfg.AuthKey, "AGENT_AUTH_KEY")

	positive := func(name string) (int, bool) {
		v := env(name)
		if v == "" {
			return 0, false
		}
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n <= 0 {
			warnings = append(warnings, fmt.Sprintf("Failed to parse %s=%q: a positive integer is required", name, v))
			return 0, false
		}
		return n, true
	}
	seconds := func(target *time.Duration, name string) {
		if n, ok := positive(name); ok {
			*target = time.Duration(n) * time.Second
		}
	}
	seconds(&cfg.LogInterval, "AGENT_LOG_INTERVAL")
	seconds(&cfg.MetricsInterval, "AGENT_METRICS_INTERVAL")
	seconds(&cfg.ActionPollInterval, "AGENT_ACTION_POLL_INTERVAL")
	if n, ok := positive("AGENT_LOG_LINES_PER_FETCH"); ok {
		cfg.LogLinesPerFetch = n
	}

	if v := env("AGENT_LOG_LEVEL"); v != "" {
		level, ok := ParseLevel(v)
		if !ok {
			warnings = append(warnings, fmt.Sprintf("Unknown AGENT_LOG_LEVEL=%q, using WARNING", v))
		}
		cfg.LogLevel = level
	}
	return cfg, warnings
}
