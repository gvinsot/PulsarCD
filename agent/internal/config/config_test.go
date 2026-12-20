package config

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaults(t *testing.T) {
	cfg, warnings := Load(func(string) string { return "" })
	if len(warnings) != 0 {
		t.Fatalf("warnings %v", warnings)
	}
	if cfg.AgentID != "agent-default" || cfg.DockerURL != "unix:///var/run/docker.sock" ||
		cfg.LogInterval != 30*time.Second || cfg.MetricsInterval != 15*time.Second ||
		cfg.ActionPollInterval != 2*time.Second || cfg.LogLinesPerFetch != 500 || cfg.LogLevel != slog.LevelWarn {
		t.Fatalf("defaults %+v", cfg)
	}
}

func TestEnvironment(t *testing.T) {
	env := map[string]string{
		"AGENT_AGENT_ID": "node-1", "AGENT_BACKEND_URL": "http://swarm-manager:8000",
		"AGENT_VICTORIALOGS__URL": "http://victorialogs:9428", "AGENT_VICTORIALOGS__USERNAME": "u",
		"AGENT_VICTORIALOGS__PASSWORD": "p", "AGENT_DOCKER_URL": "tcp://127.0.0.1:2375",
		"AGENT_LOG_INTERVAL": "10", "AGENT_METRICS_INTERVAL": "abc", "AGENT_ACTION_POLL_INTERVAL": "0",
		"AGENT_LOG_LINES_PER_FETCH": "50", "AGENT_AUTH_KEY": "k", "AGENT_LOG_LEVEL": "info",
	}
	cfg, warnings := Load(func(k string) string { return env[k] })
	if cfg.AgentID != "node-1" || cfg.BackendURL != "http://swarm-manager:8000" ||
		cfg.VictoriaLogsURL != "http://victorialogs:9428" || cfg.VictoriaLogsUsername != "u" ||
		cfg.VictoriaLogsPassword != "p" || cfg.DockerURL != "tcp://127.0.0.1:2375" ||
		cfg.LogInterval != 10*time.Second || cfg.LogLinesPerFetch != 50 || cfg.AuthKey != "k" ||
		cfg.LogLevel != slog.LevelInfo {
		t.Fatalf("config %+v", cfg)
	}
	// Invalid values keep their default.
	if cfg.MetricsInterval != 15*time.Second || cfg.ActionPollInterval != 2*time.Second || len(warnings) != 2 {
		t.Fatalf("metrics=%v poll=%v warnings=%v", cfg.MetricsInterval, cfg.ActionPollInterval, warnings)
	}
}

func TestParseLevel(t *testing.T) {
	for value, want := range map[string]slog.Level{
		"DEBUG": slog.LevelDebug, "info": slog.LevelInfo, "WARNING": slog.LevelWarn, "warn": slog.LevelWarn,
		"ERROR": slog.LevelError, "CRITICAL": slog.LevelError,
	} {
		if got, ok := ParseLevel(value); !ok || got != want {
			t.Errorf("ParseLevel(%q) = %v, %v", value, got, ok)
		}
	}
	if _, ok := ParseLevel("loud"); ok {
		t.Error("unknown level accepted")
	}
}

func TestLoadSecrets(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "PULSARCD_TEST_SECRET_A"), []byte("value-a\n"), 0o600)
	os.WriteFile(filepath.Join(dir, "PULSARCD_TEST_SECRET_B"), []byte("from-file"), 0o600)
	os.WriteFile(filepath.Join(dir, "not-valid-name"), []byte("x"), 0o600)
	os.Mkdir(filepath.Join(dir, "PULSARCD_TEST_DIR"), 0o700)
	t.Setenv("PULSARCD_TEST_SECRET_B", "from-env")
	t.Setenv("PULSARCD_TEST_SECRET_A", "")
	os.Unsetenv("PULSARCD_TEST_SECRET_A")

	LoadSecrets(dir)
	if got := os.Getenv("PULSARCD_TEST_SECRET_A"); got != "value-a" {
		t.Errorf("A = %q", got)
	}
	if got := os.Getenv("PULSARCD_TEST_SECRET_B"); got != "from-env" {
		t.Errorf("an existing variable was overwritten: %q", got)
	}
	if _, ok := os.LookupEnv("PULSARCD_TEST_DIR"); ok {
		t.Error("a directory was loaded")
	}
	LoadSecrets(filepath.Join(dir, "missing")) // no panic
}
