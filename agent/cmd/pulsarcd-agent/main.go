// Command pulsarcd-agent runs on every host: it collects the Docker
// containers' logs and metrics into VictoriaLogs and executes the actions the
// PulsarCD backend queues for this host.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/gvinsot/PulsarCD/agent/internal/agent"
	"github.com/gvinsot/PulsarCD/agent/internal/config"
)

// version is set at build time (-ldflags "-X main.version=...").
var version = "dev"

func main() {
	if len(os.Args) > 1 && (os.Args[1] == "-version" || os.Args[1] == "--version") {
		fmt.Println(version)
		return
	}
	os.Exit(run())
}

func run() int {
	// Docker secrets become environment variables (existing variables win).
	config.LoadSecrets(config.SecretsDir)
	cfg, warnings := config.Load(os.Getenv)

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel})))
	for _, w := range warnings {
		slog.Warn(w)
	}

	a, err := agent.New(cfg)
	if err != nil {
		slog.Error("Invalid agent configuration", "error", err)
		return 1
	}
	defer a.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	slog.Info("PulsarCD agent", "version", version)
	if err := a.Run(ctx); err != nil {
		slog.Error("Agent failed", "error", err)
		return 1
	}
	return 0
}
