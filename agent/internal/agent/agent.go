// Package agent assembles the Docker collector, the VictoriaLogs writer and
// the action poller, and runs their loops until shutdown.
//
// Logs and metrics go straight to VictoriaLogs; the backend only exchanges
// actions and their results with the agent.
package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/actions"
	"github.com/gvinsot/PulsarCD/agent/internal/config"
	"github.com/gvinsot/PulsarCD/agent/internal/docker"
	"github.com/gvinsot/PulsarCD/agent/internal/gpu"
	"github.com/gvinsot/PulsarCD/agent/internal/victorialogs"
)

// Startup retries while VictoriaLogs comes up (DNS, network, service start).
var (
	StartupRetries    = 30
	StartupRetryDelay = 2 * time.Second
)

// Agent is one host agent.
type Agent struct {
	Config    config.Config
	Docker    *docker.Client
	Collector *docker.Collector
	Writer    *victorialogs.Writer
	Poller    *actions.Poller
}

// New wires the agent's components from its configuration.
func New(cfg config.Config) (*Agent, error) {
	client, err := docker.NewClient(cfg.DockerURL)
	if err != nil {
		return nil, err
	}
	collector := docker.NewCollector(client, cfg.AgentID, gpu.NewCollector())
	writer := victorialogs.NewWriter(
		victorialogs.NewClient(cfg.VictoriaLogsURL, cfg.VictoriaLogsUsername, cfg.VictoriaLogsPassword), cfg.AgentID)
	poller := actions.New(cfg.BackendURL, cfg.AgentID, cfg.AuthKey, cfg.ActionPollInterval, client, collector)
	return &Agent{Config: cfg, Docker: client, Collector: collector, Writer: writer, Poller: poller}, nil
}

// Close releases every client's connections.
func (a *Agent) Close() {
	a.Docker.Close()
	a.Writer.Close()
	a.Poller.Close()
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// waitForVictoriaLogs retries the connection, failing after StartupRetries.
func (a *Agent) waitForVictoriaLogs(ctx context.Context) error {
	var err error
	for attempt := 1; attempt <= StartupRetries; attempt++ {
		if err = a.Writer.Initialize(ctx); err == nil {
			return nil
		}
		if attempt == StartupRetries {
			break
		}
		slog.Warn("VictoriaLogs not ready, retrying...", "attempt", attempt, "max_retries", StartupRetries, "error", err)
		if !sleep(ctx, StartupRetryDelay) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("failed to connect to VictoriaLogs after %d attempts: %w", StartupRetries, err)
}

// Run starts the agent and blocks until ctx is cancelled (nil) or startup fails.
func (a *Agent) Run(ctx context.Context) error {
	slog.Warn("Starting PulsarCD Agent", "agent_id", a.Config.AgentID, "backend_url", a.Config.BackendURL,
		"victorialogs_url", a.Config.VictoriaLogsURL)

	if err := a.waitForVictoriaLogs(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}

	if !a.Writer.SelfTest(ctx) {
		slog.Error("VictoriaLogs self-test FAILED — logs will NOT be stored! Check VictoriaLogs connectivity and disk space.")
		a.Poller.ReportSystemError(ctx, "logstore", "SelfTestFailed",
			"VictoriaLogs self-test failed — logs will not be stored")
	}

	// Resume after the newest line already stored for each container instead
	// of sending the tail of every log again.
	if positions, err := a.Writer.LatestLogTimes(ctx); err != nil {
		slog.Warn("Could not restore log positions; tails will be re-read", "error", err)
	} else {
		a.Collector.ResumeFrom(positions)
		slog.Warn("Log positions restored", "containers", len(positions))
	}

	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); a.loop(ctx, "log_collection", a.Config.LogInterval, a.logCycle()) }()
	go func() { defer wg.Done(); a.loop(ctx, "metrics_collection", a.Config.MetricsInterval, a.metricsCycle) }()
	go func() { defer wg.Done(); a.Poller.Run(ctx) }()
	slog.Debug("Agent started successfully")
	wg.Wait()
	slog.Debug("Agent stopped")
	return nil
}

// loop runs fn, then waits interval, until ctx ends. A panic in fn is
// logged and reported to the backend instead of killing the agent.
func (a *Agent) loop(ctx context.Context, category string, interval time.Duration, fn func(context.Context)) {
	for ctx.Err() == nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					slog.Error("Collection error", "category", category, "panic", r)
					a.Poller.ReportSystemError(ctx, category, "panic", fmt.Sprint(r))
				}
			}()
			fn(ctx)
		}()
		if !sleep(ctx, interval) {
			return
		}
	}
}

func (a *Agent) logCycle() func(context.Context) {
	cycle := 0
	return func(ctx context.Context) {
		cycle++
		batch, err := a.Collector.CollectLogs(ctx, a.Config.LogLinesPerFetch)
		if err != nil {
			if ctx.Err() == nil {
				slog.Error("Log collection error", "error", err, "cycle", cycle)
			}
			return
		}
		indexed := 0
		if len(batch.Entries) > 0 {
			// Positions only move past stored lines: after a failed write the
			// same lines are fetched again on the next cycle.
			if indexed, err = a.Writer.IndexLogs(ctx, batch.Entries); err != nil {
				slog.Error("Log lines not stored; they will be fetched again", "error", err,
					"cycle", cycle, "lines", len(batch.Entries))
			} else {
				a.Collector.Commit(batch)
			}
		}
		// Always at WARNING: silent failures are the worst kind.
		slog.Warn("Log cycle", "cycle", cycle, "collected", len(batch.Entries), "indexed", indexed)
		if cycle%10 == 0 {
			slog.Warn("Lines stored over the last 5 minutes", "count", a.Writer.CountRecentLogs(ctx, 5), "cycle", cycle)
		}
	}
}

func (a *Agent) metricsCycle(ctx context.Context) {
	at := time.Now()
	host, stats := a.Collector.CollectStats(ctx)
	rows := make([]victorialogs.Row, len(stats))
	for i, s := range stats {
		rows[i] = s.Row(a.Config.AgentID)
	}
	if err := a.Writer.IndexMetrics(ctx, at, host.Row(a.Config.AgentID), rows); err != nil {
		return
	}
	args := []any{"host_cpu", host.CPUPercent, "containers", len(stats)}
	if host.GPU.Percent != nil {
		args = append(args, "gpu_percent", *host.GPU.Percent)
	}
	slog.Debug("Collected metrics", args...)
}
