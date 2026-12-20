// Package actions polls the backend for actions (container lifecycle, exec,
// logs, environment), runs them against the local Docker Engine and reports
// their results.
package actions

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/docker"
)

// Action types, as backend/actions_queue.py ActionType defines them.
const (
	TypeContainerAction = "container_action"
	TypeExec            = "exec"
	TypeGetLogs         = "get_logs"
	TypeGetEnv          = "get_env"
)

const (
	pollTimeout   = 10 * time.Second
	resultTimeout = 10 * time.Second
	errorTimeout  = 5 * time.Second
	// queueSize bounds the actions waiting for the worker; polling pauses
	// when it is full rather than taking actions it cannot start.
	queueSize = 64
)

// Action is one queued action.
type Action struct {
	ID      string         `json:"id"`
	Type    string         `json:"type"`
	Payload map[string]any `json:"payload"`
}

// Docker is what actions need from the Docker Engine.
type Docker interface {
	ContainerAction(ctx context.Context, id, action string) error
	Exec(ctx context.Context, id string, cmd []string) (string, error)
}

// LogReader returns the recent log messages of a container.
type LogReader func(ctx context.Context, id string, tail int) ([]string, error)

// Poller polls the backend for this agent's actions.
type Poller struct {
	BackendURL string
	AgentID    string
	AuthKey    string
	Interval   time.Duration
	Docker     Docker
	Logs       LogReader
	HTTP       *http.Client
}

// New returns a poller; the collector reads logs for get_logs.
func New(backendURL, agentID, authKey string, interval time.Duration, client *docker.Client, collector *docker.Collector) *Poller {
	return &Poller{
		BackendURL: strings.TrimRight(backendURL, "/"),
		AgentID:    agentID,
		AuthKey:    authKey,
		Interval:   interval,
		Docker:     client,
		Logs:       CollectorLogReader(collector),
		HTTP:       &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()},
	}
}

// CollectorLogReader reads a container's last lines through the collector.
func CollectorLogReader(c *docker.Collector) LogReader {
	return func(ctx context.Context, id string, tail int) ([]string, error) {
		entries, err := c.ContainerLogs(ctx, docker.Container{ID: id}, docker.LogOptions{Tail: tail})
		if err != nil {
			return nil, err
		}
		out := make([]string, len(entries))
		for i, e := range entries {
			out[i] = e.Message
		}
		return out, nil
	}
}

// Close releases idle connections.
func (p *Poller) Close() { p.HTTP.CloseIdleConnections() }

func (p *Poller) request(ctx context.Context, method, path string, body any, timeout time.Duration) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.BackendURL+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if p.AuthKey != "" {
		req.Header.Set("Authorization", "Bearer "+p.AuthKey)
	}
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	return resp.StatusCode, data, err
}

// Poll returns the pending actions (empty on any failure).
func (p *Poller) Poll(ctx context.Context) []Action {
	status, data, err := p.request(ctx, http.MethodGet, "/api/agent/actions?agent_id="+url.QueryEscape(p.AgentID), nil, pollTimeout)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("Failed to poll actions", "error", err)
		}
		return nil
	}
	if status != http.StatusOK {
		slog.Warn("Failed to poll actions", "status", status)
		return nil
	}
	var body struct {
		Actions []Action `json:"actions"`
	}
	if err := json.Unmarshal(data, &body); err != nil {
		slog.Error("Unexpected action poll answer", "error", err)
		return nil
	}
	return body.Actions
}

// SendResult reports an action's outcome.
func (p *Poller) SendResult(ctx context.Context, actionID string, success bool, output string) {
	status, _, err := p.request(ctx, http.MethodPost, "/api/agent/result", map[string]any{
		"agent_id":     p.AgentID,
		"action_id":    actionID,
		"success":      success,
		"output":       output,
		"completed_at": time.Now().UTC().Format("2006-01-02T15:04:05.000000"),
	}, resultTimeout)
	if err != nil {
		slog.Error("Failed to send action result", "action_id", actionID, "error", err)
	} else if status != http.StatusOK {
		slog.Warn("Failed to send action result", "action_id", actionID, "status", status)
	}
}

// ReportSystemError reports a system-level error for dashboard visibility.
func (p *Poller) ReportSystemError(ctx context.Context, category, errorType, message string) {
	if len(message) > 1000 {
		message = message[:1000]
	}
	status, _, err := p.request(ctx, http.MethodPost, "/api/agent/system-error", map[string]any{
		"agent_id": p.AgentID, "category": category, "error_type": errorType, "error": message,
	}, errorTimeout)
	if err != nil || status != http.StatusOK {
		slog.Debug("Failed to report system error", "status", status, "error", err)
	}
}

func str(payload map[string]any, key string) string {
	s, _ := payload[key].(string)
	return s
}

// Execute runs one action and returns its outcome.
func (p *Poller) Execute(ctx context.Context, a Action) (success bool, output string) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("Action execution failed", "action_type", a.Type, "panic", r)
			success, output = false, fmt.Sprint(r)
		}
	}()
	slog.Info("Executing action", "action_type", a.Type, "action_id", a.ID)
	payload := a.Payload
	if payload == nil {
		payload = map[string]any{}
	}
	switch a.Type {
	case TypeContainerAction:
		return p.containerAction(ctx, payload)
	case TypeExec:
		return p.exec(ctx, str(payload, "container_id"), payload["command"])
	case TypeGetLogs:
		return p.getLogs(ctx, payload)
	case TypeGetEnv:
		id := str(payload, "container_id")
		if id == "" {
			return false, "Missing container_id"
		}
		return p.exec(ctx, id, []any{"printenv"})
	}
	return false, "Unknown action type: " + a.Type
}

func (p *Poller) containerAction(ctx context.Context, payload map[string]any) (bool, string) {
	id, action := str(payload, "container_id"), str(payload, "action")
	if id == "" || action == "" {
		return false, "Missing container_id or action"
	}
	if !docker.ValidContainerActions[action] {
		return false, "Invalid action: " + action
	}
	if err := p.Docker.ContainerAction(ctx, id, action); err != nil {
		return false, fmt.Sprintf("Container %s failed: %v", action, err)
	}
	return true, fmt.Sprintf("Container %s successful", action)
}

// command accepts a list of arguments or a single string (one argument).
func command(raw any) []string {
	switch v := raw.(type) {
	case string:
		if v != "" {
			return []string{v}
		}
	case []any:
		out := make([]string, 0, len(v))
		for _, arg := range v {
			if s, ok := arg.(string); ok {
				out = append(out, s)
			} else {
				out = append(out, fmt.Sprint(arg))
			}
		}
		return out
	case []string:
		return v
	}
	return nil
}

func (p *Poller) exec(ctx context.Context, id string, rawCmd any) (bool, string) {
	cmd := command(rawCmd)
	if id == "" || len(cmd) == 0 {
		return false, "Missing container_id or command"
	}
	out, err := p.Docker.Exec(ctx, id, cmd)
	if err != nil {
		return false, err.Error()
	}
	return true, out
}

func (p *Poller) getLogs(ctx context.Context, payload map[string]any) (bool, string) {
	id := str(payload, "container_id")
	if id == "" {
		return false, "Missing container_id"
	}
	tail := 100
	switch v := payload["tail"].(type) {
	case float64:
		tail = int(v)
	case nil:
	default:
		return false, fmt.Sprintf("Invalid tail: %v", v)
	}
	if tail < 0 {
		tail = 100
	}
	lines, err := p.Logs(ctx, id, tail)
	if err != nil {
		return false, "Failed to get logs: " + err.Error()
	}
	if len(lines) == 0 {
		return true, "No logs available"
	}
	return true, strings.Join(lines, "\n")
}

// Run polls until ctx ends. Actions run one at a time, in order, on a worker
// so that a long exec does not stop the polling that keeps the agent marked
// online.
func (p *Poller) Run(ctx context.Context) {
	slog.Debug("Action poller started", "agent_id", p.AgentID, "interval", p.Interval)
	queue := make(chan Action, queueSize)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for a := range queue {
			success, output := p.Execute(ctx, a)
			// Report even when shutting down: the backend otherwise waits for the TTL.
			p.SendResult(context.WithoutCancel(ctx), a.ID, success, output)
		}
	}()
	defer func() {
		close(queue)
		<-done
	}()

	ticker := time.NewTicker(p.Interval)
	defer ticker.Stop()
	for {
		for _, a := range p.Poll(ctx) {
			select {
			case queue <- a:
			case <-ctx.Done():
				return
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
