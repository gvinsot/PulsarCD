// Package docker talks to the local Docker Engine API and collects container
// logs and resource usage.
package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
)

// Request timeouts. Stats without streaming wait for a second CPU sample, logs
// and exec may move a lot of data.
const (
	DefaultTimeout = 30 * time.Second
	LogsTimeout    = 60 * time.Second
	ExecTimeout    = 5 * time.Minute

	// MaxLogBytes is the default cap of one log fetch (the agent runs with a
	// 256 MiB limit). A truncated fetch is detected and the collector resumes
	// before the cut, so nothing is skipped, only spread over cycles.
	MaxLogBytes = 16 << 20
	// MaxExecBytes caps the output of one exec action.
	MaxExecBytes = 16 << 20
)

// Client is a minimal Docker Engine API client.
type Client struct {
	BaseURL string
	HTTP    *http.Client
	// LogLimit caps the bytes read by one ContainerLogs call (MaxLogBytes).
	LogLimit int64
}

// NewClient returns a client for unix:///path, tcp://host:port or http(s):// URLs.
func NewClient(dockerURL string) (*Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	switch {
	case strings.HasPrefix(dockerURL, "unix://"):
		socket := strings.TrimPrefix(dockerURL, "unix://")
		if socket == "" {
			return nil, fmt.Errorf("empty Docker socket path in %q", dockerURL)
		}
		dialer := &net.Dialer{Timeout: 5 * time.Second}
		transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		}
		return &Client{BaseURL: "http://docker", HTTP: &http.Client{Transport: transport}, LogLimit: MaxLogBytes}, nil
	case strings.HasPrefix(dockerURL, "tcp://"):
		return &Client{BaseURL: "http://" + strings.TrimPrefix(dockerURL, "tcp://"), HTTP: &http.Client{Transport: transport}, LogLimit: MaxLogBytes}, nil
	case strings.HasPrefix(dockerURL, "http://"), strings.HasPrefix(dockerURL, "https://"):
		return &Client{BaseURL: strings.TrimRight(dockerURL, "/"), HTTP: &http.Client{Transport: transport}, LogLimit: MaxLogBytes}, nil
	}
	return nil, fmt.Errorf("unsupported Docker URL %q (unix://, tcp:// or http(s)://)", dockerURL)
}

// Close releases idle connections.
func (c *Client) Close() { c.HTTP.CloseIdleConnections() }

// APIError is a non-2xx Docker answer.
type APIError struct {
	Status int
	Body   string
}

func (e *APIError) Error() string {
	var payload struct {
		Message string `json:"message"`
	}
	if json.Unmarshal([]byte(e.Body), &payload) == nil && payload.Message != "" {
		return fmt.Sprintf("%d: %s", e.Status, payload.Message)
	}
	return fmt.Sprintf("%d: %s", e.Status, strings.TrimSpace(e.Body))
}

// Do sends a request and returns the status and up to limit bytes of body.
// Transport failures return an error; HTTP statuses are left to the caller.
func (c *Client) Do(ctx context.Context, method, path string, body any, timeout time.Duration, limit int64) (int, []byte, error) {
	status, data, _, err := c.do(ctx, method, path, body, timeout, limit)
	return status, data, err
}

// do is Do that also reports whether the body was cut at limit bytes.
func (c *Client) do(ctx context.Context, method, path string, body any, timeout time.Duration, limit int64) (int, []byte, bool, error) {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, false, err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, reader)
	if err != nil {
		return 0, nil, false, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, nil, false, err
	}
	defer resp.Body.Close()
	if limit <= 0 {
		limit = 32 << 20
	}
	// One byte more than the limit tells a cut body from one of exactly limit bytes.
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	truncated := int64(len(data)) > limit
	if truncated {
		data = data[:limit]
	}
	if err != nil {
		if len(data) == 0 {
			return resp.StatusCode, nil, false, err
		}
		// An interrupted body still carries what was read, but may end mid-line.
		truncated = true
	}
	return resp.StatusCode, data, truncated, nil
}

func (c *Client) getJSON(ctx context.Context, path string, out any) error {
	status, data, err := c.Do(ctx, http.MethodGet, path, nil, DefaultTimeout, 0)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return &APIError{Status: status, Body: string(data)}
	}
	return json.Unmarshal(data, out)
}

func idPath(id string) string { return url.PathEscape(id) }

// Container is a container summary.
type Container struct {
	ID             string // 12-character short id
	Name           string
	Image          string
	Status         string
	ComposeProject string
	ComposeService string
	Labels         map[string]string
}

type containerSummary struct {
	ID     string            `json:"Id"`
	Names  []string          `json:"Names"`
	Image  string            `json:"Image"`
	State  string            `json:"State"`
	Labels map[string]string `json:"Labels"`
}

func shortID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

// ListContainers lists all containers (running or not).
func (c *Client) ListContainers(ctx context.Context) ([]Container, error) {
	var raw []containerSummary
	if err := c.getJSON(ctx, "/containers/json?all=true", &raw); err != nil {
		return nil, err
	}
	out := make([]Container, 0, len(raw))
	for _, s := range raw {
		name := "unknown"
		if len(s.Names) > 0 {
			name = strings.TrimLeft(s.Names[0], "/")
		}
		image := s.Image
		if image == "" {
			image = "unknown"
		}
		labels := s.Labels
		if labels == nil {
			labels = map[string]string{}
		}
		project := labels["com.docker.stack.namespace"]
		if project == "" {
			project = labels["com.docker.compose.project"]
		}
		// com.docker.compose.service is the plain service name; the swarm label
		// is "stack_service", so strip the stack prefix.
		service := labels["com.docker.compose.service"]
		if service == "" {
			service = labels["com.docker.swarm.service.name"]
			if project != "" && strings.HasPrefix(service, project+"_") {
				service = service[len(project)+1:]
			}
		}
		out = append(out, Container{
			ID: shortID(s.ID), Name: name, Image: image, Status: strings.ToLower(s.State),
			ComposeProject: project, ComposeService: service, Labels: labels,
		})
	}
	return out, nil
}

// MemTotal returns the host memory in bytes, from /info.
func (c *Client) MemTotal(ctx context.Context) (float64, error) {
	var info struct {
		MemTotal float64 `json:"MemTotal"`
	}
	if err := c.getJSON(ctx, "/info", &info); err != nil {
		return 0, err
	}
	return info.MemTotal, nil
}

// ContainerPIDs returns the host PIDs of a running container's processes.
func (c *Client) ContainerPIDs(ctx context.Context, id string) ([]int, error) {
	var top struct {
		Titles    []string   `json:"Titles"`
		Processes [][]string `json:"Processes"`
	}
	if err := c.getJSON(ctx, "/containers/"+idPath(id)+"/top", &top); err != nil {
		return nil, err
	}
	pidIdx := 1 // PID is usually the second column
	for i, title := range top.Titles {
		if title == "PID" {
			pidIdx = i
			break
		}
	}
	var pids []int
	for _, proc := range top.Processes {
		if pidIdx < len(proc) {
			if pid, err := strconv.Atoi(proc[pidIdx]); err == nil {
				pids = append(pids, pid)
			}
		}
	}
	return pids, nil
}

// RawStats is the subset of /containers/{id}/stats the agent reads.
type RawStats struct {
	CPUStats    cpuStats `json:"cpu_stats"`
	PreCPUStats cpuStats `json:"precpu_stats"`
	MemoryStats struct {
		Usage float64 `json:"usage"`
		Limit float64 `json:"limit"`
	} `json:"memory_stats"`
	Networks map[string]struct {
		RxBytes float64 `json:"rx_bytes"`
		TxBytes float64 `json:"tx_bytes"`
	} `json:"networks"`
	BlkioStats struct {
		IOServiceBytesRecursive []struct {
			Op    string  `json:"op"`
			Value float64 `json:"value"`
		} `json:"io_service_bytes_recursive"`
	} `json:"blkio_stats"`
}

type cpuStats struct {
	CPUUsage struct {
		TotalUsage  float64   `json:"total_usage"`
		PercpuUsage []float64 `json:"percpu_usage"`
	} `json:"cpu_usage"`
	SystemCPUUsage *float64 `json:"system_cpu_usage"`
	OnlineCPUs     int      `json:"online_cpus"`
}

// ContainerStats returns one stats sample of a container.
func (c *Client) ContainerStats(ctx context.Context, id string) (*RawStats, error) {
	var stats RawStats
	if err := c.getJSON(ctx, "/containers/"+idPath(id)+"/stats?stream=false", &stats); err != nil {
		return nil, err
	}
	return &stats, nil
}

// LogOptions selects the lines of a log fetch: those at or after Since
// (nanosecond resolution) when set, else the last Tail lines (all lines when
// Tail is 0).
type LogOptions struct {
	Since time.Time
	Tail  int
}

// FormatSince renders a time as Docker's "seconds.nanoseconds" timestamp.
func FormatSince(t time.Time) string {
	return fmt.Sprintf("%d.%09d", t.Unix(), t.Nanosecond())
}

// ContainerLogs returns the raw log stream of a container, timestamps
// included, and whether it was cut at LogLimit bytes (the last line may then
// be incomplete and later lines are missing).
func (c *Client) ContainerLogs(ctx context.Context, id string, opts LogOptions) ([]byte, bool, error) {
	params := "timestamps=true&stdout=true&stderr=true"
	if !opts.Since.IsZero() {
		params += "&since=" + FormatSince(opts.Since)
	} else if opts.Tail > 0 {
		params += "&tail=" + strconv.Itoa(opts.Tail)
	}
	limit := c.LogLimit
	if limit <= 0 {
		limit = MaxLogBytes
	}
	status, data, truncated, err := c.do(ctx, http.MethodGet, "/containers/"+idPath(id)+"/logs?"+params, nil, LogsTimeout, limit)
	if err != nil {
		return nil, false, err
	}
	if status != http.StatusOK {
		return nil, false, &APIError{Status: status, Body: string(data)}
	}
	return data, truncated, nil
}

// ValidContainerActions are the lifecycle actions an agent accepts.
var ValidContainerActions = map[string]bool{
	"start": true, "stop": true, "restart": true, "pause": true, "unpause": true, "remove": true,
}

// ContainerAction runs a lifecycle action ("remove" forces the removal).
func (c *Client) ContainerAction(ctx context.Context, id, action string) error {
	method, path := http.MethodPost, "/containers/"+idPath(id)+"/"+action
	if action == "remove" {
		method, path = http.MethodDelete, "/containers/"+idPath(id)+"?force=true"
	}
	status, data, err := c.Do(ctx, method, path, nil, DefaultTimeout, 1<<20)
	if err != nil {
		return err
	}
	if status != http.StatusOK && status != http.StatusNoContent {
		return &APIError{Status: status, Body: string(data)}
	}
	return nil
}

// Exec runs a command inside a container and returns its combined output.
func (c *Client) Exec(ctx context.Context, id string, cmd []string) (string, error) {
	status, data, err := c.Do(ctx, http.MethodPost, "/containers/"+idPath(id)+"/exec", map[string]any{
		"AttachStdout": true, "AttachStderr": true, "Cmd": cmd,
	}, DefaultTimeout, 1<<20)
	if err != nil {
		return "", fmt.Errorf("failed to create exec: %w", err)
	}
	var created struct {
		ID string `json:"Id"`
	}
	if status != http.StatusCreated || json.Unmarshal(data, &created) != nil || created.ID == "" {
		return "", fmt.Errorf("failed to create exec: %w", &APIError{Status: status, Body: string(data)})
	}

	status, data, err = c.Do(ctx, http.MethodPost, "/exec/"+idPath(created.ID)+"/start",
		map[string]any{"Detach": false, "Tty": false}, ExecTimeout, MaxExecBytes)
	if err != nil {
		return "", fmt.Errorf("failed to start exec: %w", err)
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("failed to start exec: %w", &APIError{Status: status, Body: string(data)})
	}
	return ParseExecOutput(data), nil
}

// ParseExecOutput decodes an exec stream; anything that is not a complete
// frame (TTY output, truncation) is kept as plain text.
func ParseExecOutput(raw []byte) string {
	frames, offset := logparse.SplitFrames(raw, true)
	var out strings.Builder
	for _, f := range frames {
		out.WriteString(logparse.ToText(f.Payload))
	}
	if offset < len(raw) {
		out.WriteString(logparse.ToText(raw[offset:]))
	}
	return strings.TrimSpace(out.String())
}
