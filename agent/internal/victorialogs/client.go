// Package victorialogs writes the agent's records to VictoriaLogs and reads
// back what it needs to resume after a restart.
//
// The record format (kind stream field, stream fields per kind, field names)
// is shared with the backend: see shared/victorialogs.py. Both sides must
// agree, the backend reads what the agents write.
package victorialogs

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Record kinds.
const (
	KindLog             = "log"
	KindContainerMetric = "container_metric"
	KindHostMetric      = "host_metric"
	KindAccess          = "access"
	KindSelfTest        = "selftest"
)

// StreamFields identify the source of a record; they never change for that
// source. Per-record values (ids, statuses, IPs) must never be stream fields.
var StreamFields = map[string][]string{
	KindLog:             {"kind", "host", "container_name"},
	KindContainerMetric: {"kind", "host", "container_name"},
	KindHostMetric:      {"kind", "host"},
	KindAccess:          {"kind", "host"},
	KindSelfTest:        {"kind", "host"},
}

// DefaultTimeout bounds a request when the caller sets no deadline.
const DefaultTimeout = 30 * time.Second

// Error is a failed VictoriaLogs request (unreachable, bad query, timeout).
type Error struct {
	Message string
	Status  int
}

func (e *Error) Error() string { return e.Message }

// Client is a minimal VictoriaLogs HTTP API client.
type Client struct {
	URL      string
	Username string
	Password string
	Timeout  time.Duration
	HTTP     *http.Client
}

// NewClient returns a client for the VictoriaLogs base URL.
func NewClient(baseURL, username, password string) *Client {
	return &Client{
		URL:      strings.TrimRight(baseURL, "/"),
		Username: username,
		Password: password,
		Timeout:  DefaultTimeout,
		HTTP:     &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()},
	}
}

// Close releases idle connections.
func (c *Client) Close() { c.HTTP.CloseIdleConnections() }

func (c *Client) do(ctx context.Context, method, path string, params url.Values, body io.Reader,
	contentType string, timeout time.Duration) (*http.Response, context.CancelFunc, error) {
	if timeout <= 0 {
		timeout = c.Timeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	target := c.URL + path
	if len(params) > 0 {
		target += "?" + params.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		cancel()
		return nil, nil, &Error{Message: fmt.Sprintf("VictoriaLogs request: %v", err)}
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if c.Username != "" {
		req.SetBasicAuth(c.Username, c.Password)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		cancel()
		return nil, nil, &Error{Message: fmt.Sprintf("VictoriaLogs unreachable: %v", err)}
	}
	if resp.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 500))
		resp.Body.Close()
		cancel()
		return nil, nil, &Error{Message: fmt.Sprintf("VictoriaLogs returned %d: %s", resp.StatusCode, snippet),
			Status: resp.StatusCode}
	}
	return resp, cancel, nil
}

// Health reports whether VictoriaLogs answers its health check.
func (c *Client) Health(ctx context.Context) bool {
	resp, cancel, err := c.do(ctx, http.MethodGet, "/health", nil, nil, "", 5*time.Second)
	if err != nil {
		return false
	}
	defer cancel()
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return true
}

// Insert appends rows of one kind and returns the number of rows sent.
//
// The content type matters: VictoriaLogs answers 200 to a JSON-lines body
// sent as form data but stores none of it.
func (c *Client) Insert(ctx context.Context, rows []Row, kind string) (int, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	fields, ok := StreamFields[kind]
	if !ok {
		return 0, &Error{Message: "unknown record kind " + kind}
	}
	var body bytes.Buffer
	enc := json.NewEncoder(&body) // one object per line, newline-terminated
	enc.SetEscapeHTML(false)
	for _, row := range rows {
		if err := enc.Encode(row); err != nil {
			return 0, &Error{Message: fmt.Sprintf("encode row: %v", err)}
		}
	}
	params := url.Values{"_stream_fields": {strings.Join(fields, ",")}}
	resp, cancel, err := c.do(ctx, http.MethodPost, "/insert/jsonline", params, &body, "application/stream+json", 0)
	if err != nil {
		return 0, err
	}
	defer cancel()
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return len(rows), nil
}

// Query returns all the rows of a LogsQL query, one map per row. Values are
// strings, as VictoriaLogs returns them.
func (c *Client) Query(ctx context.Context, query string, start, end time.Time) ([]map[string]string, error) {
	params := url.Values{"timeout": {strconv.FormatFloat(c.Timeout.Seconds(), 'g', -1, 64) + "s"}}
	if !start.IsZero() {
		params.Set("start", RFC3339(start))
	}
	if !end.IsZero() {
		params.Set("end", RFC3339(end))
	}
	form := url.Values{"query": {query}}
	resp, cancel, err := c.do(ctx, http.MethodPost, "/select/logsql/query", params,
		strings.NewReader(form.Encode()), "application/x-www-form-urlencoded", c.Timeout+5*time.Second)
	if err != nil {
		return nil, err
	}
	defer cancel()
	defer resp.Body.Close()

	var rows []map[string]string
	reader := bufio.NewReader(resp.Body)
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			var raw map[string]any
			if err := json.Unmarshal(line, &raw); err != nil {
				return nil, &Error{Message: fmt.Sprintf("VictoriaLogs returned an invalid row: %v", err)}
			}
			row := make(map[string]string, len(raw))
			for k, v := range raw {
				if s, ok := v.(string); ok {
					row[k] = s
				} else {
					b, _ := json.Marshal(v)
					row[k] = string(b)
				}
			}
			rows = append(rows, row)
		}
		if errors.Is(readErr, io.EOF) {
			return rows, nil
		}
		if readErr != nil {
			return nil, &Error{Message: fmt.Sprintf("VictoriaLogs query interrupted: %v", readErr)}
		}
	}
}

// Flush makes the rows inserted so far searchable now (self-test).
func (c *Client) Flush(ctx context.Context) error {
	resp, cancel, err := c.do(ctx, http.MethodPost, "/internal/force_flush", nil, nil, "", 0)
	if err != nil {
		return err
	}
	defer cancel()
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return nil
}

// ProbeResult describes a self-test round trip.
type ProbeResult struct {
	Marker string `json:"marker"`
	Write  string `json:"write,omitempty"`
	Read   string `json:"read,omitempty"`
	Error  string `json:"error,omitempty"`
	OK     bool   `json:"ok"`
}

// Probe writes a self-test record, makes it searchable and reads it back.
func (c *Client) Probe(ctx context.Context, host string) ProbeResult {
	now := time.Now().UTC()
	result := ProbeResult{Marker: "probe-" + now.Format("20060102T150405.000000")}
	result.Marker = strings.Replace(result.Marker, ".", "", 1)
	row := Row{"_time": RFC3339(now), "_msg": result.Marker, "kind": KindSelfTest, "host": host}
	if _, err := c.Insert(ctx, []Row{row}, KindSelfTest); err != nil {
		result.Error = truncate(err.Error(), 300)
		return result
	}
	result.Write = "ok"
	if err := c.Flush(ctx); err != nil {
		result.Error = truncate(err.Error(), 300)
		return result
	}
	rows, err := c.Query(ctx, Stream(KindSelfTest, "host", host)+" "+Exact("_msg", result.Marker)+
		" | stats count() as n", time.Time{}, time.Time{})
	if err != nil {
		result.Error = truncate(err.Error(), 300)
		return result
	}
	if len(rows) > 0 && Integer(rows[0]["n"]) == 1 {
		result.Read = "ok"
	} else {
		result.Read = "missing"
	}
	result.OK = result.Read == "ok"
	return result
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
