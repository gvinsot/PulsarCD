package actions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeDocker struct {
	mu      sync.Mutex
	calls   []string
	block   chan struct{}
	failing bool
}

func (f *fakeDocker) ContainerAction(_ context.Context, id, action string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, action+" "+id)
	if f.failing {
		return errors.New("404: No such container: " + id)
	}
	return nil
}

func (f *fakeDocker) Exec(ctx context.Context, id string, cmd []string) (string, error) {
	if f.block != nil {
		select {
		case <-f.block:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "exec "+id+" "+strings.Join(cmd, " "))
	return "out of " + strings.Join(cmd, " "), nil
}

type fakeBackend struct {
	mu      sync.Mutex
	pending []Action
	polls   int
	results []map[string]any
	errors  []map[string]any
	auth    []string
	query   []string
}

func (b *fakeBackend) serve(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.auth = append(b.auth, r.Header.Get("Authorization"))
	switch r.URL.Path {
	case "/api/agent/actions":
		b.polls++
		b.query = append(b.query, r.URL.RawQuery)
		json.NewEncoder(w).Encode(map[string]any{"agent_id": "a", "actions": b.pending})
		b.pending = nil
	case "/api/agent/result":
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		b.results = append(b.results, body)
		w.Write([]byte(`{"status":"ok"}`))
	case "/api/agent/system-error":
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		b.errors = append(b.errors, body)
		w.Write([]byte(`{"status":"ok"}`))
	default:
		http.NotFound(w, r)
	}
}

func (b *fakeBackend) resultCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.results)
}

func newPoller(t *testing.T, d Docker) (*Poller, *fakeBackend) {
	t.Helper()
	b := &fakeBackend{}
	srv := httptest.NewServer(http.HandlerFunc(b.serve))
	t.Cleanup(srv.Close)
	p := &Poller{
		BackendURL: srv.URL, AgentID: "node 1&x", AuthKey: "secret", Interval: 10 * time.Millisecond,
		Docker: d, HTTP: srv.Client(),
		Logs: func(_ context.Context, id string, tail int) ([]string, error) {
			if id == "empty" {
				return nil, nil
			}
			return []string{"line1 of " + id, "line2"}, nil
		},
	}
	return p, b
}

func TestExecute(t *testing.T) {
	d := &fakeDocker{}
	p, _ := newPoller(t, d)
	ctx := context.Background()
	cases := []struct {
		action  Action
		success bool
		output  string
	}{
		{Action{Type: TypeContainerAction, Payload: map[string]any{"container_id": "c1", "action": "restart"}}, true, "Container restart successful"},
		{Action{Type: TypeContainerAction, Payload: map[string]any{"container_id": "c1", "action": "kill"}}, false, "Invalid action: kill"},
		{Action{Type: TypeContainerAction, Payload: map[string]any{"container_id": "c1"}}, false, "Missing container_id or action"},
		{Action{Type: TypeExec, Payload: map[string]any{"container_id": "c1", "command": []any{"ls", "-la"}}}, true, "out of ls -la"},
		{Action{Type: TypeExec, Payload: map[string]any{"container_id": "c1", "command": "uptime"}}, true, "out of uptime"},
		{Action{Type: TypeExec, Payload: map[string]any{"container_id": "c1"}}, false, "Missing container_id or command"},
		{Action{Type: TypeGetEnv, Payload: map[string]any{"container_id": "c1"}}, true, "out of printenv"},
		{Action{Type: TypeGetEnv}, false, "Missing container_id"},
		{Action{Type: TypeGetLogs, Payload: map[string]any{"container_id": "c1", "tail": 5.0}}, true, "line1 of c1\nline2"},
		{Action{Type: TypeGetLogs, Payload: map[string]any{"container_id": "empty"}}, true, "No logs available"},
		{Action{Type: "reboot"}, false, "Unknown action type: reboot"},
	}
	for _, c := range cases {
		success, output := p.Execute(ctx, c.action)
		if success != c.success || output != c.output {
			t.Errorf("%s %v -> %v %q, want %v %q", c.action.Type, c.action.Payload, success, output, c.success, c.output)
		}
	}

	d.failing = true
	success, output := p.Execute(ctx, Action{Type: TypeContainerAction, Payload: map[string]any{"container_id": "c9", "action": "stop"}})
	if success || output != "Container stop failed: 404: No such container: c9" {
		t.Errorf("got %v %q", success, output)
	}
}

func TestRunExecutesInOrderAndReports(t *testing.T) {
	d := &fakeDocker{}
	p, b := newPoller(t, d)
	b.pending = []Action{
		{ID: "1", Type: TypeContainerAction, Payload: map[string]any{"container_id": "c1", "action": "stop"}},
		{ID: "2", Type: TypeContainerAction, Payload: map[string]any{"container_id": "c1", "action": "start"}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for b.resultCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done

	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.results) != 2 || b.results[0]["action_id"] != "1" || b.results[1]["action_id"] != "2" ||
		b.results[0]["success"] != true || b.results[0]["agent_id"] != "node 1&x" || b.results[0]["completed_at"] == "" {
		t.Fatalf("results %v", b.results)
	}
	if strings.Join(d.calls, ",") != "stop c1,start c1" {
		t.Fatalf("calls %v", d.calls)
	}
	if b.query[0] != "agent_id=node+1%26x" {
		t.Fatalf("query %q", b.query[0])
	}
	for _, auth := range b.auth {
		if auth != "Bearer secret" {
			t.Fatalf("auth %q", auth)
		}
	}
}

func TestLongExecDoesNotStopPolling(t *testing.T) {
	d := &fakeDocker{block: make(chan struct{})}
	p, b := newPoller(t, d)
	b.pending = []Action{{ID: "slow", Type: TypeExec, Payload: map[string]any{"container_id": "c1", "command": "sleep"}}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		b.mu.Lock()
		polls := b.polls
		b.mu.Unlock()
		if polls >= 5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d polls while an exec runs", polls)
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(d.block)
	for b.resultCount() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if b.resultCount() != 1 {
		t.Fatal("slow exec result not reported")
	}
}

func TestReportSystemError(t *testing.T) {
	p, b := newPoller(t, &fakeDocker{})
	p.ReportSystemError(context.Background(), "logstore", "SelfTestFailed", strings.Repeat("x", 1500))
	if len(b.errors) != 1 || b.errors[0]["category"] != "logstore" || len(b.errors[0]["error"].(string)) != 1000 {
		t.Fatalf("errors %v", b.errors)
	}
}

func TestPollFailuresReturnNothing(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusUnauthorized)
	}))
	defer srv.Close()
	p := &Poller{BackendURL: srv.URL, AgentID: "a", HTTP: srv.Client()}
	if actions := p.Poll(context.Background()); actions != nil {
		t.Fatalf("actions %v", actions)
	}
	p.BackendURL = "http://127.0.0.1:1"
	if actions := p.Poll(context.Background()); actions != nil {
		t.Fatalf("actions %v", actions)
	}
}
