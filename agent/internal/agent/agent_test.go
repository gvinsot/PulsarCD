package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/config"
	"github.com/gvinsot/PulsarCD/agent/internal/testutil"
	"github.com/gvinsot/PulsarCD/agent/internal/victorialogs"
)

func frame(stream byte, payload string) []byte {
	n := len(payload)
	return append([]byte{stream, 0, 0, 0, byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}, payload...)
}

// engine is a fake Docker Engine with one running container.
type engine struct {
	mu   sync.Mutex
	logs []byte
	ops  []string
}

func (e *engine) append(lines ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, l := range lines {
		e.logs = append(e.logs, frame(1, l+"\n")...)
	}
}

func (e *engine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case r.URL.Path == "/containers/json":
		fmt.Fprint(w, `[{"Id":"aaaaaaaaaaaa0000","Names":["/web.1"],"Image":"nginx","State":"running",
			"Labels":{"com.docker.stack.namespace":"shop","com.docker.swarm.service.name":"shop_web"}}]`)
	case r.URL.Path == "/info":
		fmt.Fprint(w, `{"MemTotal":1073741824}`)
	case r.URL.Path == "/containers/aaaaaaaaaaaa/logs":
		w.Write(e.logs)
	case r.URL.Path == "/containers/aaaaaaaaaaaa/stats":
		fmt.Fprint(w, `{"cpu_stats":{"cpu_usage":{"total_usage":300},"system_cpu_usage":2000,"online_cpus":2},
			"precpu_stats":{"cpu_usage":{"total_usage":100},"system_cpu_usage":1000},
			"memory_stats":{"usage":52428800,"limit":1073741824}}`)
	case r.URL.Path == "/containers/aaaaaaaaaaaa/restart":
		e.ops = append(e.ops, "restart")
		w.WriteHeader(http.StatusNoContent)
	default:
		http.NotFound(w, r)
	}
}

type backend struct {
	mu      sync.Mutex
	pending []map[string]any
	results []map[string]any
}

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch r.URL.Path {
	case "/api/agent/actions":
		json.NewEncoder(w).Encode(map[string]any{"actions": b.pending})
		b.pending = nil
	case "/api/agent/result":
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		b.results = append(b.results, body)
	default:
		w.Write([]byte(`{"status":"ok"}`))
	}
}

func count(t *testing.T, c *victorialogs.Client, query string) int64 {
	t.Helper()
	if err := c.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	rows, err := c.Query(context.Background(), query+" | stats count() as n", time.Time{}, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		return 0
	}
	return victorialogs.Integer(rows[0]["n"])
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func startAgent(t *testing.T, cfg config.Config) (cancel func()) {
	t.Helper()
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	return func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
		a.Close()
	}
}

func TestAgentEndToEnd(t *testing.T) {
	vlURL := testutil.StartVictoriaLogs(t)
	vl := victorialogs.NewClient(vlURL, "", "")
	defer vl.Close()

	// Recent lines: a restarted agent only looks back victorialogs.ResumeWindow.
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	at := func(offset time.Duration) string { return base.Add(offset).Format(time.RFC3339Nano) }
	eng := &engine{}
	eng.append(at(time.Second+time.Nanosecond)+` "GET / HTTP/1.1" 200 512`, at(2500*time.Millisecond)+" [error] upstream timed out")
	dockerSrv := httptest.NewServer(eng)
	defer dockerSrv.Close()
	be := &backend{pending: []map[string]any{{"id": "act-1", "type": "container_action",
		"payload": map[string]any{"container_id": "aaaaaaaaaaaa", "action": "restart"}}}}
	backendSrv := httptest.NewServer(be)
	defer backendSrv.Close()

	cfg, _ := config.Load(func(string) string { return "" })
	cfg.AgentID = "e2e-host"
	cfg.BackendURL = backendSrv.URL
	cfg.DockerURL = dockerSrv.URL
	cfg.VictoriaLogsURL = vlURL
	cfg.LogInterval = 50 * time.Millisecond
	cfg.MetricsInterval = 50 * time.Millisecond
	cfg.ActionPollInterval = 20 * time.Millisecond

	logs := victorialogs.Stream(victorialogs.KindLog, "host", "e2e-host")
	stop := startAgent(t, cfg)
	waitFor(t, "the first log lines", func() bool { return count(t, vl, logs) == 2 })
	waitFor(t, "the action result", func() bool { be.mu.Lock(); defer be.mu.Unlock(); return len(be.results) == 1 })
	waitFor(t, "metrics", func() bool {
		return count(t, vl, victorialogs.Stream(victorialogs.KindContainerMetric, "host", "e2e-host")+
			` container_name:="web.1" compose_service:"" cpu_percent:=40`) > 0 &&
			count(t, vl, victorialogs.Stream(victorialogs.KindHostMetric, "host", "e2e-host")+` memory_total_mb:=1024`) > 0
	})

	eng.append(at(2700*time.Millisecond) + " third line")
	waitFor(t, "the new line", func() bool { return count(t, vl, logs) == 3 })
	time.Sleep(200 * time.Millisecond) // several more cycles: nothing is sent twice
	if n := count(t, vl, logs); n != 3 {
		t.Fatalf("%d lines stored, want 3", n)
	}
	stop()

	be.mu.Lock()
	if be.results[0]["action_id"] != "act-1" || be.results[0]["success"] != true {
		t.Fatalf("result %v", be.results[0])
	}
	be.mu.Unlock()
	eng.mu.Lock()
	if strings.Join(eng.ops, ",") != "restart" {
		t.Fatalf("docker ops %v", eng.ops)
	}
	eng.mu.Unlock()

	// A restarted agent resumes after the newest stored line: the tail it
	// reads again is not stored a second time.
	eng.append(at(3*time.Second) + " after restart")
	stop = startAgent(t, cfg)
	defer stop()
	waitFor(t, "the line written after the restart", func() bool { return count(t, vl, logs) >= 4 })
	time.Sleep(200 * time.Millisecond)
	if n := count(t, vl, logs); n != 4 {
		t.Fatalf("%d lines stored after restart, want 4", n)
	}
	if n := count(t, vl, logs+` level:=ERROR compose_project:=shop compose_service:=web`); n != 1 {
		t.Fatalf("%d ERROR lines with compose labels, want 1", n)
	}
	if n := count(t, vl, logs+` http_status:=200`); n != 1 {
		t.Fatalf("%d lines with http_status=200, want 1", n)
	}
}

func TestRunFailsWithoutVictoriaLogs(t *testing.T) {
	StartupRetries, StartupRetryDelay = 2, 10*time.Millisecond
	defer func() { StartupRetries, StartupRetryDelay = 30, 2*time.Second }()
	cfg, _ := config.Load(func(string) string { return "" })
	cfg.VictoriaLogsURL = "http://127.0.0.1:1"
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "after 2 attempts") {
		t.Fatalf("err %v", err)
	}
}

func TestInvalidDockerURL(t *testing.T) {
	cfg, _ := config.Load(func(string) string { return "" })
	cfg.DockerURL = "ssh://host"
	if _, err := New(cfg); err == nil {
		t.Fatal("invalid Docker URL accepted")
	}
}

// flakyStore is a VictoriaLogs insert endpoint that fails while down is set.
type flakyStore struct {
	mu    sync.Mutex
	down  bool
	lines []string
}

func (s *flakyStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		http.Error(w, "disk full", http.StatusServiceUnavailable)
		return
	}
	if r.URL.Path == "/insert/jsonline" && strings.Contains(r.URL.Query().Get("_stream_fields"), "container_name") {
		dec := json.NewDecoder(r.Body)
		for {
			var row map[string]any
			if dec.Decode(&row) != nil {
				break
			}
			s.lines = append(s.lines, fmt.Sprint(row["_msg"]))
		}
	}
}

func TestFailedWriteIsRetried(t *testing.T) {
	eng := &engine{}
	eng.append("2026-01-01T00:00:01.1Z one", "2026-01-01T00:00:01.2Z two")
	dockerSrv := httptest.NewServer(eng)
	defer dockerSrv.Close()
	store := &flakyStore{down: true}
	storeSrv := httptest.NewServer(store)
	defer storeSrv.Close()

	cfg, _ := config.Load(func(string) string { return "" })
	cfg.DockerURL = dockerSrv.URL
	cfg.VictoriaLogsURL = storeSrv.URL
	a, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	cycle := a.logCycle()
	ctx := context.Background()

	cycle(ctx) // the write fails: the lines must not be considered sent
	cycle(ctx)
	if !a.Collector.Position("aaaaaaaaaaaa").IsZero() {
		t.Fatal("position moved past lines that were not stored")
	}
	store.mu.Lock()
	store.down = false
	store.mu.Unlock()
	cycle(ctx)
	eng.append("2026-01-01T00:00:01.3Z three")
	cycle(ctx)
	cycle(ctx)

	store.mu.Lock()
	defer store.mu.Unlock()
	if got := strings.Join(store.lines, ","); got != "one,two,three" {
		t.Fatalf("stored %q, want one,two,three", got)
	}
}
