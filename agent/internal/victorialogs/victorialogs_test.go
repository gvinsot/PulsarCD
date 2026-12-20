package victorialogs

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
)

const traefikLine = `{"ClientHost":"80.94.95.211","DownstreamStatus":404,"RequestPath":"/.git/config",` +
	`"RequestHost":"sowarm.ai","RequestMethod":"GET","Duration":2506383}`

func entry(message string) logparse.Entry {
	level, status, fields := logparse.ParseMessage(message)
	return logparse.Entry{
		Timestamp: time.Date(2026, 9, 19, 18, 14, 8, 279129123, time.UTC), Host: "server-a",
		ContainerID: "abc", ContainerName: "traefik.1", ComposeProject: "privatenetwork",
		ComposeService: "traefik", Stream: "stdout", Message: message, Level: level,
		HTTPStatus: status, ParsedFields: fields,
	}
}

func TestQuoteAndStream(t *testing.T) {
	if got := Quote(`a"b\<c>`); got != `"a\"b\\<c>"` {
		t.Fatalf("Quote = %s", got)
	}
	if got := Stream(KindLog, "host", `x"y`); got != `{kind="log", host="x\"y"}` {
		t.Fatalf("Stream = %s", got)
	}
}

func TestLogRow(t *testing.T) {
	row := LogRow(entry(traefikLine))
	if row["_time"] != "2026-09-19T18:14:08.279129123Z" || row["kind"] != KindLog || row["host"] != "server-a" ||
		row["container_name"] != "traefik.1" {
		t.Fatalf("row %v", row)
	}
	var fields map[string]any
	if err := json.Unmarshal([]byte(row["parsed_fields"].(string)), &fields); err != nil || fields["ClientHost"] != "80.94.95.211" {
		t.Fatalf("parsed_fields %v (%v)", row["parsed_fields"], err)
	}

	if row := LogRow(entry(`"GET / HTTP/1.1" 503 12`)); row["http_status"] != 503 {
		t.Fatalf("http_status %v", row["http_status"])
	}

	plain := LogRow(entry("plain line"))
	for _, key := range []string{"level", "http_status", "parsed_fields"} {
		if _, ok := plain[key]; ok {
			t.Errorf("empty %s must be dropped", key)
		}
	}
}

func TestMetricRow(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var missing *float64
	row := MetricRow(KindHostMetric, at, Row{"host": "h1", "cpu_percent": 1.5, "gpu_percent": missing})
	if row["_msg"] != "h1" || row["kind"] != KindHostMetric || row["cpu_percent"] != 1.5 {
		t.Fatalf("row %v", row)
	}
	if _, ok := row["gpu_percent"]; ok {
		t.Error("unknown GPU must be dropped")
	}
	row = MetricRow(KindContainerMetric, at, Row{"host": "h1", "container_name": "web"})
	if row["_msg"] != "web" {
		t.Fatalf("row %v", row)
	}
}

// fakeVL records inserts and answers queries with canned rows.
type fakeVL struct {
	mu      sync.Mutex
	inserts map[string][]map[string]any // stream fields -> rows
	types   []string
	queries []string
	answer  string
	auth    string
}

func (f *fakeVL) handler(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.auth = r.Header.Get("Authorization")
	switch r.URL.Path {
	case "/health":
		w.Write([]byte("OK"))
	case "/insert/jsonline":
		f.types = append(f.types, r.Header.Get("Content-Type"))
		body, _ := io.ReadAll(r.Body)
		for _, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
			var row map[string]any
			json.Unmarshal([]byte(line), &row)
			f.inserts[r.URL.Query().Get("_stream_fields")] = append(f.inserts[r.URL.Query().Get("_stream_fields")], row)
		}
	case "/select/logsql/query":
		r.ParseForm()
		f.queries = append(f.queries, r.PostForm.Get("query"))
		w.Write([]byte(f.answer))
	default:
		http.NotFound(w, r)
	}
}

func newFake(t *testing.T) (*fakeVL, *Writer) {
	f := &fakeVL{inserts: map[string][]map[string]any{}}
	srv := httptest.NewServer(http.HandlerFunc(f.handler))
	t.Cleanup(srv.Close)
	w := NewWriter(NewClient(srv.URL+"/", "user", "pass"), "server-a")
	t.Cleanup(w.Close)
	return f, w
}

func TestIndexLogsWritesAccessRecords(t *testing.T) {
	f, w := newFake(t)
	coraza := `ERR [client "45.148.10.38"] Coraza: Access denied [id "1003"] [uri "/x"]`
	n, err := w.IndexLogs(context.Background(), []logparse.Entry{entry(traefikLine), entry("plain"), entry(coraza)})
	if n != 3 || err != nil {
		t.Fatalf("indexed %d, %v", n, err)
	}
	logs := f.inserts["kind,host,container_name"]
	access := f.inserts["kind,host"]
	if len(logs) != 3 || len(access) != 2 {
		t.Fatalf("logs=%d access=%d", len(logs), len(access))
	}
	if access[0]["event"] != "request" || access[1]["event"] != "waf_block" || access[0]["internal"] != "false" {
		t.Fatalf("access %v", access)
	}
	if access[0]["_msg"] != "GET sowarm.ai /.git/config 404" {
		t.Fatalf("summary %q", access[0]["_msg"])
	}
	for _, ct := range f.types {
		if ct != "application/stream+json" {
			t.Fatalf("content type %q", ct)
		}
	}
	if !strings.HasPrefix(f.auth, "Basic ") {
		t.Fatalf("auth %q", f.auth)
	}

	// No Traefik line, no access write.
	f.inserts = map[string][]map[string]any{}
	w.IndexLogs(context.Background(), []logparse.Entry{entry("plain")})
	if len(f.inserts["kind,host"]) != 0 {
		t.Fatal("unexpected access write")
	}
}

func TestLatestLogTimes(t *testing.T) {
	f, w := newFake(t)
	f.answer = `{"container_id":"abc","latest":"2026-09-19T18:14:08.279129123Z"}` + "\n" +
		`{"container_id":"","latest":"2026-09-19T18:14:08Z"}` + "\n"
	positions, err := w.LatestLogTimes(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(positions) != 1 || !positions["abc"].Equal(time.Date(2026, 9, 19, 18, 14, 8, 279129123, time.UTC)) {
		t.Fatalf("positions %v", positions)
	}
	if !strings.HasPrefix(f.queries[0], `{kind="log", host="server-a"} | stats by (container_id)`) {
		t.Fatalf("query %s", f.queries[0])
	}
}

func TestErrorsAreReported(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "disk full", http.StatusInternalServerError)
	}))
	defer srv.Close()
	w := NewWriter(NewClient(srv.URL, "", ""), "h")
	if n, err := w.IndexLogs(context.Background(), []logparse.Entry{entry("x")}); n != 0 || err == nil {
		t.Fatalf("indexed %d, %v: a failed write must be reported", n, err)
	}
	if err := w.Initialize(context.Background()); err == nil {
		t.Fatal("unhealthy VictoriaLogs accepted")
	}
	if n := w.CountRecentLogs(context.Background(), 5); n != -1 {
		t.Fatalf("count %d", n)
	}
	_, err := w.Client.Insert(context.Background(), []Row{{"_msg": "x"}}, KindLog)
	if e, ok := err.(*Error); !ok || e.Status != 500 || !strings.Contains(e.Message, "disk full") {
		t.Fatalf("err %v", err)
	}
}
