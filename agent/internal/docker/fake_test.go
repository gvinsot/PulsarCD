package docker

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
)

// FakeEngine is a minimal Docker Engine API served on a temporary unix socket.
type FakeEngine struct {
	mu         sync.Mutex
	Containers []map[string]any
	Logs       map[string][]byte // short id -> raw log stream
	Stats      map[string]string // short id -> stats JSON
	Top        map[string]string
	ExecOutput []byte
	ExecStatus int
	Requests   []string // "METHOD /path?query"
	ExecCmds   [][]string
	URL        string
}

func frame(stream byte, payload string) []byte {
	n := len(payload)
	return append([]byte{stream, 0, 0, 0, byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}, payload...)
}

// filterSince keeps the frames at or after since ("seconds.nanoseconds"),
// like Docker; plain (TTY) streams are returned whole.
func filterSince(logs []byte, since string) []byte {
	if since == "" {
		return logs
	}
	sec, nsec, _ := strings.Cut(since, ".")
	s, _ := strconv.ParseInt(sec, 10, 64)
	ns, _ := strconv.ParseInt(nsec, 10, 64)
	from := time.Unix(s, ns)
	frames, _ := logparse.SplitFrames(logs, false)
	if len(frames) == 0 {
		return logs
	}
	var out []byte
	for _, f := range frames {
		stamp, _, _ := strings.Cut(string(f.Payload), " ")
		if t, err := time.Parse(time.RFC3339Nano, stamp); err == nil && t.Before(from) {
			continue
		}
		out = append(out, frame(f.Stream, string(f.Payload))...)
	}
	return out
}

func newFakeEngine(t *testing.T) *FakeEngine {
	t.Helper()
	f := &FakeEngine{Logs: map[string][]byte{}, Stats: map[string]string{}, Top: map[string]string{}, ExecStatus: 200}
	socket := filepath.Join(t.TempDir(), "docker.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(f.serve))
	srv.Listener = listener
	srv.Start()
	t.Cleanup(srv.Close)
	f.URL = "unix://" + socket
	return f
}

func (f *FakeEngine) requests() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.Requests...)
}

func (f *FakeEngine) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Requests = append(f.Requests, r.Method+" "+r.URL.RequestURI())
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	id := ""
	if len(parts) > 1 {
		id = parts[1]
	}
	switch {
	case r.URL.Path == "/containers/json":
		json.NewEncoder(w).Encode(f.Containers)
	case r.URL.Path == "/info":
		fmt.Fprint(w, `{"MemTotal": 8589934592}`)
	case len(parts) == 3 && parts[0] == "containers" && parts[2] == "logs":
		logs, ok := f.Logs[id]
		if !ok {
			http.Error(w, `{"message":"No such container: `+id+`"}`, http.StatusNotFound)
			return
		}
		w.Write(filterSince(logs, r.URL.Query().Get("since")))
	case len(parts) == 3 && parts[0] == "containers" && parts[2] == "stats":
		stats, ok := f.Stats[id]
		if !ok {
			http.Error(w, `{"message":"boom"}`, http.StatusInternalServerError)
			return
		}
		fmt.Fprint(w, stats)
	case len(parts) == 3 && parts[0] == "containers" && parts[2] == "top":
		fmt.Fprint(w, f.Top[id])
	case len(parts) == 3 && parts[0] == "containers" && parts[2] == "exec":
		var body struct{ Cmd []string }
		json.NewDecoder(r.Body).Decode(&body)
		f.ExecCmds = append(f.ExecCmds, body.Cmd)
		if id == "missing" {
			http.Error(w, `{"message":"No such container: missing"}`, http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"Id":"exec123"}`)
	case len(parts) == 3 && parts[0] == "exec" && parts[2] == "start":
		w.Header().Set("Content-Type", "application/vnd.docker.raw-stream")
		w.WriteHeader(f.ExecStatus)
		w.Write(f.ExecOutput)
	case len(parts) == 3 && parts[0] == "containers" && r.Method == http.MethodPost:
		if parts[2] == "start" && id == "started" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case len(parts) == 2 && parts[0] == "containers" && r.Method == http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
	default:
		http.NotFound(w, r)
	}
}
