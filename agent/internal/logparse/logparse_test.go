package logparse

import (
	"encoding/json"
	"testing"
	"time"
)

var fixedNow = func() time.Time { return time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC) }

func TestStripANSI(t *testing.T) {
	if got := StripANSI("\x1b[32mINFO\x1b[0m started"); got != "INFO started" {
		t.Fatalf("got %q", got)
	}
}

func TestDetectLogLevel(t *testing.T) {
	cases := map[string]string{
		"[ERROR] something went wrong":      "ERROR",
		"INFO: server started":              "INFO",
		"WARNING: disk full":                "WARN",
		"FATAL: out of memory":              "FATAL",
		"just a plain message":              "",
		"[DEBUG] trace info":                "DEBUG",
		"CRITICAL failure":                  "CRITICAL",
		"[__main__] [WARNING] something":    "WARN",
		"-> AI Error: fetch failed":         "ERROR",
		"2026-09-09T09:03:54Z ERROR - boom": "ERROR",
		// structlog pads the level: "[info     ]", not "[INFO]".
		"2026-09-09T12:00:51Z [info     ] Error pattern threshold reached, notifying": "INFO",
		// git writes "fatal:" into an error= field of an ordinary warning.
		`WARNING:backend.github_service:2026-09-09T09:27:38Z [warning  ] Failed to update repo error="fatal: ambiguous argument 'HEAD'"`: "WARN",
		"INFO:backend.error_detector:2026-09-09T12:06:51Z [info     ] Error detector periodic summary":                                   "INFO",
		"2026/09/09 09:59:46 [error] 38#38: *6262 open() failed":                                                                         "ERROR",
		"\x1b[31mERROR\x1b[0m: colored": "ERROR",
		"WARNINGS are not levels":       "",
	}
	for line, want := range cases {
		if got := DetectLogLevel(line); got != want {
			t.Errorf("DetectLogLevel(%q) = %q, want %q", line, got, want)
		}
	}
}

func TestDetectHTTPStatus(t *testing.T) {
	cases := map[string]int{
		`"GET /api HTTP/1.1" 200 1234`: 200,
		"status=404 method=GET":        404,
		"status_code: 500":             500,
		"[200] OK":                     200,
		"HTTP/1.1 503":                 503,
		"plain log message":            0,
		"code=99":                      0,
		`{"status": 201}`:              201,
		"[999] out of range":           0,
	}
	for line, want := range cases {
		if got := DetectHTTPStatus(line); got != want {
			t.Errorf("DetectHTTPStatus(%q) = %d, want %d", line, got, want)
		}
	}
}

func TestExtractTimestampAndMessage(t *testing.T) {
	ts, msg := ExtractTimestampAndMessage("2024-01-15T10:30:00.123456789Z Hello world", fixedNow)
	if msg != "Hello world" {
		t.Fatalf("message %q", msg)
	}
	if want := time.Date(2024, 1, 15, 10, 30, 0, 123456789, time.UTC); !ts.Equal(want) {
		t.Fatalf("timestamp %v, want %v", ts, want)
	}

	ts, _ = ExtractTimestampAndMessage("2024-01-15T10:30:00Z x", fixedNow)
	if want := time.Date(2024, 1, 15, 10, 30, 0, 0, time.UTC); !ts.Equal(want) {
		t.Fatalf("timestamp %v, want %v", ts, want)
	}

	ts, msg = ExtractTimestampAndMessage("plain log line", fixedNow)
	if msg != "plain log line" || !ts.Equal(fixedNow()) {
		t.Fatalf("got %v %q", ts, msg)
	}
}

func TestShouldFilter(t *testing.T) {
	if !ShouldFilter(`failed to parse CPU allowed micro secs: strconv.ParseFloat: parsing "max": invalid`) {
		t.Fatal("cgroup noise must be filtered")
	}
	if ShouldFilter("server started on port 8080") || ShouldFilter("") {
		t.Fatal("ordinary lines must be kept")
	}
}

func TestParseMessageJSON(t *testing.T) {
	level, status, fields := ParseMessage(`{"level":"warning","status":404,"big":12345678901234567890,"msg":"x"}`)
	if level != "WARN" || status != 404 {
		t.Fatalf("level=%q status=%d", level, status)
	}
	// Large integers keep their exact digits.
	out, _ := json.Marshal(fields)
	if string(out) != `{"big":12345678901234567890,"level":"warning","msg":"x","status":404}` {
		t.Fatalf("fields %s", out)
	}

	// Only an integer JSON status overrides the text scan.
	_, status, _ = ParseMessage(`{"status": 3.5, "line": "HTTP/1.1 503"}`)
	if status != 503 {
		t.Fatalf("status %d", status)
	}

	// Not JSON: no fields.
	if _, _, fields := ParseMessage("{not json"); fields != nil {
		t.Fatalf("fields %v", fields)
	}
	if _, _, fields := ParseMessage(`{"a":1} trailing`); fields != nil {
		t.Fatalf("fields %v", fields)
	}
}

func TestParseLine(t *testing.T) {
	base := Entry{Host: "server-a", ContainerID: "abc123", ComposeProject: "myproject", Stream: "stdout"}
	entry, ok := ParseLine("2024-01-15T10:30:00Z \x1b[31mERROR\x1b[0m database down", base, fixedNow)
	if !ok {
		t.Fatal("line dropped")
	}
	if entry.Host != "server-a" || entry.Level != "ERROR" || entry.Message != "ERROR database down" ||
		entry.ComposeProject != "myproject" {
		t.Fatalf("entry %+v", entry)
	}
	if _, ok := ParseLine(`failed to parse CPU allowed micro secs: parsing "max"`, base, fixedNow); ok {
		t.Fatal("noise kept")
	}
}

func frame(stream byte, payload string) []byte {
	n := len(payload)
	return append([]byte{stream, 0, 0, 0, byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n)}, payload...)
}

func TestSplitFrames(t *testing.T) {
	raw := append(frame(1, "out\n"), frame(2, "err\n")...)
	raw = append(raw, frame(1, "partial")[:10]...)
	frames, offset := SplitFrames(raw, false)
	if len(frames) != 2 || frames[0].Stream != 1 || string(frames[1].Payload) != "err\n" {
		t.Fatalf("frames %+v", frames)
	}
	if offset != len(frame(1, "out\n"))*2 {
		t.Fatalf("offset %d", offset)
	}
	// TTY output is not multiplexed: nothing decodes.
	frames, _ = SplitFrames([]byte("2024-01-15T10:30:00Z plain tty output\n"), false)
	if len(frames) != 0 {
		t.Fatalf("frames %+v", frames)
	}
}
