package accesslog

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
)

const traefikLine = `{"ClientAddr":"80.94.95.211:52053","ClientHost":"80.94.95.211","ClientPort":"52053",` +
	`"DownstreamContentSize":19,"DownstreamStatus":404,"Duration":2506383,"OriginStatus":0,` +
	`"Overhead":17423,"RequestAddr":"sowarm.ai","RequestHost":"sowarm.ai","RequestMethod":"GET",` +
	`"RequestPath":"/.git/config?x=1","RequestProtocol":"HTTP/1.1","RequestScheme":"https",` +
	`"RouterName":"sowarm@swarm","entryPointName":"websecure","level":"info","msg":"",` +
	`"request_User-Agent":"Mozilla/5.0 (scanner)","time":"2026-09-19T18:14:08Z"}`

const corazaLine = `2026-08-30T13:09:46Z ERR [client "45.148.10.38"] Coraza: Access denied (phase 2). ` +
	`Remote File Inclusion Attempt [file "_inline_"] [line "14"] [id "1003"] [rev ""] ` +
	`[msg "Remote File Inclusion Attempt"] [data ""] [severity "emergency"] [ver ""] ` +
	`[maturity "0"] [accuracy "0"] [hostname ""] [uri "/?redirect=https%3A%2F%2Fevil.com"] ` +
	`[unique_id "PybAiefQoqZsCGkKFdv"] entryPointName=websecure middlewareName=waf@file ` +
	`middlewareType=wasm routerName=ai-friendly@swarm`

var stamp = time.Date(2026, 9, 19, 18, 14, 8, 279129000, time.UTC)

func entry(message string) logparse.Entry {
	level, status, fields := logparse.ParseMessage(message)
	return logparse.Entry{
		Timestamp: stamp, Host: "server-a", ContainerID: "abc",
		ContainerName: "privatenetwork_traefik.1.xyz", ComposeProject: "privatenetwork",
		ComposeService: "traefik", Stream: "stdout", Message: message,
		Level: level, HTTPStatus: status, ParsedFields: fields,
	}
}

func withFields(t *testing.T, edit func(map[string]any)) string {
	t.Helper()
	var fields map[string]any
	if err := json.Unmarshal([]byte(traefikLine), &fields); err != nil {
		t.Fatal(err)
	}
	edit(fields)
	b, _ := json.Marshal(fields)
	return string(b)
}

func TestTraefikRequest(t *testing.T) {
	doc, ok := Build(entry(traefikLine))
	if !ok {
		t.Fatal("no access record")
	}
	want := map[string]any{
		"event": EventRequest, "client_ip": "80.94.95.211", "internal": false,
		"request_host": "sowarm.ai", "method": "GET", "status": int64(404),
		"router": "sowarm@swarm", "entrypoint": "websecure", "user_agent": "Mozilla/5.0 (scanner)",
		"duration_ms": 2.506, "size": int64(19), "host": "server-a",
		"path": "/.git/config", "uri": "/.git/config?x=1",
	}
	for key, value := range want {
		if got := doc.Get(key); got != value {
			t.Errorf("%s = %#v, want %#v", key, got, value)
		}
	}
	if !doc.Timestamp.Equal(stamp) {
		t.Errorf("timestamp %v", doc.Timestamp)
	}
}

func TestTraefikVariants(t *testing.T) {
	noRouter := withFields(t, func(f map[string]any) { delete(f, "RouterName") })
	if doc, _ := Build(entry(noRouter)); doc.Get("router") != nil {
		t.Error("unmatched host must have no router")
	}
	noHost := withFields(t, func(f map[string]any) { delete(f, "RequestHost") })
	if doc, _ := Build(entry(noHost)); doc.Get("request_host") != "-" {
		t.Error("missing host header must count as an endpoint")
	}
	private := withFields(t, func(f map[string]any) { f["ClientHost"] = "192.168.1.10" })
	if doc, _ := Build(entry(private)); doc.Get("internal") != true {
		t.Error("private client must be internal")
	}
	bad := withFields(t, func(f map[string]any) { f["ClientHost"] = "not-an-ip" })
	if _, ok := Build(entry(bad)); ok {
		t.Error("unparseable client must be skipped")
	}
	if _, ok := Build(entry(`{"level":"info","msg":"hello"}`)); ok {
		t.Error("other JSON logs must be ignored")
	}
	if _, ok := Build(entry("2026-09-19T18:00:00Z INF Traefik started")); ok {
		t.Error("plain lines must be ignored")
	}
}

func TestCorazaBlock(t *testing.T) {
	doc, ok := Build(entry(corazaLine))
	if !ok {
		t.Fatal("no access record")
	}
	want := map[string]any{
		"event": EventWAFBlock, "client_ip": "45.148.10.38", "rule_id": "1003",
		"rule_msg": "Remote File Inclusion Attempt", "path": "/",
		"uri": "/?redirect=https%3A%2F%2Fevil.com", "router": "ai-friendly@swarm",
	}
	for key, value := range want {
		if got := doc.Get(key); got != value {
			t.Errorf("%s = %#v, want %#v", key, got, value)
		}
	}
	if doc.Get("status") != nil {
		t.Error("a WAF block has no status")
	}
	if _, ok := Build(entry(strings.Replace(corazaLine, `[client "45.148.10.38"] `, "", 1))); ok {
		t.Error("line without client must be skipped")
	}
}

func TestNormalizeIP(t *testing.T) {
	if got := NormalizeIP(" 2001:0db8::0001 "); got != "2001:db8::1" {
		t.Errorf("got %q", got)
	}
	if NormalizeIP("not-an-ip") != "" || NormalizeIP(nil) != "" {
		t.Error("invalid addresses must be rejected")
	}
}

func TestIsInternalIP(t *testing.T) {
	cases := map[string]bool{
		"10.0.0.1": true, "172.16.5.4": true, "192.168.1.1": true, "127.0.0.1": true,
		"169.254.1.1": true, "::1": true, "fe80::1": true, "fd00::1": true,
		"8.8.8.8": false, "80.94.95.211": false, "2a00:1450::1": false, "100.64.0.1": false,
		"::ffff:10.0.0.1": true, "192.0.0.9": false,
	}
	for ip, want := range cases {
		if got := IsInternalIP(ip); got != want {
			t.Errorf("IsInternalIP(%s) = %v, want %v", ip, got, want)
		}
	}
}
