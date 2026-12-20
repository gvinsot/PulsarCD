// Package accesslog turns Traefik JSON access-log lines and Coraza WAF denials
// into flat kind=access records, where client IP, host and path can be
// aggregated by the security view.
//
// It mirrors shared/access_log.py, which the backend uses for the logs it
// collects itself; keep both in step.
package accesslog

import (
	"encoding/json"
	"fmt"
	"math"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
)

const (
	MaxPathLength      = 256
	MaxURILength       = 1024
	MaxHostLength      = 255
	MaxUserAgentLength = 256
	MaxRuleMsgLength   = 256

	EventRequest  = "request"
	EventWAFBlock = "waf_block"

	userAgentKey = "request_User-Agent"
	corazaMarker = "Coraza: Access denied"
)

// Keys every Traefik JSON access-log line carries.
var traefikKeys = []string{"ClientHost", "DownstreamStatus", "RequestPath"}

var (
	corazaClientRE = regexp.MustCompile(`\[client "([^"]+)"\]`)
	corazaTagRE    = regexp.MustCompile(`\[(id|msg|uri) "((?:[^"\\]|\\.)*)"\]`)
	routerNameRE   = regexp.MustCompile(`\brouterName=(\S+)`)
)

// Field is one key of an access record, kept in a stable order.
type Field struct {
	Key   string
	Value any // string, int64, float64, bool or nil (dropped when written)
}

// Doc is an access record: its time, then its fields in Python's order.
type Doc struct {
	Timestamp time.Time
	Fields    []Field
}

// Get returns a field's value (nil when absent).
func (d Doc) Get(key string) any {
	for _, f := range d.Fields {
		if f.Key == key {
			return f.Value
		}
	}
	return nil
}

// NormalizeIP returns the canonical form of an IP address, or "".
func NormalizeIP(value any) string {
	if value == nil {
		return ""
	}
	addr, err := netip.ParseAddr(strings.TrimSpace(toString(value)))
	if err != nil {
		return ""
	}
	return addr.String()
}

func mustPrefixes(cidrs ...string) []netip.Prefix {
	out := make([]netip.Prefix, len(cidrs))
	for i, c := range cidrs {
		out[i] = netip.MustParsePrefix(c)
	}
	return out
}

// Python's ipaddress is_private tables (3.11.10+ / 3.12.4+).
var (
	private4 = mustPrefixes("0.0.0.0/8", "10.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
		"192.0.0.0/24", "192.0.0.170/31", "192.0.2.0/24", "192.168.0.0/16", "198.18.0.0/15",
		"198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4", "255.255.255.255/32")
	private4Except = mustPrefixes("192.0.0.9/32", "192.0.0.10/32")
	private6       = mustPrefixes("::1/128", "::/128", "::ffff:0.0.0.0/96", "64:ff9b:1::/48", "100::/64",
		"2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20", "fc00::/7", "fe80::/10")
	private6Except = mustPrefixes("2001:1::1/128", "2001:1::2/128", "2001:3::/32", "2001:4:112::/48",
		"2001:20::/28", "2001:30::/28")
)

func inAny(addr netip.Addr, prefixes []netip.Prefix) bool {
	for _, p := range prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// IsInternalIP reports whether an address is private, loopback or link-local.
// Internal traffic dominates request counts, so the security view hides it.
func IsInternalIP(ip string) bool {
	addr, err := netip.ParseAddr(ip)
	if err != nil {
		return false
	}
	addr = addr.WithZone("")
	if addr.Is4In6() {
		addr = addr.Unmap()
	}
	if addr.Is4() {
		return inAny(addr, private4) && !inAny(addr, private4Except)
	}
	return (inAny(addr, private6) && !inAny(addr, private6Except)) || addr.IsLoopback() || addr.IsLinkLocalUnicast()
}

// toString renders a decoded JSON value the way Python's str() would for the
// types that matter here.
func toString(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case json.Number:
		return v.String()
	case bool:
		if v {
			return "True"
		}
		return "False"
	case nil:
		return "None"
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return fmt.Sprint(v)
		}
		return string(b)
	}
}

func truncate(text string, max int) string {
	if len(text) <= max {
		return text
	}
	runes := []rune(text)
	if len(runes) <= max {
		return text
	}
	return string(runes[:max])
}

// text returns a trimmed, bounded string, or nil for missing/empty/"-".
func text(value any, max int) any {
	if value == nil {
		return nil
	}
	t := strings.TrimSpace(toString(value))
	if t == "" || t == "-" {
		return nil
	}
	return truncate(t, max)
}

// toInt converts like Python's int(): integral strings and numbers, floats truncated.
func toInt(value any) any {
	switch v := value.(type) {
	case json.Number:
		if n, err := strconv.ParseInt(v.String(), 10, 64); err == nil {
			return n
		}
		if f, err := v.Float64(); err == nil && !math.IsInf(f, 0) && !math.IsNaN(f) {
			return int64(f)
		}
	case string:
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
			return n
		}
	case bool:
		if v {
			return int64(1)
		}
		return int64(0)
	case float64:
		return int64(v)
	case int:
		return int64(v)
	case int64:
		return v
	}
	return nil
}

func path(uri string) string {
	p := truncate(strings.SplitN(uri, "?", 2)[0], MaxPathLength)
	if p == "" {
		return "/"
	}
	return p
}

func base(entry logparse.Entry, event, ip string) []Field {
	return []Field{
		{"host", entry.Host},
		{"event", event},
		{"client_ip", ip},
		{"internal", IsInternalIP(ip)},
	}
}

func fromTraefik(entry logparse.Entry, fields map[string]any) (Doc, bool) {
	ip := NormalizeIP(fields["ClientHost"])
	if ip == "" {
		return Doc{}, false
	}
	uri := ""
	if v := fields["RequestPath"]; v != nil && v != "" {
		uri = toString(v)
	}
	requestHost := text(fields["RequestHost"], MaxHostLength)
	if requestHost == nil {
		// A request without a Host header is still an endpoint worth counting.
		requestHost = "-"
	}
	var durationMS any
	if ns, ok := toInt(fields["Duration"]).(int64); ok {
		durationMS = math.Round(float64(ns)/1e6*1000) / 1000
	}
	out := append(base(entry, EventRequest, ip),
		Field{"request_host", requestHost},
		Field{"method", text(fields["RequestMethod"], 16)},
		Field{"path", path(uri)},
		Field{"uri", truncate(uri, MaxURILength)},
		Field{"status", toInt(fields["DownstreamStatus"])},
		// Absent when no router matched the host: Traefik answered 404 itself.
		Field{"router", text(fields["RouterName"], MaxHostLength)},
		Field{"entrypoint", text(fields["entryPointName"], 64)},
		Field{"duration_ms", durationMS},
		Field{"size", toInt(fields["DownstreamContentSize"])},
		Field{"user_agent", text(fields[userAgentKey], MaxUserAgentLength)},
	)
	return Doc{Timestamp: entry.Timestamp, Fields: out}, true
}

func fromCoraza(entry logparse.Entry, message string) (Doc, bool) {
	client := corazaClientRE.FindStringSubmatch(message)
	if client == nil {
		return Doc{}, false
	}
	ip := NormalizeIP(client[1])
	if ip == "" {
		return Doc{}, false
	}
	tags := map[string]string{}
	for _, m := range corazaTagRE.FindAllStringSubmatch(message, -1) {
		tags[m[1]] = m[2]
	}
	uri := tags["uri"]
	var router any
	if m := routerNameRE.FindStringSubmatch(message); m != nil {
		router = truncate(m[1], MaxHostLength)
	}
	var ruleID, ruleMsg any
	if v, ok := tags["id"]; ok {
		ruleID = text(v, 32)
	}
	if v, ok := tags["msg"]; ok {
		ruleMsg = text(v, MaxRuleMsgLength)
	}
	out := append(base(entry, EventWAFBlock, ip),
		Field{"path", path(uri)},
		Field{"uri", truncate(uri, MaxURILength)},
		Field{"router", router},
		Field{"rule_id", ruleID},
		Field{"rule_msg", ruleMsg},
	)
	return Doc{Timestamp: entry.Timestamp, Fields: out}, true
}

// Build returns the access record of a log entry, or false unless the entry
// is a Traefik access-log line or a Coraza denial with a parseable client.
func Build(entry logparse.Entry) (Doc, bool) {
	if entry.ParsedFields != nil {
		all := true
		for _, key := range traefikKeys {
			if _, ok := entry.ParsedFields[key]; !ok {
				all = false
				break
			}
		}
		if all {
			return fromTraefik(entry, entry.ParsedFields)
		}
	}
	if strings.Contains(entry.Message, corazaMarker) {
		return fromCoraza(entry, entry.Message)
	}
	return Doc{}, false
}
