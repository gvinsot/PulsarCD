package victorialogs

import (
	"bytes"
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/accesslog"
	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
)

// Row is one VictoriaLogs record. Nil and empty values are dropped by clean.
type Row map[string]any

// RFC3339 formats a time as UTC RFC 3339 with nanoseconds, the precision of
// Docker log timestamps.
func RFC3339(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000000000Z")
}

// ParseTime parses a VictoriaLogs _time value.
func ParseTime(value string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(value))
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

// Num reads a returned value as a float (false for missing / NaN / non-numeric).
func Num(value string) (float64, bool) {
	f, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	return f, true
}

// Integer reads a returned value as an int (0 when unknown).
func Integer(value string) int64 {
	f, ok := Num(value)
	if !ok {
		return 0
	}
	return int64(f)
}

// Quote returns a LogsQL string literal: JSON escaping is valid inside a
// double-quoted LogsQL string, so no value can break out of it.
func Quote(value string) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(value)
	return strings.TrimSuffix(buf.String(), "\n")
}

// Stream returns a {kind="...", label="..."} stream filter; labels are
// key/value pairs.
func Stream(kind string, labels ...string) string {
	parts := []string{"kind=" + Quote(kind)}
	for i := 0; i+1 < len(labels); i += 2 {
		parts = append(parts, labels[i]+"="+Quote(labels[i+1]))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// Exact returns an exact-match filter on a plain field name.
func Exact(name, value string) string {
	return name + ":=" + Quote(value)
}

func clean(row Row) Row {
	out := make(Row, len(row))
	for key, value := range row {
		switch v := value.(type) {
		case nil:
			continue
		case string:
			if v == "" {
				continue
			}
		case *float64:
			if v == nil {
				continue
			}
			value = *v
		case bool:
			if v {
				value = "true"
			} else {
				value = "false"
			}
		case time.Time:
			value = RFC3339(v)
		}
		out[key] = value
	}
	return out
}

func timeOf(t time.Time) string {
	if t.IsZero() {
		t = time.Now()
	}
	return RFC3339(t)
}

// LogRow is a container log line; parsed_fields is kept whole, as a JSON string.
func LogRow(e logparse.Entry) Row {
	row := Row{
		"_time":           timeOf(e.Timestamp),
		"_msg":            e.Message,
		"kind":            KindLog,
		"host":            e.Host,
		"container_id":    e.ContainerID,
		"container_name":  e.ContainerName,
		"compose_project": e.ComposeProject,
		"compose_service": e.ComposeService,
		"stream":          e.Stream,
		"level":           e.Level,
	}
	if e.HTTPStatus != 0 {
		row["http_status"] = e.HTTPStatus
	}
	if len(e.ParsedFields) > 0 {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(e.ParsedFields); err == nil {
			row["parsed_fields"] = strings.TrimSuffix(buf.String(), "\n")
		}
	}
	return clean(row)
}

// MetricRow is a container or host metrics sample; every metric is a field.
// metrics must not carry the timestamp, which is passed separately.
func MetricRow(kind string, at time.Time, metrics Row) Row {
	row := make(Row, len(metrics)+3)
	for k, v := range metrics {
		row[k] = v
	}
	// A record needs a message; one per source keeps them compressible.
	msg := kind
	if name, _ := metrics["container_name"].(string); name != "" {
		msg = name
	} else if host, _ := metrics["host"].(string); host != "" {
		msg = host
	}
	row["_time"] = timeOf(at)
	row["_msg"] = msg
	row["kind"] = kind
	return clean(row)
}

// AccessRow is a Traefik request or WAF block.
func AccessRow(doc accesslog.Doc) Row {
	row := make(Row, len(doc.Fields)+3)
	for _, f := range doc.Fields {
		row[f.Key] = f.Value
	}
	first := doc.Get("method")
	if first == nil || first == "" {
		first = doc.Get("event")
	}
	var parts []string
	for _, part := range []any{first, doc.Get("request_host"), doc.Get("path"), doc.Get("status")} {
		switch v := part.(type) {
		case string:
			if v != "" {
				parts = append(parts, v)
			}
		case int64:
			if v != 0 {
				parts = append(parts, strconv.FormatInt(v, 10))
			}
		}
	}
	summary := strings.Join(parts, " ")
	if summary == "" {
		summary, _ = doc.Get("event").(string)
	}
	row["_time"] = timeOf(doc.Timestamp)
	row["_msg"] = summary
	row["kind"] = KindAccess
	return clean(row)
}
