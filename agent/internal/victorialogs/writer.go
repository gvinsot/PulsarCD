package victorialogs

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/accesslog"
	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
)

// ResumeWindow is how far back a restarting agent looks for the last line it sent.
const ResumeWindow = 7 * 24 * time.Hour

// Writer writes this host's records to VictoriaLogs.
//
// Records are appended (VictoriaLogs has no document ids), so the agent must
// not send a line twice: the collector drops lines it already sent, and at
// startup it resumes after the newest line stored for each container.
type Writer struct {
	Client *Client
	Host   string

	writeCount atomic.Int64
}

// NewWriter returns a writer for this host.
func NewWriter(client *Client, host string) *Writer {
	return &Writer{Client: client, Host: host}
}

// Initialize fails when VictoriaLogs is unreachable (the caller retries).
func (w *Writer) Initialize(ctx context.Context) error {
	if !w.Client.Health(ctx) {
		return &Error{Message: "VictoriaLogs not reachable at " + w.Client.URL}
	}
	slog.Warn("Agent VictoriaLogs connection OK", "url", w.Client.URL)
	return nil
}

// SelfTest writes a self-test record, makes it searchable and reads it back.
func (w *Writer) SelfTest(ctx context.Context) bool {
	result := w.Client.Probe(ctx, w.Host)
	if result.OK {
		slog.Warn("Self-test OK: VictoriaLogs write and read work", "url", w.Client.URL)
	} else {
		slog.Error("SELF-TEST FAILED — VictoriaLogs pipeline is broken!", "url", w.Client.URL,
			"result", fmt.Sprintf("%+v", result))
	}
	return result.OK
}

// LatestLogTimes returns the newest stored line per container of this host,
// so a restarted agent resumes where it stopped instead of re-sending the
// tail of every container log.
func (w *Writer) LatestLogTimes(ctx context.Context) (map[string]time.Time, error) {
	rows, err := w.Client.Query(ctx,
		Stream(KindLog, "host", w.Host)+" | stats by (container_id) max(_time) as latest",
		time.Now().Add(-ResumeWindow), time.Time{})
	if err != nil {
		return nil, err
	}
	out := make(map[string]time.Time, len(rows))
	for _, row := range rows {
		latest, ok := ParseTime(row["latest"])
		if row["container_id"] != "" && ok {
			out[row["container_id"]] = latest
		}
	}
	return out, nil
}

// CountRecentLogs returns the lines this host stored over the last minutes
// (-1 when unknown).
func (w *Writer) CountRecentLogs(ctx context.Context, minutes int) int64 {
	rows, err := w.Client.Query(ctx, Stream(KindLog, "host", w.Host)+" | stats count() as n",
		time.Now().Add(-time.Duration(minutes)*time.Minute), time.Time{})
	if err != nil {
		return -1
	}
	if len(rows) == 0 {
		return 0
	}
	return Integer(rows[0]["n"])
}

// IndexLogs appends log lines; Traefik requests and WAF blocks also become
// access records. Returns the number of log lines written.
func (w *Writer) IndexLogs(ctx context.Context, entries []logparse.Entry) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}
	logs := make([]Row, 0, len(entries))
	var access []Row
	for _, e := range entries {
		logs = append(logs, LogRow(e))
		if doc, ok := accesslog.Build(e); ok {
			access = append(access, AccessRow(doc))
		}
	}
	written, err := w.Client.Insert(ctx, logs, KindLog)
	if err != nil {
		slog.Error("Failed to index logs", "error", err)
		return 0, err
	}
	if len(access) > 0 {
		if _, err := w.Client.Insert(ctx, access, KindAccess); err != nil {
			slog.Error("Failed to index access records", "error", err)
		}
	}
	if n := w.writeCount.Add(1); n%50 == 0 {
		slog.Warn("[periodic] Indexed logs", "write_num", n, "count", written, "access", len(access))
	}
	return written, nil
}

// IndexMetrics appends one host sample and every container's sample, two
// requests in all.
func (w *Writer) IndexMetrics(ctx context.Context, at time.Time, host Row, containers []Row) error {
	if _, err := w.Client.Insert(ctx, []Row{MetricRow(KindHostMetric, at, host)}, KindHostMetric); err != nil {
		slog.Error("Failed to index metrics", "error", err)
		return err
	}
	if len(containers) == 0 {
		return nil
	}
	rows := make([]Row, len(containers))
	for i, c := range containers {
		rows[i] = MetricRow(KindContainerMetric, at, c)
	}
	if _, err := w.Client.Insert(ctx, rows, KindContainerMetric); err != nil {
		slog.Error("Failed to index metrics", "error", err)
		return err
	}
	return nil
}

// Close releases the client's connections.
func (w *Writer) Close() { w.Client.Close() }
