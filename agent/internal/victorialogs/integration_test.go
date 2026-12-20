package victorialogs

import (
	"context"
	"testing"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
	"github.com/gvinsot/PulsarCD/agent/internal/testutil"
)

func TestAgainstVictoriaLogs(t *testing.T) {
	url := testutil.StartVictoriaLogs(t)
	ctx := context.Background()
	w := NewWriter(NewClient(url, "", ""), "it-host")
	defer w.Close()

	if err := w.Initialize(ctx); err != nil {
		t.Fatal(err)
	}
	if !w.SelfTest(ctx) {
		t.Fatal("self-test failed against a real VictoriaLogs")
	}

	newest := time.Now().UTC().Add(-time.Minute).Truncate(time.Microsecond).Add(123 * time.Nanosecond)
	entries := []logparse.Entry{
		{Timestamp: newest.Add(-time.Second), Host: "it-host", ContainerID: "c1", ContainerName: "web.1", Stream: "stdout",
			Message: "older line"},
		{Timestamp: newest, Host: "it-host", ContainerID: "c1", ContainerName: "web.1", Stream: "stderr",
			Message: "newest line", Level: "ERROR"},
		{Timestamp: newest, Host: "it-host", ContainerID: "c2", ContainerName: "traefik.1", Stream: "stdout",
			Message:      `{"ClientHost":"8.8.8.8","DownstreamStatus":200,"RequestPath":"/"}`,
			ParsedFields: map[string]any{"ClientHost": "8.8.8.8", "DownstreamStatus": 200, "RequestPath": "/"}},
	}
	if n, err := w.IndexLogs(ctx, entries); n != 3 || err != nil {
		t.Fatalf("indexed %d, %v", n, err)
	}
	err := w.IndexMetrics(ctx, time.Now(), Row{"host": "it-host", "cpu_percent": 12.5},
		[]Row{{"host": "it-host", "container_id": "c1", "container_name": "web.1", "cpu_percent": 3.25}})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Client.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	positions, err := w.LatestLogTimes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !positions["c1"].Equal(newest) || !positions["c2"].Equal(newest) {
		t.Fatalf("positions %v, want %v (nanosecond precision kept)", positions, newest)
	}
	if n := w.CountRecentLogs(ctx, 5); n != 3 {
		t.Fatalf("recent count %d", n)
	}

	for query, want := range map[string]int64{
		Stream(KindAccess, "host", "it-host") + ` client_ip:="8.8.8.8" | stats count() as n`:        1,
		Stream(KindHostMetric, "host", "it-host") + ` cpu_percent:=12.5 | stats count() as n`:       1,
		Stream(KindContainerMetric, "host", "it-host") + ` container_id:=c1 | stats count() as n`:   1,
		Stream(KindLog, "host", "it-host") + ` level:=ERROR stream:=stderr | stats count() as n`:    1,
		Stream(KindLog, "host", "it-host", "container_name", "traefik.1") + ` | stats count() as n`: 1,
		Stream(KindSelfTest, "host", "it-host") + ` | stats count() as n`:                           1,
	} {
		rows, err := w.Client.Query(ctx, query, time.Time{}, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 || Integer(rows[0]["n"]) != want {
			t.Errorf("%s -> %v, want %d", query, rows, want)
		}
	}
}
