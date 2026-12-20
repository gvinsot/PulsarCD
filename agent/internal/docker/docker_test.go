package docker

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/gpu"
	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
)

var ctx = context.Background()

func container(id, name, state string, labels map[string]string) map[string]any {
	return map[string]any{"Id": id + "0123456789abcdef", "Names": []string{"/" + name}, "Image": "img", "State": state, "Labels": labels}
}

func newCollector(t *testing.T, f *FakeEngine) *Collector {
	t.Helper()
	client, err := NewClient(f.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	c := NewCollector(client, "server-a", nil)
	c.Now = func() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }
	return c
}

// collect runs one log cycle whose lines are stored successfully.
func collect(t *testing.T, c *Collector, tail int) []logparse.Entry {
	t.Helper()
	batch, err := c.CollectLogs(ctx, tail)
	if err != nil {
		t.Fatal(err)
	}
	c.Commit(batch)
	return batch.Entries
}

func TestNewClientURLs(t *testing.T) {
	for raw, base := range map[string]string{
		"unix:///var/run/docker.sock": "http://docker",
		"tcp://10.0.0.1:2375":         "http://10.0.0.1:2375",
		"http://127.0.0.1:2375/":      "http://127.0.0.1:2375",
	} {
		c, err := NewClient(raw)
		if err != nil || c.BaseURL != base {
			t.Errorf("NewClient(%q) = %v, %v", raw, c, err)
		}
	}
	if _, err := NewClient("ftp://x"); err == nil {
		t.Error("unsupported scheme accepted")
	}
}

func TestListContainersLabels(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{
		container("aaaaaaaaaaaa", "pulsarcd_nginx.1.x", "running", map[string]string{
			"com.docker.stack.namespace": "pulsarcd", "com.docker.swarm.service.name": "pulsarcd_nginx"}),
		container("bbbbbbbbbbbb", "app-web-1", "Exited", map[string]string{
			"com.docker.compose.project": "app", "com.docker.compose.service": "web"}),
		container("cccccccccccc", "plain", "running", nil),
	}
	cs, err := newCollector(t, f).Docker.ListContainers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cs[0].ID != "aaaaaaaaaaaa" || cs[0].Name != "pulsarcd_nginx.1.x" || cs[0].ComposeProject != "pulsarcd" ||
		cs[0].ComposeService != "nginx" {
		t.Errorf("swarm container %+v", cs[0])
	}
	if cs[1].Status != "exited" || cs[1].ComposeProject != "app" || cs[1].ComposeService != "web" {
		t.Errorf("compose container %+v", cs[1])
	}
	if cs[2].ComposeProject != "" || cs[2].ComposeService != "" {
		t.Errorf("plain container %+v", cs[2])
	}
}

func TestCollectLogsResumesWithoutDuplicates(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{
		container("aaaaaaaaaaaa", "web", "running", map[string]string{"com.docker.compose.project": "p"}),
		container("bbbbbbbbbbbb", "stopped", "exited", nil),
	}
	f.Logs["aaaaaaaaaaaa"] = append(
		frame(1, "2026-01-01T00:00:01.100000000Z INFO first\n"),
		frame(2, "2026-01-01T00:00:01.200000000Z \x1b[31mERROR\x1b[0m second\n")...)
	c := newCollector(t, f)

	entries := collect(t, c, 500)
	if len(entries) != 2 || entries[1].Stream != "stderr" || entries[1].Level != "ERROR" ||
		entries[1].Message != "ERROR second" || entries[0].ComposeProject != "p" || entries[0].Host != "server-a" {
		t.Fatalf("entries %+v", entries)
	}
	if reqs := f.requests(); !strings.Contains(strings.Join(reqs, "\n"), "logs?timestamps=true&stdout=true&stderr=true&tail=500") {
		t.Fatalf("first fetch must use the tail: %v", reqs)
	}

	// Docker's since is inclusive: the line at the position comes back and
	// only the new line is kept.
	f.mu.Lock()
	f.Logs["aaaaaaaaaaaa"] = append(f.Logs["aaaaaaaaaaaa"], frame(1, "2026-01-01T00:00:01.300000000Z third\n")...)
	f.mu.Unlock()
	entries = collect(t, c, 500)
	if len(entries) != 1 || entries[0].Message != "third" {
		t.Fatalf("entries %+v", entries)
	}
	reqs := f.requests()
	if last := reqs[len(reqs)-1]; !strings.HasSuffix(last, "&since=1767225601.200000000") {
		t.Fatalf("resume must use since: %s", last)
	}
}

func TestResumeFromAndStaleReset(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{container("aaaaaaaaaaaa", "web", "running", nil)}
	f.Logs["aaaaaaaaaaaa"] = frame(1, "2026-01-01T00:00:01.100000000Z old\n")
	c := newCollector(t, f)
	c.ResumeFrom(map[string]time.Time{"aaaaaaaaaaaa": time.Date(2026, 1, 1, 0, 0, 1, 100000000, time.UTC)})

	for i := 0; i < StaleCyclesThreshold; i++ {
		if entries := collect(t, c, 10); len(entries) != 0 {
			t.Fatalf("cycle %d re-sent %+v", i, entries)
		}
	}
	// The position is now stale: the tail is read again.
	entries := collect(t, c, 10)
	if len(entries) != 1 {
		t.Fatalf("entries %+v", entries)
	}
	reqs := f.requests()
	if last := reqs[len(reqs)-1]; !strings.HasSuffix(last, "&tail=10") {
		t.Fatalf("stale reset must use the tail: %s", last)
	}
}

func TestPositionsOfRemovedContainersAreForgotten(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{container("aaaaaaaaaaaa", "web", "running", nil)}
	f.Logs["aaaaaaaaaaaa"] = frame(1, "2026-01-01T00:00:01Z x\n")
	c := newCollector(t, f)
	collect(t, c, 10)
	if c.Position("aaaaaaaaaaaa").IsZero() {
		t.Fatal("position not recorded")
	}
	f.mu.Lock()
	f.Containers = nil
	f.mu.Unlock()
	collect(t, c, 10)
	if !c.Position("aaaaaaaaaaaa").IsZero() {
		t.Fatal("position of a removed container kept")
	}
}

func TestParseLogsTTYAndNoise(t *testing.T) {
	c := NewCollector(nil, "h", nil)
	entries := c.ParseLogs([]byte("2026-01-01T00:00:01Z tty one\r\n2026-01-01T00:00:02Z tty two\n"), logparse.Entry{})
	if len(entries) != 2 || entries[0].Message != "tty one" || entries[1].Stream != "stdout" {
		t.Fatalf("entries %+v", entries)
	}
	noise := frame(1, `2026-01-01T00:00:01Z failed to parse CPU allowed micro secs: parsing "max"`)
	if entries := c.ParseLogs(noise, logparse.Entry{}); len(entries) != 0 {
		t.Fatalf("noise kept: %+v", entries)
	}
}

const statsJSON = `{
 "cpu_stats": {"cpu_usage": {"total_usage": 400000000}, "system_cpu_usage": 20000000000, "online_cpus": 4},
 "precpu_stats": {"cpu_usage": {"total_usage": 200000000}, "system_cpu_usage": 18000000000},
 "memory_stats": {"usage": 104857600, "limit": 1073741824},
 "networks": {"eth0": {"rx_bytes": 100, "tx_bytes": 200}, "eth1": {"rx_bytes": 1, "tx_bytes": 2}},
 "blkio_stats": {"io_service_bytes_recursive": [{"op": "Read", "value": 10}, {"op": "write", "value": 5}, {"op": "Read", "value": 1}]}
}`

func TestComputeStats(t *testing.T) {
	f := newFakeEngine(t)
	f.Stats["aaaaaaaaaaaa"] = statsJSON
	c := newCollector(t, f)
	raw, err := c.Docker.ContainerStats(ctx, "aaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	s := ComputeStats("aaaaaaaaaaaa", "web", raw)
	// 0.2e9 / 2e9 * 4 CPUs * 100
	if s.CPUPercent != 40 || s.MemoryUsageMB != 100 || s.MemoryLimitMB != 1024 || s.MemoryPercent != 9.77 {
		t.Fatalf("stats %+v", s)
	}
	if s.NetworkRxBytes != 101 || s.NetworkTxBytes != 202 || s.BlockReadBytes != 11 || s.BlockWriteBytes != 5 {
		t.Fatalf("io %+v", s)
	}

	// No system counter, no limit.
	var noSystem RawStats
	noSystem.CPUStats.CPUUsage.TotalUsage = 1.5e9
	noSystem.PreCPUStats.CPUUsage.TotalUsage = 0.5e9
	noSystem.CPUStats.CPUUsage.PercpuUsage = []float64{1, 1}
	noSystem.MemoryStats.Usage = 10 * 1024 * 1024
	noSystem.MemoryStats.Limit = math.MaxInt64
	s = ComputeStats("x", "x", &noSystem)
	if s.CPUPercent != 50 || s.MemoryLimitMB != 20 || s.MemoryPercent != 50 {
		t.Fatalf("stats %+v", s)
	}
}

type fakeGPU struct{}

func (fakeGPU) Host(context.Context) gpu.Metrics {
	v := 33.0
	return gpu.Metrics{Percent: &v}
}

func (fakeGPU) Processes(context.Context) map[int]*gpu.Process {
	sm := 20.0
	return map[int]*gpu.Process{4242: {PID: 4242, MemoryUsedMB: 300, SMPercent: &sm}}
}

func TestCollectStats(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{
		container("aaaaaaaaaaaa", "web", "running", nil),
		container("bbbbbbbbbbbb", "broken", "running", nil),
		container("cccccccccccc", "gpu", "running", nil),
		container("dddddddddddd", "down", "exited", nil),
	}
	f.Stats["aaaaaaaaaaaa"] = statsJSON
	f.Stats["cccccccccccc"] = statsJSON
	f.Top["cccccccccccc"] = `{"Titles":["UID","PID","CMD"],"Processes":[["root","4242","python"],["root","x","bad"]]}`
	f.Top["aaaaaaaaaaaa"] = `{"Titles":["UID","PID","CMD"],"Processes":[["root","1","nginx"]]}`
	c := newCollector(t, f)
	c.GPU = fakeGPU{}

	host, stats := c.CollectStats(ctx)
	if len(stats) != 2 || stats[0].ContainerName != "web" || stats[1].ContainerName != "gpu" {
		t.Fatalf("stats %+v", stats)
	}
	if stats[0].GPUMemoryUsedMB != nil || stats[1].GPUMemoryUsedMB == nil || *stats[1].GPUMemoryUsedMB != 300 ||
		*stats[1].GPUPercent != 20 {
		t.Fatalf("GPU attribution %+v / %+v", stats[0], stats[1])
	}
	if host.CPUPercent != 80 || host.MemoryUsedMB != 200 || host.MemoryTotalMB != 8192 || host.MemoryPercent != 2.44 {
		t.Fatalf("host %+v", host)
	}
	if *host.GPU.Percent != 33 || host.Disk.TotalGB <= 0 {
		t.Fatalf("host %+v", host)
	}
	row := host.Row("server-a")
	if row["gpu_percent"] == nil || row["disk_total_gb"] == nil {
		t.Fatalf("row %v", row)
	}
	crow := stats[1].Row("server-a")
	if crow["gpu_memory_used_mb"] != 300.0 || crow["network_rx_bytes"] != int64(101) {
		t.Fatalf("container row %v", crow)
	}
}

func TestContainerActionsAndExec(t *testing.T) {
	f := newFakeEngine(t)
	c := newCollector(t, f).Docker

	if err := c.ContainerAction(ctx, "web", "restart"); err != nil {
		t.Fatal(err)
	}
	if err := c.ContainerAction(ctx, "web", "remove"); err != nil {
		t.Fatal(err)
	}
	if err := c.ContainerAction(ctx, "started", "start"); err == nil || !strings.Contains(err.Error(), "304") {
		t.Fatalf("err %v", err)
	}
	// A container id cannot reach another endpoint.
	c.ContainerAction(ctx, "../../info?x=", "stop")
	reqs := f.requests()
	if reqs[0] != "POST /containers/web/restart" || reqs[1] != "DELETE /containers/web?force=true" ||
		!strings.HasPrefix(reqs[3], "POST /containers/..%2F..%2Finfo%3Fx=/stop") {
		t.Fatalf("requests %v", reqs)
	}

	f.ExecOutput = append(frame(1, "PATH=/bin\n"), frame(2, "HOME=/root\n")...)
	out, err := c.Exec(ctx, "web", []string{"printenv"})
	if err != nil || out != "PATH=/bin\nHOME=/root" {
		t.Fatalf("out=%q err=%v", out, err)
	}
	if _, err := c.Exec(ctx, "missing", []string{"id"}); err == nil || !strings.Contains(err.Error(), "No such container") {
		t.Fatalf("err %v", err)
	}
}

func TestParseExecOutput(t *testing.T) {
	if got := ParseExecOutput([]byte("plain tty output\n")); got != "plain tty output" {
		t.Fatalf("got %q", got)
	}
	raw := append(frame(1, "a"), []byte("tail")...)
	if got := ParseExecOutput(raw); got != "atail" {
		t.Fatalf("got %q", got)
	}
}

func TestUncommittedBatchIsFetchedAgain(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{container("aaaaaaaaaaaa", "web", "running", nil)}
	f.Logs["aaaaaaaaaaaa"] = frame(1, "2026-01-01T00:00:01.100000000Z one\n")
	c := newCollector(t, f)

	// The batch is not committed (failed write): the position does not move
	// and the same line comes back.
	batch, err := c.CollectLogs(ctx, 10)
	if err != nil || len(batch.Entries) != 1 {
		t.Fatalf("batch %+v, %v", batch, err)
	}
	if !c.Position("aaaaaaaaaaaa").IsZero() {
		t.Fatal("position moved before the batch was stored")
	}
	if entries := collect(t, c, 10); len(entries) != 1 || entries[0].Message != "one" {
		t.Fatalf("line lost after a failed write: %+v", entries)
	}
	if entries := collect(t, c, 10); len(entries) != 0 {
		t.Fatalf("stored line sent again: %+v", entries)
	}

	// Commit never moves a position backwards.
	c.Commit(LogBatch{positions: map[string]position{"aaaaaaaaaaaa": {at: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC), seen: 1}}})
	if got := c.Position("aaaaaaaaaaaa"); !got.Equal(time.Date(2026, 1, 1, 0, 0, 1, 100000000, time.UTC)) {
		t.Fatalf("position %v", got)
	}
}

func TestTruncatedFetchesLoseNothing(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{container("aaaaaaaaaaaa", "web", "running", nil)}
	// Bursts of lines sharing one timestamp, so that cuts fall inside them.
	var want []string
	var logs []byte
	for i := 0; i < 60; i++ {
		stamp := time.Date(2026, 1, 1, 0, 0, 1+i/4, (i/4)*1000, time.UTC).Format(time.RFC3339Nano)
		msg := "line-" + strings.Repeat("x", i%7) + "-" + string(rune('A'+i%26)) + "-" + time.Duration(i).String()
		want = append(want, msg)
		logs = append(logs, frame(byte(1+i%2), stamp+" "+msg+"\n")...)
	}
	f.Logs["aaaaaaaaaaaa"] = logs
	c := newCollector(t, f)
	c.Docker.LogLimit = 300 // a few lines per fetch

	seen := map[string]int{}
	var got []string
	for cycle := 0; cycle < 100; cycle++ {
		entries := collect(t, c, 0)
		for _, e := range entries {
			seen[e.Message]++
			got = append(got, e.Message)
		}
		if len(entries) == 0 {
			break
		}
	}
	if len(got) != len(want) {
		t.Fatalf("got %d lines, want %d: %v", len(got), len(want), got)
	}
	for i, msg := range want {
		if seen[msg] != 1 || got[i] != msg {
			t.Fatalf("line %d %q seen %d times (got %q)", i, msg, seen[msg], got[i])
		}
	}
}

func TestTruncatedSingleTimestampProgresses(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{container("aaaaaaaaaaaa", "web", "running", nil)}
	var logs []byte
	for i := 0; i < 20; i++ {
		logs = append(logs, frame(1, "2026-01-01T00:00:01Z same\n")...)
	}
	logs = append(logs, frame(1, "2026-01-01T00:00:02Z later\n")...)
	f.Logs["aaaaaaaaaaaa"] = logs
	c := newCollector(t, f)
	c.Docker.LogLimit = 100

	if entries := collect(t, c, 0); len(entries) == 0 {
		t.Fatal("a fetch holding a single timestamp must still progress")
	}
	var last []logparse.Entry
	for i := 0; i < 5 && len(last) == 0; i++ {
		last = collect(t, c, 0)
	}
	if len(last) != 1 || last[0].Message != "later" {
		t.Fatalf("entries %+v", last)
	}
}

func TestTruncatedTTYDropsPartialLine(t *testing.T) {
	c := &Collector{Now: time.Now}
	raw := []byte("2026-01-01T00:00:01Z one\n2026-01-01T00:00:02Z two\n2026-01-01T00:00:03Z thr")
	if entries := c.parseLogs(raw, logparse.Entry{}, true); len(entries) != 2 || entries[1].Message != "two" {
		t.Fatalf("entries %+v", entries)
	}
	if entries := c.parseLogs(raw, logparse.Entry{}, false); len(entries) != 3 {
		t.Fatalf("complete stream: entries %+v", entries)
	}
	if entries := c.parseLogs([]byte("2026-01-01T00:00:01Z partial"), logparse.Entry{}, true); len(entries) != 0 {
		t.Fatalf("partial only: entries %+v", entries)
	}
}

func TestContainerLogsReportsTruncation(t *testing.T) {
	f := newFakeEngine(t)
	f.Logs["aaaaaaaaaaaa"] = []byte("0123456789")
	c := newCollector(t, f)
	for limit, want := range map[int64]bool{9: true, 10: false, 11: false} {
		c.Docker.LogLimit = limit
		data, truncated, err := c.Docker.ContainerLogs(ctx, "aaaaaaaaaaaa", LogOptions{})
		if err != nil || truncated != want || int64(len(data)) > limit {
			t.Fatalf("limit %d: %q truncated=%v err=%v", limit, data, truncated, err)
		}
	}
}

func TestOversizedBurstAtPositionIsSkipped(t *testing.T) {
	f := newFakeEngine(t)
	f.Containers = []map[string]any{container("aaaaaaaaaaaa", "web", "running", nil)}
	var logs []byte
	for i := 0; i < 20; i++ {
		logs = append(logs, frame(1, "2026-01-01T00:00:01Z same\n")...)
	}
	logs = append(logs, frame(1, "2026-01-01T00:00:02Z later\n")...)
	f.Logs["aaaaaaaaaaaa"] = logs
	c := newCollector(t, f)
	c.Docker.LogLimit = 100
	// After a restart every line at the stored timestamp counts as sent, and
	// they exceed one fetch: the collector must not stay blocked on them.
	c.ResumeFrom(map[string]time.Time{"aaaaaaaaaaaa": time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)})
	var entries []logparse.Entry
	for i := 0; i < 3 && len(entries) == 0; i++ {
		entries = collect(t, c, 0)
	}
	if len(entries) != 1 || entries[0].Message != "later" {
		t.Fatalf("entries %+v", entries)
	}
}
