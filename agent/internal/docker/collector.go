package docker

import (
	"bytes"
	"context"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/gvinsot/PulsarCD/agent/internal/gpu"
	"github.com/gvinsot/PulsarCD/agent/internal/hostinfo"
	"github.com/gvinsot/PulsarCD/agent/internal/logparse"
	"github.com/gvinsot/PulsarCD/agent/internal/victorialogs"
)

const (
	// StaleCyclesThreshold: after this many consecutive empty fetches for a
	// container, its position is dropped and the next fetch uses the tail.
	StaleCyclesThreshold = 20
	// StatsConcurrency bounds the parallel stats requests (small answers,
	// each waiting about a second for Docker's CPU sample).
	StatsConcurrency = 8
	// LogConcurrency bounds the parallel log fetches, which may each hold
	// MaxLogBytes plus their parsed entries in memory.
	LogConcurrency = 2
)

// GPU is the source of GPU usage (gpu.Collector in production).
type GPU interface {
	Host(ctx context.Context) gpu.Metrics
	Processes(ctx context.Context) map[int]*gpu.Process
}

// position is where a container's next log fetch resumes: after the first
// seen lines stamped at (all of them when seen is negative).
type position struct {
	at   time.Time
	seen int
}

// Collector collects this host's container logs and metrics.
type Collector struct {
	Docker   *Client
	Host     string
	GPU      GPU
	DiskPath string
	Now      func() time.Time

	mu          sync.Mutex
	positions   map[string]position // container short id -> lines already stored
	emptyCycles map[string]int
	cycle       int
}

// NewCollector returns a collector for this host.
func NewCollector(client *Client, host string, g GPU) *Collector {
	return &Collector{
		Docker: client, Host: host, GPU: g, DiskPath: "/", Now: time.Now,
		positions: map[string]position{}, emptyCycles: map[string]int{},
	}
}

// ResumeFrom starts each known container after its newest line already
// stored; every line stamped at that time counts as stored.
func (c *Collector) ResumeFrom(positions map[string]time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, newest := range positions {
		if _, ok := c.positions[id]; !ok {
			c.positions[id] = position{at: newest, seen: -1}
		}
	}
}

// Position returns the newest line stored for a container (zero when unknown).
func (c *Collector) Position(id string) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.positions[id].at
}

func running(containers []Container) []Container {
	out := make([]Container, 0, len(containers))
	for _, ct := range containers {
		if ct.Status == "running" {
			out = append(out, ct)
		}
	}
	return out
}

// forEach runs fn for every index, at most limit at a time.
func forEach(n, limit int, fn func(i int)) {
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			fn(i)
		}(i)
	}
	wg.Wait()
}

// ParseLogs decodes a complete log fetch of one container into entries.
func (c *Collector) ParseLogs(raw []byte, base logparse.Entry) []logparse.Entry {
	return c.parseLogs(raw, base, false)
}

// parseLogs decodes a log fetch; when truncated, the incomplete last line is
// dropped (an incomplete multiplexed frame is always dropped).
func (c *Collector) parseLogs(raw []byte, base logparse.Entry, truncated bool) []logparse.Entry {
	var entries []logparse.Entry
	add := func(text, stream string) {
		line := strings.TrimSpace(text)
		if line == "" {
			return
		}
		e := base
		e.Stream = stream
		if entry, ok := logparse.ParseLine(line, e, c.Now); ok {
			entries = append(entries, entry)
		}
	}
	frames, _ := logparse.SplitFrames(raw, false)
	if len(frames) > 0 {
		for _, f := range frames {
			stream := "stdout"
			if f.Stream == 2 {
				stream = "stderr"
			}
			add(logparse.ToText(f.Payload), stream)
		}
		return entries
	}
	// A container with a TTY writes a plain stream, one line per line.
	if truncated {
		if i := bytes.LastIndexByte(raw, '\n'); i >= 0 {
			raw = raw[:i+1]
		} else {
			raw = nil
		}
	}
	for _, line := range strings.Split(logparse.ToText(raw), "\n") {
		add(line, "stdout")
	}
	return entries
}

// fetchLogs fetches and parses the logs of one container, reporting whether
// the fetch was cut at the client's LogLimit.
func (c *Collector) fetchLogs(ctx context.Context, ct Container, opts LogOptions) ([]logparse.Entry, bool, error) {
	raw, truncated, err := c.Docker.ContainerLogs(ctx, ct.ID, opts)
	if err != nil {
		return nil, false, err
	}
	return c.parseLogs(raw, logparse.Entry{
		Host: c.Host, ContainerID: ct.ID, ContainerName: ct.Name,
		ComposeProject: ct.ComposeProject, ComposeService: ct.ComposeService,
	}, truncated), truncated, nil
}

// ContainerLogs fetches and parses the logs of one container.
func (c *Collector) ContainerLogs(ctx context.Context, ct Container, opts LogOptions) ([]logparse.Entry, error) {
	entries, _, err := c.fetchLogs(ctx, ct, opts)
	return entries, err
}

// LogBatch is the result of one log collection: the new lines and, for each
// container that sent some, the position to resume from once they are stored.
type LogBatch struct {
	Entries   []logparse.Entry
	positions map[string]position
}

// newLines drops the lines of a fetch already stored: Docker's since is
// inclusive, so a fetch from a position starts with the lines stamped at it.
func newLines(entries []logparse.Entry, from position) []logparse.Entry {
	if from.at.IsZero() {
		return entries
	}
	kept := entries[:0]
	skipped := 0
	for _, e := range entries {
		switch {
		case e.Timestamp.Before(from.at):
			continue
		case e.Timestamp.Equal(from.at) && (from.seen < 0 || skipped < from.seen):
			skipped++
			continue
		}
		kept = append(kept, e)
	}
	return kept
}

// advance returns the position after entries (not empty), fetched from from.
func advance(entries []logparse.Entry, from position) position {
	next := position{at: entries[0].Timestamp}
	for _, e := range entries {
		switch {
		case e.Timestamp.After(next.at):
			next = position{at: e.Timestamp, seen: 1}
		case e.Timestamp.Equal(next.at):
			next.seen++
		}
	}
	if next.at.Equal(from.at) {
		if from.seen < 0 {
			next.seen = -1
		} else {
			next.seen += from.seen
		}
	}
	return next
}

// CollectLogs returns the new log lines of all running containers. The
// positions only move once the batch is passed to Commit, after it is
// stored: a failed write leaves them in place and the same lines are fetched
// again on the next cycle.
//
// A fetch cut at the client's LogLimit keeps its complete lines; the next one
// resumes right after them, even inside a burst of lines sharing a timestamp.
func (c *Collector) CollectLogs(ctx context.Context, tail int) (LogBatch, error) {
	batch := LogBatch{positions: map[string]position{}}
	all, err := c.Docker.ListContainers(ctx)
	if err != nil {
		return batch, err
	}
	live := running(all)

	c.mu.Lock()
	c.cycle++
	cycle := c.cycle
	from := make([]position, len(live))
	for i, ct := range live {
		last, ok := c.positions[ct.ID]
		if ok && c.emptyCycles[ct.ID] >= StaleCyclesThreshold {
			slog.Warn("Resetting stale log timestamp", "container", ct.Name, "container_id", ct.ID,
				"stale_since", last.at.Format(time.RFC3339Nano), "empty_cycles", c.emptyCycles[ct.ID])
			delete(c.positions, ct.ID)
			c.emptyCycles[ct.ID] = 0
			last = position{}
		}
		from[i] = last
	}
	c.mu.Unlock()

	results := make([][]logparse.Entry, len(live))
	failed := make([]bool, len(live))
	stuck := make([]bool, len(live))
	forEach(len(live), LogConcurrency, func(i int) {
		opts := LogOptions{Since: from[i].at}
		if from[i].at.IsZero() {
			opts.Tail = tail
		}
		entries, truncated, err := c.fetchLogs(ctx, live[i], opts)
		if err != nil {
			slog.Error("Failed to get container logs", "container", live[i].ID, "error", err)
			failed[i] = true
			return
		}
		entries = newLines(entries, from[i])
		if truncated {
			if len(entries) == 0 && !from[i].at.IsZero() {
				// More than LogLimit bytes of lines share the position's
				// timestamp: the fetch cannot get past them.
				stuck[i] = true
			} else {
				slog.Warn("Log fetch truncated; the rest is read on the next cycle",
					"container", live[i].Name, "container_id", live[i].ID, "lines", len(entries))
			}
		}
		results[i] = entries
	})

	c.mu.Lock()
	defer c.mu.Unlock()
	withLogs := 0
	for i, ct := range live {
		entries := results[i]
		if stuck[i] {
			skip := position{at: from[i].at.Add(time.Nanosecond)}
			slog.Error("Log lines sharing one timestamp exceed the fetch limit; skipping the rest of them",
				"container", ct.Name, "container_id", ct.ID, "timestamp", from[i].at.Format(time.RFC3339Nano))
			c.positions[ct.ID] = skip
			continue
		}
		if len(entries) == 0 {
			if !failed[i] {
				c.emptyCycles[ct.ID]++
			}
			continue
		}
		batch.Entries = append(batch.Entries, entries...)
		batch.positions[ct.ID] = advance(entries, from[i])
		c.emptyCycles[ct.ID] = 0
		withLogs++
	}

	if cycle%10 == 0 {
		slog.Warn("[diagnostic] Log collection status", "cycle", cycle, "running_containers", len(live),
			"containers_with_logs", withLogs, "total_logs", len(batch.Entries), "tracked_containers", len(c.positions))
	}

	// Forget containers that are gone.
	alive := make(map[string]bool, len(live))
	for _, ct := range live {
		alive[ct.ID] = true
	}
	for id := range c.positions {
		if !alive[id] {
			delete(c.positions, id)
		}
	}
	for id := range c.emptyCycles {
		if !alive[id] {
			delete(c.emptyCycles, id)
		}
	}
	return batch, nil
}

// Commit moves the positions past a batch once its lines are stored. A
// position never moves backwards.
func (c *Collector) Commit(batch LogBatch) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, next := range batch.positions {
		cur, ok := c.positions[id]
		if !ok || next.at.After(cur.at) || (next.at.Equal(cur.at) && cur.seen >= 0 && (next.seen < 0 || next.seen > cur.seen)) {
			c.positions[id] = next
		}
	}
}

func round(v float64, digits int) float64 {
	p := math.Pow(10, float64(digits))
	return math.Round(v*p) / p
}

// ContainerStats is one container's resource sample.
type ContainerStats struct {
	ContainerID     string
	ContainerName   string
	CPUPercent      float64
	MemoryUsageMB   float64
	MemoryLimitMB   float64
	MemoryPercent   float64
	NetworkRxBytes  float64
	NetworkTxBytes  float64
	BlockReadBytes  float64
	BlockWriteBytes float64
	GPUMemoryUsedMB *float64
	GPUPercent      *float64
}

// ComputeStats derives the usage figures of a raw Docker stats sample.
func ComputeStats(id, name string, s *RawStats) ContainerStats {
	numCPUs := s.CPUStats.OnlineCPUs
	if numCPUs == 0 {
		numCPUs = len(s.CPUStats.CPUUsage.PercpuUsage)
	}
	if numCPUs == 0 {
		numCPUs = 1
	}
	cpuDelta := s.CPUStats.CPUUsage.TotalUsage - s.PreCPUStats.CPUUsage.TotalUsage
	cpuPercent := 0.0
	if s.CPUStats.SystemCPUUsage != nil && s.PreCPUStats.SystemCPUUsage != nil {
		systemDelta := *s.CPUStats.SystemCPUUsage - *s.PreCPUStats.SystemCPUUsage
		if systemDelta > 0 && cpuDelta > 0 {
			cpuPercent = cpuDelta / systemDelta * float64(numCPUs) * 100
		}
	} else if cpuDelta > 0 {
		// No system counter (some cgroup v2 hosts): nanoseconds over ~1 s.
		cpuPercent = math.Min(cpuDelta/1e9*100/float64(numCPUs), 100*float64(numCPUs))
	}

	const mib = 1024 * 1024
	usage := s.MemoryStats.Usage / mib
	limit := s.MemoryStats.Limit / mib
	if limit > 1e12 { // no limit reported as a huge value
		if usage > 0 {
			limit = usage * 2
		} else {
			limit = 1024
		}
	}
	memPercent := 0.0
	if limit > 0 {
		memPercent = usage / limit * 100
	}

	var rx, tx, read, write float64
	for _, n := range s.Networks {
		rx += n.RxBytes
		tx += n.TxBytes
	}
	for _, b := range s.BlkioStats.IOServiceBytesRecursive {
		switch strings.ToLower(b.Op) {
		case "read":
			read += b.Value
		case "write":
			write += b.Value
		}
	}
	return ContainerStats{
		ContainerID: id, ContainerName: name,
		CPUPercent: round(cpuPercent, 2), MemoryUsageMB: round(usage, 2), MemoryLimitMB: round(limit, 2),
		MemoryPercent: round(memPercent, 2), NetworkRxBytes: rx, NetworkTxBytes: tx,
		BlockReadBytes: read, BlockWriteBytes: write,
	}
}

// Row returns the metric fields of a container sample.
func (s ContainerStats) Row(host string) victorialogs.Row {
	row := victorialogs.Row{
		"container_id": s.ContainerID, "container_name": s.ContainerName, "host": host,
		"cpu_percent": s.CPUPercent, "memory_usage_mb": s.MemoryUsageMB, "memory_limit_mb": s.MemoryLimitMB,
		"memory_percent":   s.MemoryPercent,
		"network_rx_bytes": int64(s.NetworkRxBytes), "network_tx_bytes": int64(s.NetworkTxBytes),
		"block_read_bytes": int64(s.BlockReadBytes), "block_write_bytes": int64(s.BlockWriteBytes),
	}
	if s.GPUMemoryUsedMB != nil {
		row["gpu_memory_used_mb"] = *s.GPUMemoryUsedMB
	}
	if s.GPUPercent != nil {
		row["gpu_percent"] = *s.GPUPercent
	}
	return row
}

// HostMetrics is the host sample.
type HostMetrics struct {
	CPUPercent    float64
	MemoryTotalMB float64
	MemoryUsedMB  float64
	MemoryPercent float64
	Disk          hostinfo.Disk
	GPU           gpu.Metrics
}

// Row returns the metric fields of the host sample (unknown GPU values dropped).
func (h HostMetrics) Row(host string) victorialogs.Row {
	return victorialogs.Row{
		"host": host, "cpu_percent": h.CPUPercent, "memory_total_mb": h.MemoryTotalMB,
		"memory_used_mb": h.MemoryUsedMB, "memory_percent": h.MemoryPercent,
		"disk_total_gb": h.Disk.TotalGB, "disk_used_gb": h.Disk.UsedGB, "disk_percent": h.Disk.Percent,
		"gpu_percent": h.GPU.Percent, "gpu_memory_used_mb": h.GPU.MemoryUsedMB,
		"gpu_memory_total_mb": h.GPU.MemoryTotalMB,
	}
}

func ptr(v float64) *float64 { return &v }

// CollectStats returns the host sample and every running container's sample.
// Each source is collected independently: a failing one leaves its figures at
// zero (or unknown) without losing the others.
//
// Host CPU and used memory are the sums over the running containers.
func (c *Collector) CollectStats(ctx context.Context) (HostMetrics, []ContainerStats) {
	var host HostMetrics

	var gpuProcs map[int]*gpu.Process
	if c.GPU != nil {
		host.GPU = c.GPU.Host(ctx)
		gpuProcs = c.GPU.Processes(ctx)
	}

	if disk, err := hostinfo.DiskUsage(c.DiskPath); err != nil {
		slog.Warn("Failed to collect disk metrics", "error", err)
	} else {
		host.Disk = disk
	}

	var stats []ContainerStats
	containers, err := c.Docker.ListContainers(ctx)
	if err != nil {
		slog.Error("Failed to list containers for stats", "error", err)
	} else {
		live := running(containers)
		results := make([]*ContainerStats, len(live))
		forEach(len(live), StatsConcurrency, func(i int) {
			ct := live[i]
			raw, err := c.Docker.ContainerStats(ctx, ct.ID)
			if err != nil {
				slog.Warn("Failed to collect stats for container", "container", ct.Name, "error", err)
				return
			}
			s := ComputeStats(ct.ID, ct.Name, raw)
			if len(gpuProcs) > 0 {
				c.addGPU(ctx, &s, gpuProcs)
			}
			results[i] = &s
		})
		for _, s := range results {
			if s != nil {
				stats = append(stats, *s)
				host.CPUPercent += s.CPUPercent
				host.MemoryUsedMB += s.MemoryUsageMB
			}
		}
	}

	if total, err := c.Docker.MemTotal(ctx); err != nil {
		slog.Warn("Failed to collect Docker host info", "error", err)
	} else {
		host.MemoryTotalMB = total / (1024 * 1024)
	}
	if host.MemoryTotalMB > 0 {
		host.MemoryPercent = host.MemoryUsedMB / host.MemoryTotalMB * 100
	}
	host.CPUPercent = round(host.CPUPercent, 2)
	host.MemoryTotalMB = round(host.MemoryTotalMB, 2)
	host.MemoryUsedMB = round(host.MemoryUsedMB, 2)
	host.MemoryPercent = round(host.MemoryPercent, 2)
	return host, stats
}

// addGPU attributes GPU processes to a container through its host PIDs.
func (c *Collector) addGPU(ctx context.Context, s *ContainerStats, procs map[int]*gpu.Process) {
	pids, err := c.Docker.ContainerPIDs(ctx, s.ContainerID)
	if err != nil {
		slog.Debug("Failed to get GPU for container", "container", s.ContainerName, "error", err)
		return
	}
	var mem float64
	var sm []float64
	for _, pid := range pids {
		if p, ok := procs[pid]; ok {
			mem += p.MemoryUsedMB
			if p.SMPercent != nil {
				sm = append(sm, *p.SMPercent)
			}
		}
	}
	if mem > 0 {
		s.GPUMemoryUsedMB = ptr(round(mem, 1))
	}
	if len(sm) > 0 {
		var sum float64
		for _, v := range sm {
			sum += v
		}
		s.GPUPercent = ptr(round(sum/float64(len(sm)), 1))
	}
}
