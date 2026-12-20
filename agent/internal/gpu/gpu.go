// Package gpu reads GPU usage from nvidia-smi (NVIDIA) or rocm-smi (AMD).
//
// The CSV parsers mirror shared/gpu_utils.py, which the backend still uses.
package gpu

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

// CommandTimeout bounds every GPU tool invocation.
const CommandTimeout = 5 * time.Second

// Metrics is a host GPU sample. Nil pointers mean "unknown".
type Metrics struct {
	Percent       *float64
	MemoryUsedMB  *float64
	MemoryTotalMB *float64
}

// Process is one GPU process's usage, keyed by host PID.
type Process struct {
	PID          int
	MemoryUsedMB float64
	SMPercent    *float64
}

// Runner executes a command and returns its stdout, stderr and exit code.
// err is non-nil when the command could not run at all (not found, timeout).
type Runner func(ctx context.Context, name string, args ...string) (stdout, stderr string, code int, err error)

// ErrNotFound is returned by a Runner when the binary does not exist.
var ErrNotFound = errors.New("command not found")

// ExecRunner runs commands on the host with os/exec.
func ExecRunner(ctx context.Context, name string, args ...string) (string, string, int, error) {
	if _, err := exec.LookPath(name); err != nil {
		return "", "", -1, ErrNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, CommandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if ctx.Err() == context.DeadlineExceeded {
		return stdout.String(), stderr.String(), -1, fmt.Errorf("%s timed out after %s", name, CommandTimeout)
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return stdout.String(), stderr.String(), exitErr.ExitCode(), nil
	}
	if err != nil {
		if errors.Is(err, exec.ErrNotFound) {
			return "", "", -1, ErrNotFound
		}
		return stdout.String(), stderr.String(), -1, err
	}
	return stdout.String(), stderr.String(), 0, nil
}

func ptr(v float64) *float64 { return &v }

// ParseRocmSmiCSV parses `rocm-smi --showuse --showmeminfo vram --csv`:
//
//	device,GPU use (%),VRAM Total Memory (B),VRAM Total Used Memory (B)
//	card0,0,1073741824,81498112
func ParseRocmSmiCSV(stdout string) (Metrics, bool) {
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		lower := strings.ToLower(line)
		if strings.Contains(lower, "device") || strings.Contains(lower, "gpu use") || strings.TrimSpace(line) == "" {
			continue
		}
		if !strings.HasPrefix(lower, "card") {
			continue
		}
		parts := strings.Split(line, ",")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		if len(parts) < 4 {
			slog.Warn("rocm-smi CSV line has fewer than 4 columns", "line", line, "parts_count", len(parts))
			continue
		}
		use, err1 := strconv.ParseFloat(strings.TrimSpace(strings.ReplaceAll(parts[1], "%", "")), 64)
		total, err2 := strconv.ParseFloat(parts[2], 64)
		used, err3 := strconv.ParseFloat(parts[3], 64)
		if err := errors.Join(err1, err2, err3); err != nil {
			slog.Warn("Failed to parse rocm-smi CSV line", "line", line, "error", err)
			continue
		}
		return Metrics{Percent: ptr(use), MemoryUsedMB: ptr(used / (1024 * 1024)), MemoryTotalMB: ptr(total / (1024 * 1024))}, true
	}
	return Metrics{}, false
}

// ParseNvidiaSmiCSV parses `nvidia-smi --query-gpu=utilization.gpu,memory.used,
// memory.total --format=csv,noheader,nounits`. Several GPUs give the average
// utilization and the summed memory; [N/A] lines are skipped.
func ParseNvidiaSmiCSV(stdout string) (Metrics, bool) {
	var utils []float64
	var usedSum, totalSum float64
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.Split(line, ", ")
		if len(parts) < 3 {
			slog.Warn("nvidia-smi line has fewer than 3 values", "line", line, "parts_count", len(parts))
			continue
		}
		if strings.Contains(strings.Join(parts[:3], ","), "[N/A]") {
			continue
		}
		u, err1 := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
		used, err2 := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
		total, err3 := strconv.ParseFloat(strings.TrimSpace(parts[2]), 64)
		if err := errors.Join(err1, err2, err3); err != nil {
			slog.Warn("Failed to parse nvidia-smi line", "line", line, "error", err)
			continue
		}
		utils = append(utils, u)
		usedSum += used
		totalSum += total
	}
	if len(utils) == 0 {
		return Metrics{}, false
	}
	var sum float64
	for _, u := range utils {
		sum += u
	}
	return Metrics{Percent: ptr(sum / float64(len(utils))), MemoryUsedMB: ptr(usedSum), MemoryTotalMB: ptr(totalSum)}, true
}

// HasNvidiaNAValues reports whether nvidia-smi printed [N/A] values.
func HasNvidiaNAValues(stdout string) bool {
	return strings.Contains(stdout, "[N/A]")
}

// Collector queries the GPU tools, logging a missing tool only once.
type Collector struct {
	Run Runner

	mu            sync.Mutex
	warningLogged bool
}

// NewCollector returns a Collector running host commands.
func NewCollector() *Collector { return &Collector{Run: ExecRunner} }

func (c *Collector) setWarned(v bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.warningLogged
	c.warningLogged = v
	return old
}

// Host returns host GPU usage, trying NVIDIA first (rocm-smi can report false
// positives on NVIDIA machines when /sys or /dev/dri are mounted).
func (c *Collector) Host(ctx context.Context) Metrics {
	toolFound := false
	var nvidiaErr, rocmErr string

	stdout, stderr, code, err := c.Run(ctx, "nvidia-smi",
		"--query-gpu=utilization.gpu,memory.used,memory.total", "--format=csv,noheader,nounits")
	switch {
	case errors.Is(err, ErrNotFound):
		slog.Debug("nvidia-smi not available, trying rocm-smi")
	case err != nil:
		nvidiaErr = err.Error()
		toolFound = true
		slog.Warn("nvidia-smi failed", "error", err)
	default:
		toolFound = true
		if code == 0 && strings.TrimSpace(stdout) != "" {
			if m, ok := ParseNvidiaSmiCSV(stdout); ok {
				c.setWarned(false)
				return m
			}
			if !HasNvidiaNAValues(stdout) {
				nvidiaErr = "parsing failed - stdout: " + head(stdout, 200)
			}
		} else if code != 0 {
			nvidiaErr = fmt.Sprintf("command failed with code %d", code)
			slog.Debug("nvidia-smi command failed", "returncode", code, "stderr", head(stderr, 200))
		}
	}

	stdout, stderr, code, err = c.Run(ctx, "rocm-smi", "--showuse", "--showmeminfo", "vram", "--csv")
	switch {
	case errors.Is(err, ErrNotFound):
		if !toolFound && !c.setWarned(true) {
			slog.Info("No GPU monitoring tools found (nvidia-smi / rocm-smi not available)")
		}
	case err != nil:
		toolFound = true
		rocmErr = err.Error()
		slog.Warn("rocm-smi failed", "error", err)
	default:
		toolFound = true
		if code == 0 && strings.TrimSpace(stdout) != "" {
			if m, ok := ParseRocmSmiCSV(stdout); ok {
				c.setWarned(false)
				return m
			}
			rocmErr = "parsing failed - stdout: " + head(stdout, 300)
		} else if code != 0 {
			rocmErr = fmt.Sprintf("command failed with code %d", code)
			slog.Debug("rocm-smi command failed", "returncode", code, "stderr", head(stderr, 200))
		}
	}

	if toolFound && (nvidiaErr != "" || rocmErr != "") && !c.setWarned(true) {
		slog.Warn("GPU tools found but failed to collect metrics", "nvidia_error", nvidiaErr, "rocm_error", rocmErr)
	}
	return Metrics{}
}

// Processes returns per-process GPU usage from nvidia-smi (empty without it).
func (c *Collector) Processes(ctx context.Context) map[int]*Process {
	stdout, _, code, err := c.Run(ctx, "nvidia-smi", "--query-compute-apps=pid,used_gpu_memory",
		"--format=csv,noheader,nounits")
	if err != nil || code != 0 {
		return nil
	}
	procs := map[int]*Process{}
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		parts := strings.Split(line, ",")
		if len(parts) < 2 {
			continue
		}
		pid, err1 := strconv.Atoi(strings.TrimSpace(parts[0]))
		mem, err2 := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
		if err1 != nil || err2 != nil {
			continue
		}
		procs[pid] = &Process{PID: pid, MemoryUsedMB: mem}
	}
	if len(procs) == 0 {
		return nil
	}

	// SM utilization per process: "gpu pid type sm mem enc dec ..."
	stdout, _, code, err = c.Run(ctx, "nvidia-smi", "pmon", "-c", "1", "-s", "u")
	if err != nil || code != 0 {
		slog.Debug("nvidia-smi pmon failed, VRAM-only mode", "error", err, "returncode", code)
		return procs
	}
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) < 4 {
			continue
		}
		pid, err := strconv.Atoi(parts[1])
		if err != nil || parts[3] == "-" {
			continue
		}
		if proc, ok := procs[pid]; ok {
			if sm, err := strconv.ParseFloat(parts[3], 64); err == nil {
				proc.SMPercent = ptr(sm)
			}
		}
	}
	return procs
}

func head(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
