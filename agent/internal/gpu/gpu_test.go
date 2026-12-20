package gpu

import (
	"context"
	"math"
	"strings"
	"testing"
)

func approx(t *testing.T, name string, got *float64, want float64) {
	t.Helper()
	if got == nil || math.Abs(*got-want) > 1e-6 {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}

func TestParseRocmSmiCSV(t *testing.T) {
	m, ok := ParseRocmSmiCSV("device,GPU use (%),VRAM Total Memory (B),VRAM Total Used Memory (B)\ncard0,42,1073741824,536870912\n")
	if !ok {
		t.Fatal("not parsed")
	}
	approx(t, "percent", m.Percent, 42)
	approx(t, "used", m.MemoryUsedMB, 512)
	approx(t, "total", m.MemoryTotalMB, 1024)

	if _, ok := ParseRocmSmiCSV(""); ok {
		t.Error("empty output parsed")
	}
	if _, ok := ParseRocmSmiCSV("device,GPU use (%)"); ok {
		t.Error("header-only output parsed")
	}
}

func TestParseNvidiaSmiCSV(t *testing.T) {
	m, ok := ParseNvidiaSmiCSV("45, 1234, 8192\n")
	if !ok {
		t.Fatal("not parsed")
	}
	approx(t, "percent", m.Percent, 45)
	approx(t, "used", m.MemoryUsedMB, 1234)
	approx(t, "total", m.MemoryTotalMB, 8192)

	m, _ = ParseNvidiaSmiCSV("40, 1000, 8192\n60, 2000, 8192\n")
	approx(t, "avg percent", m.Percent, 50)
	approx(t, "sum used", m.MemoryUsedMB, 3000)
	approx(t, "sum total", m.MemoryTotalMB, 16384)

	if _, ok := ParseNvidiaSmiCSV("[N/A], [N/A], [N/A]\n"); ok {
		t.Error("N/A parsed")
	}
	if !HasNvidiaNAValues("[N/A], 1, 2") {
		t.Error("N/A not detected")
	}
}

type fakeTool struct {
	outputs map[string]string // command line -> stdout
	missing map[string]bool
}

func (f fakeTool) run(_ context.Context, name string, args ...string) (string, string, int, error) {
	if f.missing[name] {
		return "", "", -1, ErrNotFound
	}
	out, ok := f.outputs[name+" "+strings.Join(args, " ")]
	if !ok {
		return "", "boom", 1, nil
	}
	return out, "", 0, nil
}

func TestHostFallsBackToRocm(t *testing.T) {
	c := &Collector{Run: fakeTool{
		missing: map[string]bool{"nvidia-smi": true},
		outputs: map[string]string{
			"rocm-smi --showuse --showmeminfo vram --csv": "device,GPU use (%),VRAM Total Memory (B),VRAM Total Used Memory (B)\ncard0,7,2097152,1048576\n",
		},
	}.run}
	m := c.Host(context.Background())
	approx(t, "percent", m.Percent, 7)
	approx(t, "used", m.MemoryUsedMB, 1)
}

func TestHostWithoutTools(t *testing.T) {
	c := &Collector{Run: fakeTool{missing: map[string]bool{"nvidia-smi": true, "rocm-smi": true}}.run}
	if m := c.Host(context.Background()); m.Percent != nil || m.MemoryUsedMB != nil {
		t.Fatalf("metrics %+v", m)
	}
}

func TestProcesses(t *testing.T) {
	c := &Collector{Run: fakeTool{outputs: map[string]string{
		"nvidia-smi --query-compute-apps=pid,used_gpu_memory --format=csv,noheader,nounits": "100, 512\n200, 256\nbad\n",
		"nvidia-smi pmon -c 1 -s u": "# gpu pid type sm mem enc dec\n# Idx # C/G % % % %\n 0 100 C 35 10 0 0\n 0 200 C - - - -\n",
	}}.run}
	procs := c.Processes(context.Background())
	if len(procs) != 2 || procs[100].MemoryUsedMB != 512 {
		t.Fatalf("procs %+v", procs)
	}
	approx(t, "sm", procs[100].SMPercent, 35)
	if procs[200].SMPercent != nil {
		t.Error("'-' must stay unknown")
	}

	none := &Collector{Run: fakeTool{missing: map[string]bool{"nvidia-smi": true}}.run}
	if procs := none.Processes(context.Background()); len(procs) != 0 {
		t.Fatalf("procs %+v", procs)
	}
}

func TestExecRunner(t *testing.T) {
	if _, _, _, err := ExecRunner(context.Background(), "definitely-not-a-gpu-tool-xyz"); err != ErrNotFound {
		t.Fatalf("err %v", err)
	}
	out, _, code, err := ExecRunner(context.Background(), "sh", "-c", "echo hi; exit 3")
	if err != nil || code != 3 || strings.TrimSpace(out) != "hi" {
		t.Fatalf("out=%q code=%d err=%v", out, code, err)
	}
}
