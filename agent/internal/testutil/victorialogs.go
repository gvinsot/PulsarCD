// Package testutil holds helpers shared by the agent's tests.
package testutil

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"
)

// StartVictoriaLogs returns the URL of a disposable VictoriaLogs: VL_TEST_URL,
// or a victoria-logs binary on PATH started on a temporary directory. The
// test is skipped without either (the agent image build provides the binary).
func StartVictoriaLogs(t *testing.T) string {
	t.Helper()
	if url := os.Getenv("VL_TEST_URL"); url != "" {
		return url
	}
	binary, err := exec.LookPath("victoria-logs")
	if err != nil {
		if binary, err = exec.LookPath("victoria-logs-prod"); err != nil {
			t.Skip("no VictoriaLogs binary on PATH and no VL_TEST_URL")
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()

	cmd := exec.Command(binary, "-storageDataPath="+t.TempDir(), fmt.Sprintf("-httpListenAddr=127.0.0.1:%d", port),
		"-retentionPeriod=100y", "-loggerLevel=ERROR")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })

	url := fmt.Sprintf("http://127.0.0.1:%d", port)
	deadline := time.Now().Add(20 * time.Second)
	for {
		resp, err := http.Get(url + "/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return url
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("VictoriaLogs did not start")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
