package hub

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// TestValidateBoundAddr covers the addr-file validation added after the PR
// #709 review: the address the child publishes must be a well-formed
// host:port bound to a loopback/unspecified host. Malformed or non-loopback
// content must be rejected before it flows into the daemon URL (which
// carries the per-session bearer token).
func TestValidateBoundAddr(t *testing.T) {
	t.Parallel()
	valid := []string{
		"127.0.0.1:54321",
		"127.9.8.7:1",
		"[::1]:8080",
		"0.0.0.0:9000",
		"[::]:9000",
	}
	for _, addr := range valid {
		if err := validateBoundAddr(addr); err != nil {
			t.Errorf("validateBoundAddr(%q) = %v, want nil", addr, err)
		}
	}
	invalid := []string{
		"",                      // empty
		"garbage",               // not host:port
		"127.0.0.1",             // no port
		"evil.example.com:443",  // non-IP host
		"10.0.0.5:8080",         // non-loopback unicast
		"93.184.216.34:80",      // public address (token exfil target)
		"[::1]:99999",           // port out of range
		"127.0.0.1:8080 extra",  // trailing junk
		"http://127.0.0.1:8080", // scheme not accepted (hub adds it)
		"127.0.0.1:0x50",        // non-decimal port
	}
	for _, addr := range invalid {
		if err := validateBoundAddr(addr); err == nil {
			t.Errorf("validateBoundAddr(%q) = nil, want error", addr)
		}
	}
}

// TestStopIfCurrentGenerationGuard is the regression test for the PR #709
// review finding: spawn-failure cleanup must only act on the proc generation
// it owns. When procs[sessionID] holds a newer generation (a respawn that
// registered after the failing proc was reaped), stopIfCurrent must leave the
// new child running and must not delete the new generation's addr file.
func TestStopIfCurrentGenerationGuard(t *testing.T) {
	t.Parallel()
	l := NewLocalSpawner(LocalSpawnerConfig{})
	dir := t.TempDir()
	newAddr := filepath.Join(dir, "session-x.addr")
	oldAddr := filepath.Join(dir, "stale-addr")

	// New (healthy) generation: a live child with its own addr file.
	sleepCmd := exec.Command("sleep", "60")
	if err := sleepCmd.Start(); err != nil {
		t.Fatalf("start sleep: %v", err)
	}
	t.Cleanup(func() {
		_ = sleepCmd.Process.Kill()
		_ = sleepCmd.Wait()
	})
	newProc := &localProc{
		cmd:      sleepCmd,
		done:     make(chan struct{}),
		addrFile: newAddr,
	}
	go func() {
		defer close(newProc.done)
		_ = sleepCmd.Wait()
	}()
	if err := os.WriteFile(newAddr, []byte("127.0.0.1:1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(oldAddr, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Old (failing, already reaped) generation: closed done channel and its
	// own addr file path. Not registered in l.procs.
	oldDone := make(chan struct{})
	close(oldDone)
	oldProc := &localProc{
		cmd:      nil,
		done:     oldDone,
		addrFile: oldAddr,
	}

	l.mu.Lock()
	l.procs["x"] = newProc
	l.mu.Unlock()

	// Cleanup for the OLD generation must be a no-op: the new generation is
	// current, so neither its process nor its addr file may be touched.
	if err := l.stopIfCurrent(context.Background(), "x", oldProc); err != nil {
		t.Fatalf("stopIfCurrent(old) = %v, want nil", err)
	}
	if _, err := os.Stat(newAddr); err != nil {
		t.Fatalf("new generation's addr file was deleted: %v", err)
	}

	// Cleanup for the CURRENT generation must succeed: process killed and
	// its addr file removed.
	if err := l.stopIfCurrent(context.Background(), "x", newProc); err != nil {
		t.Fatalf("stopIfCurrent(current) = %v", err)
	}
	if _, err := os.Stat(newAddr); !os.IsNotExist(err) {
		t.Fatalf("addr file %s not removed by stopIfCurrent (stat err=%v)", newAddr, err)
	}
	<-newProc.done // child killed and reaped by the helper goroutine

	// The new proc is no longer registered (stopIfCurrent claimed it), so a
	// repeat cleanup is a no-op rather than an error.
	if err := l.stopIfCurrent(context.Background(), "x", newProc); err != nil {
		t.Fatalf("second stopIfCurrent = %v, want nil", err)
	}
}
