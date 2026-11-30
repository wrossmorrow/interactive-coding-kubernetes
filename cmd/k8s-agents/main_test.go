package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"
)

func TestWatchHealthKillsAfterConsecutiveFailures(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if healthy.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	fired := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go watchHealth(ctx, srv.URL, 3, 10*time.Millisecond, 30*time.Millisecond, &http.Client{Timeout: time.Second}, func() {
		fired <- struct{}{}
	})

	// Let it run healthy during the grace window, then flip the server unhealthy.
	time.Sleep(50 * time.Millisecond)
	healthy.Store(false)

	select {
	case <-fired:
		// expected: kill callback fires after 3 consecutive failures
	case <-time.After(5 * time.Second):
		t.Fatal("expected onFail after 3 consecutive health check failures")
	}
}

func TestWatchHealthResetsFailuresOnSuccess(t *testing.T) {
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1)%2 == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	fired := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go watchHealth(ctx, srv.URL, 3, 10*time.Millisecond, 0, &http.Client{Timeout: time.Second}, func() {
		fired <- struct{}{}
	})

	// Alternating fail/succeed should never reach 3 consecutive failures.
	select {
	case <-fired:
		t.Fatal("onFail fired despite interleaved successes")
	case <-time.After(300 * time.Millisecond):
	}
}

func TestWatchHealthStopsOnCancel(t *testing.T) {
	failures := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Unreachable URL: every check fails; with maxFailures=10 the watchdog
		// must still return promptly once ctx is cancelled.
		watchHealth(ctx, "http://127.0.0.1:1/api/health", 10, 5*time.Millisecond, 0, &http.Client{Timeout: time.Second}, func() {
			failures <- struct{}{}
		})
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case <-done:
		// watchdog returned after cancel — good
	case <-time.After(2 * time.Second):
		t.Fatal("watchdog did not return after ctx cancellation")
	}

	select {
	case <-failures:
		t.Fatal("onFail fired after cancel")
	default:
	}
}

func TestStartHealthWatchdogKillsProcess(t *testing.T) {
	if _, err := exec.LookPath("sleep"); err != nil {
		t.Skip("sleep not available: " + err.Error())
	}
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Unreachable health URL: every check fails, so the watchdog must kill
	// the captured process (as the stale-tunnel path does).
	stop := startHealthWatchdog(ctx, cmd.Process, "http://127.0.0.1:1/api/health", 1, 5*time.Millisecond, 0, &http.Client{Timeout: 200 * time.Millisecond})
	defer stop()

	waitErr := make(chan error, 1)
	go func() {
		waitErr <- cmd.Wait()
	}()

	select {
	case <-waitErr:
		// process killed by the watchdog — expected
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("health watchdog did not kill the child process")
	}
}

func TestStartHealthWatchdogDoesNotKillHealthyProcess(t *testing.T) {
	if _, err := exec.LookPath("sleep"); err != nil {
		t.Skip("sleep not available: " + err.Error())
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stop := startHealthWatchdog(ctx, cmd.Process, srv.URL, 1, 5*time.Millisecond, 0, &http.Client{Timeout: 200 * time.Millisecond})
	defer stop()

	waitErr := make(chan error, 1)
	go func() {
		waitErr <- cmd.Wait()
	}()

	// A healthy tunnel must survive: the process must keep running.
	select {
	case <-waitErr:
		t.Fatal("watchdog killed a healthy process")
	case <-time.After(200 * time.Millisecond):
	}

	stop()
	_ = cmd.Process.Kill()
	<-waitErr
}
