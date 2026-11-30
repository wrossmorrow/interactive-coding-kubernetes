// Command k8s-agents provides developer CLI commands for the Kubernetes pi
// interactive session workbench, including zero-ingress local UI tunneling over
// kubeconfig (`k8s-agents ui`).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "ui":
		runUI(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `Usage: k8s-agents <command> [flags]

Commands:
  ui    Open a zero-ingress local kubeconfig tunnel to svc/session-hub on 127.0.0.1`)
}

func runUI(args []string) {
	fs := flag.NewFlagSet("ui", flag.ExitOnError)
	namespace := fs.String("namespace", "session-system", "Kubernetes namespace running session-hub")
	service := fs.String("service", "session-hub", "Kubernetes Service name for session-hub")
	localPort := fs.Int("port", 8787, "local loopback port on 127.0.0.1")
	remotePort := fs.Int("remote-port", 8787, "remote Service port on session-hub")
	kubeContext := fs.String("context", "", "optional kubectl context name")
	openBrowser := fs.Bool("open", false, "automatically open the UI in the default browser")
	_ = fs.Parse(args)

	if _, err := exec.LookPath("kubectl"); err != nil {
		log.Fatalf("kubectl not found in PATH: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	localURL := fmt.Sprintf("http://127.0.0.1:%d", *localPort)
	log.Printf("tunneling %s -> %s/svc/%s:%d (Ctrl+C to stop)", localURL, *namespace, *service, *remotePort)

	if *openBrowser {
		go func() {
			time.Sleep(1200 * time.Millisecond)
			openURL(localURL)
		}()
	}

	for {
		if ctx.Err() != nil {
			return
		}
		kargs := []string{
			"port-forward",
			"-n", *namespace,
			"--address", "127.0.0.1",
			"svc/" + *service,
			fmt.Sprintf("%d:%d", *localPort, *remotePort),
		}
		if *kubeContext != "" {
			kargs = append([]string{"--context", *kubeContext}, kargs...)
		}

		cmd := exec.CommandContext(ctx, "kubectl", kargs...)
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr

		// Start the process in the main goroutine first so the watchdog can
		// capture the *os.Process as a value, instead of reading cmd.Process
		// cross-goroutine while cmd.Wait writes it.
		if err := cmd.Start(); err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("port-forward disconnected (%v); reconnecting in 2s...", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			continue
		}

		// Watchdog: poll the tunnel's health endpoint and kill kubectl if it
		// keeps failing, so a stale tunnel whose kubectl process never exits
		// (e.g. after sleep/wake or a session-hub rollout) gets reconnected.
		httpClient := &http.Client{Timeout: 2 * time.Second}
		healthURL := fmt.Sprintf("%s/api/health", localURL)
		stopWatch := startHealthWatchdog(ctx, cmd.Process, healthURL, 3, 5*time.Second, 10*time.Second, httpClient)

		err := cmd.Wait()
		stopWatch()

		if ctx.Err() != nil {
			return
		}
		log.Printf("port-forward disconnected (%v); reconnecting in 2s...", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// startHealthWatchdog launches a goroutine polling url every interval and,
// after maxFailures consecutive failures (outside the grace window), logs and
// calls process.Kill(). The *os.Process is captured by the caller in the main
// goroutine (after cmd.Start()), so the watchdog never reads cmd.Process
// cross-goroutine. It returns a stop function that cancels the watchdog.
func startHealthWatchdog(ctx context.Context, process *os.Process, url string, maxFailures int, interval, grace time.Duration, client *http.Client) (stop func()) {
	watchCtx, stopWatch := context.WithCancel(ctx)
	go watchHealth(watchCtx, url, maxFailures, interval, grace, client, func() {
		log.Printf("health check failed %dx; killing stale port-forward and reconnecting", maxFailures)
		_ = process.Kill()
	})
	return stopWatch
}

// watchHealth polls url every interval and calls onFail after maxFailures
// consecutive failed checks. Failures within the first grace are ignored so a
// tunnel that is still binding/initializing isn't killed. Returns when ctx is
// cancelled or after onFail fires.
func watchHealth(ctx context.Context, url string, maxFailures int, interval, grace time.Duration, client *http.Client, onFail func()) {
	start := time.Now()
	failures := 0
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		timer.Reset(interval)

		if time.Since(start) < grace {
			continue
		}

		if err := checkHealth(ctx, client, url); err == nil {
			failures = 0
			continue
		} else {
			failures++
			log.Printf("health check failed (%d/%d): %v", failures, maxFailures, err)
		}
		if failures >= maxFailures {
			onFail()
			return
		}
	}
}

// checkHealth performs a single GET against url, returning nil only on a 200.
func checkHealth(ctx context.Context, client *http.Client, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check returned %d", resp.StatusCode)
	}
	return nil
}

func openURL(u string) {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", u)
	case "linux":
		cmd = exec.Command("xdg-open", u)
	default:
		return
	}
	_ = cmd.Start()
}
