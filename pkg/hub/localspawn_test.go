package hub_test

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// fakeSessiondScript returns a node script that honors the issue #706
// bind-then-report contract: bind PI_SESSIOND_ADDR (port 0 = ephemeral),
// publish the real bound address via PI_SESSIOND_ADDR_FILE (atomic temp +
// rename), then serve 200 on every request.
func fakeSessiondScript(t *testing.T) string {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not available in PATH")
	}
	path := filepath.Join(t.TempDir(), "fake-sessiond.mjs")
	src := "#!/usr/bin/env node\n" +
		"import {writeFileSync, renameSync} from 'node:fs';\n" +
		"import {createServer} from 'node:http';\n" +
		"const [host, port] = (process.env.PI_SESSIOND_ADDR || '127.0.0.1:0').split(':');\n" +
		"const server = createServer((_req, res) => { res.writeHead(200); res.end('ok'); });\n" +
		"server.listen(Number(port) || 0, host, () => {\n" +
		"  const addrFile = process.env.PI_SESSIOND_ADDR_FILE;\n" +
		"  if (addrFile) {\n" +
		"    const a = server.address();\n" +
		"    writeFileSync(addrFile + '.tmp', a.address + ':' + a.port);\n" +
		"    renameSync(addrFile + '.tmp', addrFile);\n" +
		"  }\n" +
		"});\n"
	if err := os.WriteFile(path, []byte(src), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestLocalSpawnerParallelSpawnDistinctEndpoints is the regression test for
// issue #706: concurrent LocalSpawner.Spawn calls must not race on port
// assignment. Spawner binds ephemeral (port 0) in the child and discovers the
// real address via PI_SESSIOND_ADDR_FILE, so N parallel launches must all
// become healthy with distinct endpoints. Under -race -shuffle=on this
// deterministically exercises the collision path a probe-then-release port
// alloc would lose ("address already in use").
func TestLocalSpawnerParallelSpawnDistinctEndpoints(t *testing.T) {
	t.Parallel()
	const n = 8
	script := fakeSessiondScript(t)
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin: script,
		WorkRoot:    t.TempDir(),
	})
	defer func() { _ = spawner.CloseAll() }()

	type result struct {
		endpoint string
		err      error
	}
	results := make([]result, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("par-%02d", i)
			ep, err := spawner.Spawn(context.Background(), hub.SpawnSpec{
				SessionID:   id,
				SessionName: "parallel-" + id,
				SessionKind: sessions.KindInteractive,
				HubURL:      "http://127.0.0.1:9999",
				HubToken:    "tok",
			})
			results[i] = result{endpoint: ep, err: err}
		}(i)
	}
	wg.Wait()

	seen := map[string]bool{}
	client := &http.Client{Timeout: 2 * time.Second}
	for i, r := range results {
		id := fmt.Sprintf("par-%02d", i)
		if r.err != nil {
			t.Fatalf("spawn %s failed: %v", id, r.err)
		}
		if seen[r.endpoint] {
			t.Fatalf("session %s got duplicate endpoint %s", id, r.endpoint)
		}
		seen[r.endpoint] = true
		// The discovered endpoint must be the real bound port: health check it
		// and confirm it matches what the spawner reports.
		resp, err := client.Get(r.endpoint + "/api/health")
		if err != nil {
			t.Fatalf("health check %s: %v", id, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("health check %s: status %d", id, resp.StatusCode)
		}
		if ep, ok := spawner.Endpoint(id); !ok || ep != r.endpoint {
			t.Fatalf("session %s Endpoint() = (%q, %v), want (%q, true)", id, ep, ok, r.endpoint)
		}
		if !strings.HasPrefix(r.endpoint, "http://127.0.0.1:") {
			t.Fatalf("session %s endpoint %q not loopback", id, r.endpoint)
		}
	}

	// Stopping a session removes its published addr file (best effort).
	if err := spawner.Stop(context.Background(), "par-00"); err != nil {
		t.Fatalf("stop par-00: %v", err)
	}
	if _, ok := spawner.Endpoint("par-00"); ok {
		t.Fatal("par-00 still reported running after Stop")
	}
}

// delayedSessiondScript returns a node script that delays its bind by
// DELAY_MS before publishing PI_SESSIOND_ADDR_FILE, so the spawner's
// child-boot/bind window (proc registered, endpoint still empty) is wide
// enough to observe.
func delayedSessiondScript(t *testing.T, delayMS int) string {
	t.Helper()
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not available in PATH")
	}
	path := filepath.Join(t.TempDir(), "delayed-sessiond.mjs")
	src := "#!/usr/bin/env node\n" +
		"import {writeFileSync, renameSync} from 'node:fs';\n" +
		"import {createServer} from 'node:http';\n" +
		"import {setTimeout} from 'node:timers/promises';\n" +
		"await setTimeout(" + fmt.Sprint(delayMS) + ");\n" +
		"const [host, port] = (process.env.PI_SESSIOND_ADDR || '127.0.0.1:0').split(':');\n" +
		"const server = createServer((_req, res) => { res.writeHead(200); res.end('ok'); });\n" +
		"server.listen(Number(port) || 0, host, () => {\n" +
		"  const addrFile = process.env.PI_SESSIOND_ADDR_FILE;\n" +
		"  if (addrFile) {\n" +
		"    const a = server.address();\n" +
		"    writeFileSync(addrFile + '.tmp', a.address + ':' + a.port);\n" +
		"    renameSync(addrFile + '.tmp', addrFile);\n" +
		"  }\n" +
		"});\n"
	if err := os.WriteFile(path, []byte(src), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// exitingSessiondScript returns a shell script that exits non-zero after
// 500ms without ever publishing an address, simulating a child that dies
// during the bind window.
func exitingSessiondScript(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dying-sessiond.sh")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nsleep 0.5\nexit 7\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestLocalSpawnerEndpointNotVisibleWhileInFlight covers the review finding
// on issue #706: procs are registered before the child reports its address,
// so during that window Endpoint/Running/RunningSet must report not-ready
// (never a "" endpoint), and a concurrent Spawn for the same session must
// wait for the real endpoint instead of returning ("", nil).
func TestLocalSpawnerEndpointNotVisibleWhileInFlight(t *testing.T) {
	t.Parallel()
	script := delayedSessiondScript(t, 1500)
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin: script,
		WorkRoot:    t.TempDir(),
	})
	defer func() { _ = spawner.CloseAll() }()

	type result struct {
		endpoint string
		err      error
	}
	first := make(chan result, 1)
	go func() {
		ep, err := spawner.Spawn(context.Background(), hub.SpawnSpec{
			SessionID:   "inflight",
			SessionName: "inflight",
			HubURL:      "http://127.0.0.1:9999",
		})
		first <- result{endpoint: ep, err: err}
	}()

	// The child delays 1.5s before binding; the proc is registered
	// immediately after cmd.Start, so after a short sleep the proc is
	// visible in procs with an empty endpoint.
	time.Sleep(300 * time.Millisecond)
	if ep, ok := spawner.Endpoint("inflight"); ok {
		t.Fatalf("Endpoint() = (%q, true) while endpoint not yet known", ep)
	}
	if spawner.Running("inflight") {
		t.Fatal("Running() = true while endpoint not yet known")
	}
	if set, err := spawner.RunningSet(context.Background()); err != nil {
		t.Fatalf("RunningSet: %v", err)
	} else if set["inflight"] {
		t.Fatal("RunningSet reports in-flight session while endpoint not yet known")
	}

	// A concurrent Spawn for the same session must wait for the endpoint
	// rather than returning ("", nil) during the window.
	second := make(chan result, 1)
	go func() {
		ep, err := spawner.Spawn(context.Background(), hub.SpawnSpec{
			SessionID:   "inflight",
			SessionName: "inflight",
			HubURL:      "http://127.0.0.1:9999",
		})
		second <- result{endpoint: ep, err: err}
	}()

	var r1, r2 result
	select {
	case r1 = <-first:
	case <-time.After(20 * time.Second):
		t.Fatal("first spawn timed out")
	}
	select {
	case r2 = <-second:
	case <-time.After(20 * time.Second):
		t.Fatal("concurrent spawn timed out")
	}
	if r1.err != nil {
		t.Fatalf("first spawn: %v", r1.err)
	}
	if r2.err != nil {
		t.Fatalf("concurrent spawn: %v", r2.err)
	}
	if r1.endpoint == "" || r2.endpoint != r1.endpoint {
		t.Fatalf("endpoints = (%q, %q), want equal non-empty", r1.endpoint, r2.endpoint)
	}
}

// TestLocalSpawnerConcurrentSpawnFailsWhenChildDies verifies that a
// concurrent Spawn observing the in-flight window returns an explicit error
// (not ("", nil)) when the child exits before reporting its address.
func TestLocalSpawnerConcurrentSpawnFailsWhenChildDies(t *testing.T) {
	t.Parallel()
	script := exitingSessiondScript(t)
	spawner := hub.NewLocalSpawner(hub.LocalSpawnerConfig{
		SessiondBin: script,
		WorkRoot:    t.TempDir(),
	})
	defer func() { _ = spawner.CloseAll() }()

	firstErr := make(chan error, 1)
	go func() {
		_, err := spawner.Spawn(context.Background(), hub.SpawnSpec{
			SessionID:   "dying",
			SessionName: "dying",
			HubURL:      "http://127.0.0.1:9999",
		})
		firstErr <- err
	}()

	// Child exits at ~500ms without publishing an address; start the
	// concurrent spawn while the proc is still in-flight so it observes the
	// empty-endpoint window.
	time.Sleep(200 * time.Millisecond)
	secondErr := make(chan error, 1)
	go func() {
		_, err := spawner.Spawn(context.Background(), hub.SpawnSpec{
			SessionID:   "dying",
			SessionName: "dying",
			HubURL:      "http://127.0.0.1:9999",
		})
		secondErr <- err
	}()

	select {
	case err := <-firstErr:
		if err == nil {
			t.Fatal("first spawn of dying child unexpectedly succeeded")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("first spawn timed out")
	}
	select {
	case err := <-secondErr:
		if err == nil {
			t.Fatal("concurrent spawn returned nil error for a dead child")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("concurrent spawn timed out")
	}
}
