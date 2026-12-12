package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestDefaultHubBaseURL(t *testing.T) {
	cases := []struct {
		name         string
		publicAddr   string
		internalAddr string
		want         string
	}{
		{"single listener (loopback)", "127.0.0.1:8787", "", "http://127.0.0.1:8787"},
		{"single listener (port-only addr)", ":8787", "", "http://127.0.0.1:8787"},
		{"single listener (wildcard addr kept)", "0.0.0.0:8787", "", "http://0.0.0.0:8787"},
		{"split mode derives from internal listener", "127.0.0.1:8787", "127.0.0.1:8788", "http://127.0.0.1:8788"},
		{"split mode (port-only addr)", ":8787", ":8788", "http://127.0.0.1:8788"},
		{"split mode (wildcard host kept)", "0.0.0.0:8787", "0.0.0.0:8788", "http://0.0.0.0:8788"},
		{"split mode (ipv6)", "[::]:8787", "[::]:8788", "http://[::]:8788"},
		{"split mode ignores blank internal addr", "127.0.0.1:8787", "  ", "http://127.0.0.1:8787"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := defaultHubBaseURL(tc.publicAddr, tc.internalAddr); got != tc.want {
				t.Errorf("defaultHubBaseURL(%q, %q) = %q, want %q", tc.publicAddr, tc.internalAddr, got, tc.want)
			}
		})
	}
}

func TestValidateInternalHubURL(t *testing.T) {
	cases := []struct {
		name         string
		hubURL       string
		internalAddr string
		wantErr      bool
	}{
		{"explicit URL on the internal port", "http://session-hub.svc:8788", "0.0.0.0:8788", false},
		{"explicit URL on the internal port (port-only listener)", "http://session-hub.svc:8788", ":8788", false},
		{"scheme default http port matches listener on :80", "http://session-hub.svc", "0.0.0.0:80", false},
		{"scheme default https port does not match listener on :8788", "https://session-hub.svc", "0.0.0.0:8788", true},
		{"URL on the public port is rejected", "http://session-hub.svc:8787", "0.0.0.0:8788", true},
		{"URL without port cannot match listener on :8788", "http://session-hub.svc:8788", "0.0.0.0:80", true},
		{"URL pointing at the public listener is rejected", "http://session-hub.svc:8787", "0.0.0.0:8788", true},
		{"empty hub URL rejected with parse error", " ", "0.0.0.0:8788", true},
		{"unparseable listen addr does not block startup", "http://session-hub.svc:8788", "not-an-addr", false},
		{"unparseable hub URL is rejected", "http://host:notaport", "0.0.0.0:8788", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateInternalHubURL(tc.hubURL, tc.internalAddr)
			if (err != nil) != tc.wantErr {
				t.Errorf("validateInternalHubURL(%q, %q) err = %v, wantErr %v", tc.hubURL, tc.internalAddr, err, tc.wantErr)
			}
		})
	}
}

// TestResolveTokenSigningKey verifies the whitespace-only key is treated as
// unset (nil, i.e. legacy tokens) so the startup length guard and the key
// passed to hub.Config agree, while non-empty keys pass through as raw bytes
// without trimming or decoding.
func TestResolveTokenSigningKey(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want []byte
	}{
		{"empty is unset", "", nil},
		{"whitespace-only is unset", "   \t \n", nil},
		{"valid key passes through raw", "0123456789abcdef0123456789abcdef", []byte("0123456789abcdef0123456789abcdef")},
		{"key with surrounding whitespace is kept as-is", " pad0123456789abcdef0123456789abcdef ", []byte(" pad0123456789abcdef0123456789abcdef ")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveTokenSigningKey(tc.raw)
			if tc.want == nil {
				if got != nil {
					t.Errorf("resolveTokenSigningKey(%q) = %q, want nil", tc.raw, got)
				}
				return
			}
			if string(got) != string(tc.want) {
				t.Errorf("resolveTokenSigningKey(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestAwaitInternalFailure(t *testing.T) {
	if err := awaitInternalFailure(nil); err != nil {
		t.Errorf("nil channel: got %v, want nil", err)
	}
	if err := awaitInternalFailure(make(chan error, 1)); err != nil {
		t.Errorf("empty channel: got %v, want nil", err)
	}
	ch := make(chan error, 1)
	sent := fmt.Errorf("internal listener death")
	ch <- sent
	if err := awaitInternalFailure(ch); !errors.Is(err, sent) {
		t.Errorf("pending channel: got %v, want %v", err, sent)
	}
}

// freePort reserves an OS-assigned port and reports it, then releases it.
// Used only for test servers that bind directly; standard TOCTOU caveat applies.
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate free port: %v", err)
	}
	pg := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return pg
}

func waitForTCPListen(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not start listening", addr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestStartInternalWatcherReportsDeathAndUnwindsPublic verifies the
// fail-fast contract in split mode: when the internal listener dies with a
// genuine (non-shutdown) error, the error is reported on the channel and the
// public server is closed so the main goroutine unwinds and owns the
// non-zero exit.
func TestStartInternalWatcherReportsDeathAndUnwindsPublic(t *testing.T) {
	// Hold the internal port so the internal listener fails to bind with a
	// genuine error.
	occupier, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("hold port: %v", err)
	}
	defer occupier.Close()
	occupiedAddr := occupier.Addr().String()

	publicAddr := fmt.Sprintf("127.0.0.1:%d", freePort(t))
	publicSrv := &http.Server{
		Addr:    publicAddr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}),
	}
	publicDone := make(chan error, 1)
	go func() { publicDone <- publicSrv.ListenAndServe() }()
	waitForTCPListen(t, publicAddr)

	internalSrv := &http.Server{
		Addr:    occupiedAddr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}),
	}
	internalErrCh := make(chan error, 1)
	startInternalWatcher(internalSrv, publicSrv, internalErrCh)

	select {
	case err := <-internalErrCh:
		if err == nil {
			t.Fatal("expected a genuine internal listener error")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("internal listener death was not reported on the channel")
	}

	select {
	case <-publicDone:
		// Serve returned: the public server was unwound.
	case <-time.After(3 * time.Second):
		t.Fatal("public server was not unwound after internal listener death")
	}
}

// TestStartInternalWatcherCleanShutdownSendsNoError verifies that a clean
// shutdown of the internal listener (e.g. a signal-driven graceful exit)
// reports nothing on the channel, so the main goroutine takes the normal
// clean-exit path.
func TestStartInternalWatcherCleanShutdownSendsNoError(t *testing.T) {
	internalPort := freePort(t)
	internalAddr := fmt.Sprintf("127.0.0.1:%d", internalPort)
	internalSrv := &http.Server{
		Addr:    internalAddr,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}),
	}
	publicSrv := &http.Server{
		Addr:    fmt.Sprintf("127.0.0.1:%d", freePort(t)),
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}),
	}
	internalErrCh := make(chan error, 1)
	startInternalWatcher(internalSrv, publicSrv, internalErrCh)
	waitForTCPListen(t, internalAddr)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := internalSrv.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown internal listener: %v", err)
	}

	select {
	case err := <-internalErrCh:
		t.Fatalf("clean internal shutdown reported an error: %v", err)
	case <-time.After(200 * time.Millisecond):
		// no error: the main goroutine takes the clean-exit path
	}
}

// TestParseEgressGateFlags covers the issue-#394 startup validation of the
// --k8s-egress-gate-* flag family: gate off when the address is empty;
// fail-fast when the address is set but the CA ConfigMap or the DNS-server
// list is missing; the parsed resolver list is returned verbatim (trimmed)
// when the gate is fully configured.
func TestParseEgressGateFlags(t *testing.T) {
	t.Run("gate off", func(t *testing.T) {
		dns, err := parseEgressGateFlags("", "egress-gate-ca", "")
		if err != nil || dns != nil {
			t.Fatalf("empty address must leave the gate off, got dns=%v err=%v", dns, err)
		}
	})
	t.Run("address without dns servers rejected", func(t *testing.T) {
		_, err := parseEgressGateFlags("egress-gate.egress-gate.svc:8443", "egress-gate-ca", "")
		if err == nil || !strings.Contains(err.Error(), "--k8s-egress-gate-dns-servers") {
			t.Fatalf("address without dns servers must fail, got err=%v", err)
		}
	})
	t.Run("address without ca configmap rejected", func(t *testing.T) {
		_, err := parseEgressGateFlags("egress-gate.egress-gate.svc:8443", "  ", "169.254.20.10")
		if err == nil || !strings.Contains(err.Error(), "--k8s-egress-gate-ca-configmap") {
			t.Fatalf("address without CA ConfigMap must fail, got err=%v", err)
		}
	})
	t.Run("fully configured", func(t *testing.T) {
		dns, err := parseEgressGateFlags("egress-gate.egress-gate.svc:8443", "egress-gate-ca", " 169.254.20.10 , 10.0.0.53 , ,169.254.20.11 ")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{"169.254.20.10", "10.0.0.53", "169.254.20.11"}
		if len(dns) != len(want) {
			t.Fatalf("want %v, got %v", want, dns)
		}
		for i := range want {
			if dns[i] != want[i] {
				t.Fatalf("want %v, got %v", want, dns)
			}
		}
	})
}
