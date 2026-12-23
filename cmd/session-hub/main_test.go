package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/slackbot"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/k8s"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// TestValidateStoreFlags covers the PR #483 review finding: partial ABS
// configuration (any --abs-* auxiliary flag or SESSION_ABS_* env var set
// without --abs-container) must fail fast at startup instead of silently
// falling back to the pod-local DirStore, and the store flags remain
// mutually exclusive.
func TestValidateStoreFlags(t *testing.T) {
	cases := []struct {
		name            string
		gcs, s3, abs    string
		absURL, absEp   string
		absInsecureHTTP bool
		wantErr         string
	}{
		{name: "all empty (DirStore fallback)", wantErr: ""},
		{name: "gcs alone", gcs: "bucket", wantErr: ""},
		{name: "s3 alone", s3: "bucket", wantErr: ""},
		{name: "abs fully configured", abs: "container", absURL: "https://acct.blob.core.windows.net", wantErr: ""},
		{name: "gcs plus s3", gcs: "bucket", s3: "bucket", wantErr: "mutually exclusive"},
		{name: "gcs plus abs", gcs: "bucket", abs: "container", wantErr: "mutually exclusive"},
		{name: "s3 plus abs", s3: "bucket", abs: "container", wantErr: "mutually exclusive"},
		{name: "abs account url without container", absURL: "https://acct.blob.core.windows.net", wantErr: "require --abs-container"},
		{name: "abs endpoint without container", absEp: "http://127.0.0.1:10000/devstoreaccount1", wantErr: "require --abs-container"},
		{name: "abs insecure http without container", absInsecureHTTP: true, wantErr: "require --abs-container"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateStoreFlags(tc.gcs, tc.s3, tc.abs, tc.absURL, tc.absEp, tc.absInsecureHTTP)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("validateStoreFlags(%q, %q, %q, %q, %q, %v) = %v, want nil", tc.gcs, tc.s3, tc.abs, tc.absURL, tc.absEp, tc.absInsecureHTTP, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("validateStoreFlags(%q, %q, %q, %q, %q, %v) = %v, want error containing %q", tc.gcs, tc.s3, tc.abs, tc.absURL, tc.absEp, tc.absInsecureHTTP, err, tc.wantErr)
			}
		})
	}
}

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
// --k8s-egress-gate-* flag family: gate off when the address is empty (and
// every knob is empty); fail-fast when a knob is set without an address or
// when the address is set without the DNS-server list; the documented
// CA ConfigMap / audience defaults apply when the address is set and those
// knobs are empty; the parsed resolver list is returned verbatim (trimmed)
// when the gate is fully configured.
func TestParseEgressGateFlags(t *testing.T) {
	t.Run("gate off with all knobs empty", func(t *testing.T) {
		dns, ca, aud, err := parseEgressGateFlags("", "", "", "")
		if err != nil || dns != nil || ca != "" || aud != "" {
			t.Fatalf("empty address and knobs must leave the gate off, got dns=%v ca=%q aud=%q err=%v", dns, ca, aud, err)
		}
	})
	t.Run("gate off with stray knobs rejected", func(t *testing.T) {
		for _, tc := range []struct{ name, addr, ca, aud, dns string }{
			{"dns servers without address", "", "", "", "169.254.20.10"},
			{"ca configmap without address", "", "egress-gate-ca", "", ""},
			{"audience without address", "", "", "some-audience", ""},
			{"whitespace address with stray knobs", "  ", "", "", "169.254.20.10"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, _, _, err := parseEgressGateFlags(tc.addr, tc.ca, tc.aud, tc.dns)
				if err == nil || !strings.Contains(err.Error(), "--k8s-egress-gate-address is empty") {
					t.Fatalf("stray gate knobs without address must fail fast, got err=%v", err)
				}
			})
		}
	})
	t.Run("address without dns servers rejected", func(t *testing.T) {
		_, _, _, err := parseEgressGateFlags("egress-gate.egress-gate.svc:8443", "egress-gate-ca", "", "")
		if err == nil || !strings.Contains(err.Error(), "--k8s-egress-gate-dns-servers") {
			t.Fatalf("address without dns servers must fail, got err=%v", err)
		}
	})
	t.Run("address applies ca and audience defaults", func(t *testing.T) {
		dns, ca, aud, err := parseEgressGateFlags("egress-gate.egress-gate.svc:8443", "", "", "169.254.20.10")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ca != defaultEgressGateCAConfigMap {
			t.Errorf("empty CA knob must default to %q, got %q", defaultEgressGateCAConfigMap, ca)
		}
		if aud != egresswire.DefaultEgressGateAudience {
			t.Errorf("empty audience knob must default to %q, got %q", egresswire.DefaultEgressGateAudience, aud)
		}
		if len(dns) != 1 || dns[0] != "169.254.20.10" {
			t.Errorf("want dns=[169.254.20.10], got %v", dns)
		}
	})
	t.Run("fully configured", func(t *testing.T) {
		dns, ca, aud, err := parseEgressGateFlags("egress-gate.egress-gate.svc:8443", "egress-gate-ca", "my-audience", " 169.254.20.10 , 10.0.0.53 , ,169.254.20.11 ")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if ca != "egress-gate-ca" || aud != "my-audience" {
			t.Fatalf("want ca=egress-gate-ca aud=my-audience, got ca=%q aud=%q", ca, aud)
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

// TestEgressGateFlagDefaultsValidate guards the review finding on PR #396:
// a k8s-spawner hub started with the gate flags at their defaults (gate off)
// must build a PodConfig that Validate() accepts (both unset and explicit
// envoy), while squid is rejected with the EGR-00 migration error.
func TestEgressGateFlagDefaultsValidate(t *testing.T) {
	t.Run("gate-off defaults validate on envoy and unset backend", func(t *testing.T) {
		// Mirror main.go's wiring with every --k8s-egress-gate-* flag left
		// at its default (empty).
		dns, ca, aud, err := parseEgressGateFlags("", "", "", "")
		if err != nil {
			t.Fatalf("gate-off defaults must parse cleanly: %v", err)
		}
		for _, backend := range []string{"", "envoy"} {
			podCfg := k8s.PodConfig{
				Namespace:               "interactive-sessions",
				ImageRepository:         "registry.example.com/k8s-agents-sandbox-go",
				EgressBackend:           backend,
				EgressGateAddress:       "",
				EgressGateCAConfigMap:   ca,
				EgressGateTokenAudience: aud,
				EgressGateDNSServers:    dns,
			}
			if err := podCfg.Validate(); err != nil {
				t.Errorf("gate-off PodConfig with backend=%q must validate, got %v", backend, err)
			}
		}
	})
	t.Run("retired squid backend fails Validate with migration error", func(t *testing.T) {
		podCfg := k8s.PodConfig{
			Namespace:       "interactive-sessions",
			ImageRepository: "registry.example.com/k8s-agents-sandbox-go",
			EgressBackend:   "squid",
		}
		err := podCfg.Validate()
		if err == nil {
			t.Fatal("expected Validate() to reject retired squid backend")
		}
		if !strings.Contains(err.Error(), "retired") || !strings.Contains(err.Error(), "envoy") {
			t.Fatalf("expected migration error naming retired squid -> envoy, got: %v", err)
		}
	})
	t.Run("gate-on defaults validate on envoy", func(t *testing.T) {
		// Chart deploy with only sandbox.egress.gateAddress + gateDNSServers
		// set: the hub resolves the documented CA/audience defaults, and the
		// resulting PodConfig must validate.
		dns, ca, aud, err := parseEgressGateFlags("egress-gate.egress-gate.svc:8443", "", "", "169.254.20.10")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		podCfg := k8s.PodConfig{
			Namespace:               "interactive-sessions",
			ImageRepository:         "registry.example.com/k8s-agents-sandbox-go",
			EgressBackend:           "envoy",
			EgressGateAddress:       "egress-gate.egress-gate.svc:8443",
			EgressGateCAConfigMap:   ca,
			EgressGateTokenAudience: aud,
			EgressGateDNSServers:    dns,
		}
		if err := podCfg.Validate(); err != nil {
			t.Fatalf("gate-on PodConfig with default CA/audience must validate: %v", err)
		}
	})
}

// TestEgressSinkFlagDefaultsValidate covers the issue-#447 flag→PodConfig
// mapping: the --k8s-egress-sink-address / --k8s-egress-sink-namespace flags
// feed k8s.PodConfig.EgressSinkAddress / EgressSinkNamespace verbatim, sink-off
// defaults must validate on envoy, a sink namespace without an address and a
// malformed sink address must fail at startup (PodConfig.Validate).
func TestEgressSinkFlagDefaultsValidate(t *testing.T) {
	mirrorWiring := func(address, namespace string) k8s.PodConfig {
		// Mirror main.go's wiring of the sink flags into the PodConfig.
		return k8s.PodConfig{
			Namespace:           "interactive-sessions",
			ImageRepository:     "registry.example.com/k8s-agents-sandbox-go",
			EgressBackend:       "envoy",
			EgressSinkAddress:   address,
			EgressSinkNamespace: namespace,
		}
	}
	t.Run("sink-off defaults validate on envoy", func(t *testing.T) {
		if err := mirrorWiring("", "").Validate(); err != nil {
			t.Fatalf("sink-off PodConfig must validate, got %v", err)
		}
	})
	t.Run("sink address alone defaults the sink namespace", func(t *testing.T) {
		podCfg := mirrorWiring("egress-sink.egress-sink.svc.cluster.local:9090", "")
		if err := podCfg.Validate(); err != nil {
			t.Fatalf("sink-address-only PodConfig must validate (namespace defaults to %q), got %v", k8s.DefaultEgressSinkNamespace, err)
		}
		if got := podCfg.EgressSinkNamespace; got != "" {
			t.Errorf("main.go must pass the flag value verbatim, got %q", got)
		}
	})
	t.Run("sink namespace without address rejected", func(t *testing.T) {
		err := mirrorWiring("", "egress-sink").Validate()
		if err == nil || !strings.Contains(err.Error(), "EgressSinkAddress is empty") {
			t.Fatalf("expected namespace-without-address rejection, got: %v", err)
		}
	})
	t.Run("malformed sink address rejected", func(t *testing.T) {
		for _, addr := range []string{"egress-sink", "egress-sink:https", "egress-sink:0"} {
			err := mirrorWiring(addr, "").Validate()
			if err == nil {
				t.Fatalf("expected rejection of malformed sink address %q", addr)
			}
		}
	})
}

// TestParseDeployWatchSpecs covers the issue #497 --k8s-deploy-watch flag
// parsing: JSON array, JSON repo-keyed map, and comma-separated
// repo=env=ns/kind/name pairs — including the omitted-kind pair shorthand
// and startup-fatal rejection of malformed entries.
func TestParseDeployWatchSpecs(t *testing.T) {
	t.Parallel()
	t.Run("json array", func(t *testing.T) {
		specs, err := parseDeployWatchSpecs(`[{"repo":"org/repo","environment":"prod","namespace":"apps","kind":"statefulset","name":"db"}]`)
		if err != nil {
			t.Fatal(err)
		}
		if len(specs) != 1 || specs[0].Repo != "org/repo" || specs[0].Environment != "prod" ||
			specs[0].Namespace != "apps" || specs[0].Kind != "statefulset" || specs[0].Name != "db" {
			t.Fatalf("unexpected specs: %+v", specs)
		}
	})
	t.Run("json map keyed by repo", func(t *testing.T) {
		specs, err := parseDeployWatchSpecs(`{"org/repo":{"environment":"prod","namespace":"apps","kind":"deployment","name":"api"},"k8s-agents":{"environment":"staging","namespace":"ks","name":"hub"}}`)
		if err != nil {
			t.Fatal(err)
		}
		if len(specs) != 2 {
			t.Fatalf("expected 2 specs, got %+v", specs)
		}
		if specs[0].Repo != "k8s-agents" || specs[0].Kind != "deployment" {
			t.Errorf("expected deterministic repo order with defaulted kind, got %+v", specs[0])
		}
		if specs[1].Repo != "org/repo" || specs[1].Kind != "deployment" {
			t.Errorf("unexpected second spec: %+v", specs[1])
		}
	})
	t.Run("pairs", func(t *testing.T) {
		specs, err := parseDeployWatchSpecs("org/repo=prod=apps/statefulset/db,k8s-agents=staging=ks/hub")
		if err != nil {
			t.Fatal(err)
		}
		if len(specs) != 2 || specs[0].Kind != "statefulset" || specs[1].Kind != "deployment" {
			t.Fatalf("unexpected specs: %+v", specs)
		}
		if specs[1].Repo != "k8s-agents" || specs[1].Environment != "staging" || specs[1].Namespace != "ks" || specs[1].Name != "hub" {
			t.Errorf("pair shorthand: %+v", specs[1])
		}
	})
	t.Run("empty", func(t *testing.T) {
		specs, err := parseDeployWatchSpecs("   ")
		if err != nil || len(specs) != 0 {
			t.Fatalf("empty value must parse to no specs: %v %+v", err, specs)
		}
	})
	t.Run("rejects malformed", func(t *testing.T) {
		for _, bad := range []string{
			"org/repo=prod=apps",                     // missing kind/name part
			"org/repo=prod=apps/deployment/db/extra", // too many slash parts
			"org/repo=apps/deployment/db",            // missing environment
			`=prod=apps/deployment/db`,               // empty repo
			`org/repo==apps/deployment/db`,           // empty environment
			`[{"repo":"org/repo","environment":"prod","namespace":"apps","kind":"pod","name":"x"}]`, // unknown kind
			`{"org/repo":{"environment":"prod"}}`,                                                   // missing namespace/name
		} {
			if _, err := parseDeployWatchSpecs(bad); err == nil {
				t.Errorf("expected rejection of %q", bad)
			}
		}
	})
}

// TestParseHubRole covers the --role flag parsing/validation (issue #520):
// the default/empty value preserves today's single-process startup path
// ("all"), the two split roles parse case-insensitively with surrounding
// whitespace tolerated, and anything else is a startup error.
func TestParseHubRole(t *testing.T) {
	t.Parallel()
	valid := []struct {
		raw  string
		want string
	}{
		{"", "all"},                // flag default: today's behavior, unchanged
		{"all", "all"},             // explicit all
		{"  ALL  ", "all"},         // case-insensitive + trimmed
		{"web", "web"},             // stateless reader role
		{" ingEstor ", "ingestor"}, // writer role
	}
	for _, tc := range valid {
		got, err := parseHubRole(tc.raw)
		if err != nil || got != tc.want {
			t.Errorf("parseHubRole(%q) = %q, %v; want %q, nil", tc.raw, got, err, tc.want)
		}
	}
	for _, bad := range []string{"readers", "writer", "web-ingestor", "none"} {
		if got, err := parseHubRole(bad); err == nil {
			t.Errorf("parseHubRole(%q) = %q, nil; want error", bad, got)
		}
	}
}

// offlineK8sClients builds throwaway (never-dialed) typed + dynamic clients
// so the k8s-mode role wiring is testable without a cluster.
func offlineK8sClients(t *testing.T) func() (*kubernetes.Clientset, dynamic.Interface, error) {
	t.Helper()
	return func() (*kubernetes.Clientset, dynamic.Interface, error) {
		cfg := &rest.Config{Host: "http://127.0.0.1:1"}
		clientset, err := kubernetes.NewForConfig(cfg)
		if err != nil {
			t.Fatalf("build typed client: %v", err)
		}
		dyn, err := dynamic.NewForConfig(cfg)
		if err != nil {
			t.Fatalf("build dynamic client: %v", err)
		}
		return clientset, dyn, nil
	}
}

// TestRoleWiringSpawnerAndEgress covers the issue-#525 role gate: --role=web
// is the interactive-session + live-proxy tier and wires a non-nil Spawner
// plus the EgressGrant client (k8s mode), while --role=ingestor wires
// neither (no Spawner, no k8s clients, no grant decisions); --role=all is
// unchanged. The token lookups and grant namespaces follow the same gate.
func TestRoleWiringSpawnerAndEgress(t *testing.T) {
	t.Parallel()
	onlyValidPodCfg := func() (k8s.PodConfig, error) {
		return k8s.PodConfig{Namespace: "sessions", ImageRepository: "reg/img", EgressBackend: "envoy"}, nil
	}

	t.Run("local mode", func(t *testing.T) {
		localCfg := hub.LocalSpawnerConfig{SessiondBin: "pi-sessiond", WorkRoot: t.TempDir()}
		for _, role := range []string{"all", "web"} {
			wiring, err := buildSpawnerAndEgress(role, "local", localCfg, nil, nil, nil, "", "sessions")
			if err != nil {
				t.Fatalf("role=%s: %v", role, err)
			}
			if wiring.spawner == nil {
				t.Fatalf("role=%s: must build a LocalSpawner (web serves the interactive surface, issue #525)", role)
			}
			if _, ok := wiring.spawner.(*hub.LocalSpawner); !ok {
				t.Errorf("role=%s: want *hub.LocalSpawner, got %T", role, wiring.spawner)
			}
			// Local mode wires no k8s clients and no EgressGrant surface.
			if wiring.clientset != nil || wiring.egressGrantClient != nil || wiring.egressGrantNSs != nil {
				t.Errorf("role=%s: local mode must wire no k8s/egress surfaces, got %+v", role, wiring)
			}
			if wiring.tokenLookup != nil || wiring.rpcTokenLookup != nil || wiring.analystTokenLookup != nil {
				t.Errorf("role=%s: local mode must wire no token lookups", role)
			}
		}
		wiring, err := buildSpawnerAndEgress("ingestor", "local", localCfg, nil, nil, nil, "", "sessions")
		if err != nil {
			t.Fatalf("role=ingestor: %v", err)
		}
		if wiring.spawner != nil || wiring.clientset != nil || wiring.egressGrantClient != nil ||
			wiring.tokenLookup != nil || wiring.rpcTokenLookup != nil || wiring.analystTokenLookup != nil || wiring.egressGrantNSs != nil {
			t.Errorf("role=ingestor must wire neither a Spawner nor k8s/egress surfaces, got %+v", wiring)
		}
	})

	t.Run("k8s mode", func(t *testing.T) {
		for _, role := range []string{"all", "web"} {
			wiring, err := buildSpawnerAndEgress(role, "k8s", hub.LocalSpawnerConfig{}, offlineK8sClients(t), onlyValidPodCfg, func(string) {}, "grant-a , grant-b ,,", "sessions")
			if err != nil {
				t.Fatalf("role=%s: %v", role, err)
			}
			if wiring.spawner == nil {
				t.Fatalf("role=%s: must build a PodSpawner (web serves the interactive surface, issue #525)", role)
			}
			if wiring.clientset == nil || wiring.egressGrantClient == nil {
				t.Fatalf("role=%s: must wire the k8s client + EgressGrant client, got clientset=%v dyn=%v", role, wiring.clientset != nil, wiring.egressGrantClient != nil)
			}
			if wiring.tokenLookup == nil || wiring.rpcTokenLookup == nil || wiring.analystTokenLookup == nil {
				t.Errorf("role=%s: must wire the token lookups (token=%v rpc=%v analyst=%v)", role, wiring.tokenLookup != nil, wiring.rpcTokenLookup != nil, wiring.analystTokenLookup != nil)
			}
			if len(wiring.egressGrantNSs) != 2 || wiring.egressGrantNSs[0] != "grant-a" || wiring.egressGrantNSs[1] != "grant-b" {
				t.Errorf("role=%s: want egress namespaces [grant-a grant-b], got %v", role, wiring.egressGrantNSs)
			}
		}
		// Empty grant-namespace list defaults to the sandbox namespace.
		wiring, err := buildSpawnerAndEgress("web", "k8s", hub.LocalSpawnerConfig{}, offlineK8sClients(t), onlyValidPodCfg, nil, "  ", "sessions")
		if err != nil {
			t.Fatalf("role=web: %v", err)
		}
		if len(wiring.egressGrantNSs) != 1 || wiring.egressGrantNSs[0] != "sessions" {
			t.Errorf("empty grant namespaces must default to [sessions], got %v", wiring.egressGrantNSs)
		}
		// The ingestor must not build any client: the client builder must
		// never even be called.
		buildCalled := false
		podCalled := false
		wiring, err = buildSpawnerAndEgress("ingestor", "k8s", hub.LocalSpawnerConfig{},
			func() (*kubernetes.Clientset, dynamic.Interface, error) {
				buildCalled = true
				return offlineK8sClients(t)()
			},
			func() (k8s.PodConfig, error) { podCalled = true; return onlyValidPodCfg() },
			nil, "grant-a", "sessions")
		if err != nil {
			t.Fatalf("role=ingestor: %v", err)
		}
		if buildCalled || podCalled {
			t.Errorf("role=ingestor must not construct k8s clients or pod config (client=%t pod=%t)", buildCalled, podCalled)
		}
		if wiring.spawner != nil || wiring.clientset != nil || wiring.egressGrantClient != nil ||
			wiring.tokenLookup != nil || wiring.rpcTokenLookup != nil || wiring.analystTokenLookup != nil || wiring.egressGrantNSs != nil {
			t.Errorf("role=ingestor must wire neither a Spawner nor k8s/egress surfaces, got %+v", wiring)
		}
	})

	t.Run("unsupported spawner mode fails", func(t *testing.T) {
		if _, err := buildSpawnerAndEgress("all", "docker", hub.LocalSpawnerConfig{}, nil, nil, nil, "", "sessions"); err == nil {
			t.Fatal("expected an error for an unsupported --spawner value")
		}
		if _, err := buildSpawnerAndEgress("web", "", hub.LocalSpawnerConfig{}, nil, nil, nil, "", "sessions"); err == nil {
			t.Fatal("expected an error for an empty --spawner value")
		}
	})
}

// TestStartReconcileLoop covers the issue-#525 review finding: a role=web
// replica that crashes mid-provision would otherwise strand sessions at
// "starting" until a later boot settles them, so web re-runs the
// grace-windowed sweep on a timer. The loop must invoke the sweep with the
// configured grace on every tick and stop when the stop channel closes.
func TestStartReconcileLoop(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var gotGraces []time.Duration
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		startReconcileLoop(func(grace time.Duration) {
			mu.Lock()
			defer mu.Unlock()
			gotGraces = append(gotGraces, grace)
		}, 5*time.Millisecond, webReconcileGrace, stop)
		close(done)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(gotGraces)
		mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("reconcile loop only ran %d sweep(s) in 2s, want >= 2", n)
		}
		time.Sleep(time.Millisecond)
	}

	close(stop)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("startReconcileLoop did not return after the stop channel closed")
	}

	mu.Lock()
	defer mu.Unlock()
	for _, g := range gotGraces {
		if g != webReconcileGrace {
			t.Fatalf("sweep invoked with grace %v, want webReconcileGrace (%v)", g, webReconcileGrace)
		}
	}
}

// sweepSpawner is a minimal hub.Spawner whose liveness is set per session id;
// it backs the newReconcileSweep test.
type sweepSpawner struct {
	mu      sync.Mutex
	running map[string]bool
}

func (s *sweepSpawner) Spawn(context.Context, hub.SpawnSpec) (string, error) {
	return "", errors.New("not implemented")
}
func (s *sweepSpawner) Endpoint(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running[id] {
		return "http://127.0.0.1:9", true
	}
	return "", false
}
func (s *sweepSpawner) Running(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running[id]
}
func (s *sweepSpawner) WaitExit(context.Context, string) {}
func (s *sweepSpawner) Stop(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.running, id)
	return nil
}
func (s *sweepSpawner) CloseAll() error { return nil }
func (s *sweepSpawner) setRunning(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.running[id] = true
}

// TestNewReconcileSweep pins the wiring the boot path and the periodic
// role=web loop share (issue #525 review): one closure must run BOTH the
// stranded-"starting" settle and the live-session ("active" with no sandbox)
// downgrade, each with the same grace window.
func TestNewReconcileSweep(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := state.NewBlobStateStore(store)
	sp := &sweepSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: sp, StateStore: st})

	ctx := context.Background()
	old := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)
	for id, status := range map[string]sessions.Status{
		"stale-starting": sessions.StatusStarting,
		"orphan-active":  sessions.StatusActive,
		"live-active":    sessions.StatusActive,
	} {
		meta := &sessions.Metadata{SessionID: id, Status: status, StartedAt: old, UpdatedAt: old}
		if err := st.Save(ctx, meta); err != nil {
			t.Fatal(err)
		}
	}
	sp.setRunning("live-active")

	newReconcileSweep(srv)(0)

	for id, want := range map[string]sessions.Status{
		"stale-starting": sessions.StatusPaused,
		"orphan-active":  sessions.StatusPaused,
		"live-active":    sessions.StatusActive,
	} {
		meta, err := st.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if meta.Status != want {
			t.Fatalf("%s reconciled to %q, want %q", id, meta.Status, want)
		}
	}
}

// TestSlackSocketEnabledWiring covers the issue #533 activation gate: the
// Slack Socket Mode inbound listener must be inert unless BOTH the app token
// and a target channel are configured, and must never run on --role=web
// (multiple web replicas would each open a socket and duplicate commands).
// With nothing configured the listener is not merely quiet — New returns no
// listener at all, so no goroutine and no outbound traffic can start.
func TestSlackSocketEnabledWiring(t *testing.T) {
	cases := []struct {
		name     string
		role     string
		appToken string
		channel  string
		want     bool
	}{
		{"unset env defaults stay inert", "all", "", "", false},
		{"whitespace env values stay inert", "all", "  ", " ", false},
		{"app token alone is not enough", "all", "xapp-x", "", false},
		{"channel alone is not enough", "all", "", "C1", false},
		{"role=all enables", "all", "xapp-x", "C1", true},
		{"role=ingestor enables", "ingestor", "xapp-x", "C1", true},
		{"role=web never enables", "web", "xapp-x", "C1", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := slackSocketEnabled(tc.role, tc.appToken, tc.channel); got != tc.want {
				t.Fatalf("slackSocketEnabled(%q, %q, %q) = %v, want %v", tc.role, tc.appToken, tc.channel, got, tc.want)
			}
		})
	}
	// The inert default is airtight: even with a transport wired, an
	// unconfigured listener cannot be built.
	l, err := slackbot.New(slackbot.Config{})
	if err != nil || l != nil {
		t.Fatalf("slackbot.New(unconfigured) = (%v, %v), want (nil, nil)", l, err)
	}
}

// TestSlackDraftSelectorWiring pins the issue #656 review wiring gap: the
// DraftSelector that startSlackSocketListener hands to slackbot.New is
// srv.Dispatch() — a *hub.DispatchClient — and the reaction path only
// submits when that value satisfies slackbot.DraftFingerprintSubmitter. A
// DispatchClient without SubmitPlannerDraftsSelectedVerified would fail the
// runtime type assertion in reactions.go and dead-code every draft-message
// reaction in production.
func TestSlackDraftSelectorWiring(t *testing.T) {
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store})
	// Mirrors the production wiring in startSlackSocketListener exactly.
	dispatch := srv.Dispatch()
	var selector slackbot.DraftSubsetSubmitter = dispatch
	verifier, ok := selector.(slackbot.DraftFingerprintSubmitter)
	if !ok {
		t.Fatal("srv.Dispatch() (the DraftSelector passed to slackbot.New) must satisfy slackbot.DraftFingerprintSubmitter; reaction submission would fail closed")
	}
	// And the verifier really drives the verified seam: an empty call fails
	// closed with the server's validation error rather than silently
	// submitting unverified.
	if _, err := verifier.SubmitPlannerDraftsSelectedVerified(context.Background(), "nope", "", nil, nil); err == nil {
		t.Fatal("SubmitPlannerDraftsSelectedVerified(nil, nil) must fail closed")
	}
}

// TestSlackThreadRoutingWarning covers the issue #533/#504 integration gap:
// when the Slack Socket Mode inbound listener shares the notifier's thread
// store, a webhook-only notifier or a mismatched --notify-slack-channel
// makes the notifier re-root /plan threads and overwrite the mapping. The
// startup warning must fire for those configurations and stay quiet for
// coherent ones.
func TestSlackThreadRoutingWarning(t *testing.T) {
	cases := []struct {
		name          string
		listener      string
		webhookURL    string
		botToken      string
		notifyChannel string
		wantWarn      bool
	}{
		{"no notifier configured", "C1", "", "", "", false},
		{"aligned bot-token notifier", "C1", "", "xoxb-x", "C1", false},
		{"bot token without channel stays quiet", "C1", "", "xoxb-x", "", false},
		{"mismatched channels warn", "C1", "", "xoxb-x", "C2", true},
		{"whitespace-tolerant match", " C1 ", "", "xoxb-x", "C1", false},
		{"webhook-only notifier warns", "C1", "https://hooks.slack.example/x", "", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			warn := slackThreadRoutingWarning(tc.listener, tc.webhookURL, tc.botToken, tc.notifyChannel)
			if (warn != "") != tc.wantWarn {
				t.Fatalf("slackThreadRoutingWarning(%q, %q, %q, %q) = %q, wantWarn=%v", tc.listener, tc.webhookURL, tc.botToken, tc.notifyChannel, warn, tc.wantWarn)
			}
		})
	}
}

// TestValidateRepoScopeFlags verifies the issue #583 startup fail-fast checks
// for --auth-repo-scope: when disabled nothing is required; when enabled both
// --auth-mode=proxy-headers and the GitHub App installation token provider
// must be configured. Issue #627: --role=ingestor is exempt from the
// proxy-headers precondition (no browser traffic) but keeps the token-provider
// requirement.
func TestValidateRepoScopeFlags(t *testing.T) {
	cases := []struct {
		name             string
		repoScope        bool
		hubRole          string
		authMode         string
		hasTokenProvider bool
		wantErr          string
	}{
		{name: "disabled allows auth=none without app", repoScope: false, hubRole: "all", authMode: "none", hasTokenProvider: false, wantErr: ""},
		{name: "enabled rejects auth=none", repoScope: true, hubRole: "all", authMode: "none", hasTokenProvider: true, wantErr: "proxy-headers"},
		{name: "enabled rejects empty authMode", repoScope: true, hubRole: "web", authMode: "", hasTokenProvider: true, wantErr: "proxy-headers"},
		{name: "enabled rejects missing token provider", repoScope: true, hubRole: "all", authMode: "proxy-headers", hasTokenProvider: false, wantErr: "token provider"},
		{name: "enabled accepts proxy-headers plus app", repoScope: true, hubRole: "all", authMode: "PROXY-HEADERS", hasTokenProvider: true, wantErr: ""},
		// Issue #627: the ingestor serves no browser traffic (identities come
		// from SLACK_USER_MAP), so it is exempt from the proxy-headers
		// precondition but keeps the token-provider requirement.
		{name: "ingestor exempts proxy-headers with token provider", repoScope: true, hubRole: "ingestor", authMode: "none", hasTokenProvider: true, wantErr: ""},
		{name: "ingestor still rejects missing token provider", repoScope: true, hubRole: "ingestor", authMode: "none", hasTokenProvider: false, wantErr: "token provider"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRepoScopeFlags(tc.repoScope, tc.hubRole, tc.authMode, tc.hasTokenProvider)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("validateRepoScopeFlags(%v, %q, %q, %v) = %v, want nil", tc.repoScope, tc.hubRole, tc.authMode, tc.hasTokenProvider, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("validateRepoScopeFlags(%v, %q, %q, %v) = %v, want error containing %q", tc.repoScope, tc.hubRole, tc.authMode, tc.hasTokenProvider, err, tc.wantErr)
			}
		})
	}
}

// TestSlackLLMEnabled covers the issue #595 opt-in gate: both the notifier
// Slackifier and the inbound submit-intent router stay fully disabled (no
// goroutine work, no outbound HTTP) unless an endpoint AND a model are set.
func TestSlackLLMEnabled(t *testing.T) {
	cases := []struct {
		endpoint, model string
		want            bool
	}{
		{"", "", false},
		{"http://ai-gateway.svc:8080/v1", "", false},
		{"", "llama-3.1", false},
		{"   ", "llama-3.1", false},
		{"http://ai-gateway.svc:8080/v1", "  ", false},
		{"http://ai-gateway.svc:8080/v1", "llama-3.1", true},
	}
	for _, tc := range cases {
		if got := slackLLMEnabled(tc.endpoint, tc.model); got != tc.want {
			t.Fatalf("slackLLMEnabled(%q, %q) = %v, want %v", tc.endpoint, tc.model, got, tc.want)
		}
	}
}

// slackLLMStubDispatcher is the minimal slackbot.Dispatcher for the
// wiring-error test (New fails before dispatch is ever used).
type slackLLMStubDispatcher struct{}

func (slackLLMStubDispatcher) CreateSession(context.Context, hub.DispatchCreateRequest) (*sessions.Metadata, error) {
	return nil, errors.New("not reached")
}

func (slackLLMStubDispatcher) PromptSession(context.Context, string, string) error {
	return errors.New("not reached")
}

func (slackLLMStubDispatcher) ResumeSession(context.Context, string) error {
	return errors.New("not reached")
}

func (slackLLMStubDispatcher) CloseSession(context.Context, string) error {
	return errors.New("not reached")
}

func (slackLLMStubDispatcher) PauseSession(context.Context, string) error {
	return errors.New("not reached")
}

// TestSlackLLMTokenNeverQuoted: a malformed LLM endpoint degrades to
// routing-disabled (never a fatal New error, and never a token leak — the
// endpoint is not a secret, but the bearer token must never be quoted in
// logs or errors; issue #595 review).
func TestSlackLLMTokenNeverQuoted(t *testing.T) {
	var logMu sync.Mutex
	var logBuf strings.Builder
	l, err := slackbot.New(slackbot.Config{
		AppToken:    "xapp-x",
		Channel:     "C1",
		Dispatch:    slackLLMStubDispatcher{},
		LLMEndpoint: "not-an-endpoint",
		LLMModel:    "m",
		LLMToken:    "sk-super-secret-token",
		Logf: func(format string, args ...any) {
			logMu.Lock()
			defer logMu.Unlock()
			logBuf.WriteString(fmt.Sprintf(format, args...) + "\n")
		},
	})
	if err != nil {
		t.Fatalf("slackbot.New with an invalid LLM endpoint must degrade, not fail: %v", err)
	}
	if l == nil {
		t.Fatal("New returned nil listener for a degraded (still enabled) config")
	}
	logMu.Lock()
	defer logMu.Unlock()
	logged := logBuf.String()
	if !strings.Contains(logged, "submit-intent routing disabled") {
		t.Fatalf("missing degradation warning log: %q", logged)
	}
	if strings.Contains(logged, "sk-super-secret-token") {
		t.Fatalf("degradation log quotes the LLM token: %q", logged)
	}
}

// TestParseSlackUserMap covers the issue #870 bootstrap-seeding parse of
// the static --slack-user-map value: valid pairs map Slack member IDs to
// GitHub logins; malformed entries (missing colon, empty side) are skipped
// with a warning instead of failing startup (seeding is best-effort; the
// listener parses the same value strictly at its own layer).
func TestParseSlackUserMap(t *testing.T) {
	t.Parallel()
	var logMu sync.Mutex
	var logBuf strings.Builder
	old := log.Writer()
	log.SetOutput(&errWriter{mu: &logMu, buf: &logBuf})
	defer log.SetOutput(old)

	got := parseSlackUserMap("U1:alice, U2:bob ,bogus,U4:, :eve")
	if len(got) != 2 || got["U1"] != "alice" || got["U2"] != "bob" {
		t.Fatalf("parseSlackUserMap = %v, want {U1:alice U2:bob}", got)
	}
	logMu.Lock()
	defer logMu.Unlock()
	for _, want := range []string{"bogus", "U4:", ":eve"} {
		if !strings.Contains(logBuf.String(), want) {
			t.Fatalf("missing malformed-entry warning for %q in %q", want, logBuf.String())
		}
	}
}

// TestBuildBootstrapUsers covers the issue #870 seed assembly: admins are
// seeded as admin, allowedUsers as member (admins win on case-insensitive
// dedup), and Slack map entries carry both identities — with at most one
// Slack id per login and a deterministic seed order.
func TestBuildBootstrapUsers(t *testing.T) {
	t.Parallel()
	seeds := buildBootstrapUsers(
		[]string{" Alice "},
		[]string{"bob", "alice"},
		map[string]string{"U2": "dave", "U1": "carol", "U3": "dave"},
	)
	if len(seeds) != 4 {
		t.Fatalf("seeds = %+v, want 4 entries (alice admin, bob member, carol, dave)", seeds)
	}
	// Order: admins first, then allowed, then the Slack entries by uid.
	if seeds[0].GitHubLogin != "Alice" || seeds[0].Role != state.UserRoleAdmin || seeds[0].AddedBy != "bootstrap" {
		t.Fatalf("seed[0] = %+v, want Alice as admin stamped bootstrap", seeds[0])
	}
	if seeds[1].GitHubLogin != "bob" || seeds[1].Role != state.UserRoleMember {
		t.Fatalf("seed[1] = %+v, want bob as member", seeds[1])
	}
	if seeds[2].GitHubLogin != "carol" || seeds[2].SlackUserID != "U1" || seeds[2].Role != state.UserRoleMember {
		t.Fatalf("seed[2] = %+v, want carol member with U1", seeds[2])
	}
	// Two Slack ids for one login: the first (by uid) wins, the duplicate
	// is dropped so the atomic seed batch cannot fail on an identity conflict.
	if seeds[3].GitHubLogin != "dave" || seeds[3].SlackUserID != "U2" {
		t.Fatalf("seed[3] = %+v, want dave with U2 only", seeds[3])
	}

	// The seed must be accepted by the store twice (idempotent) and resolve
	// by both identities case-insensitively.
	users := state.NewMemoryUserStore()
	for range 2 {
		if err := users.UpsertBootstrapUsers(context.Background(), seeds); err != nil {
			t.Fatalf("UpsertBootstrapUsers: %v", err)
		}
	}
	listed, err := users.ListUsers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 4 {
		t.Fatalf("ListUsers = %d, want 4 (seeding is idempotent)", len(listed))
	}
	if u, err := users.LookupByGitHub(context.Background(), "ALICE"); err != nil || u.Role != state.UserRoleAdmin {
		t.Fatalf("LookupByGitHub(ALICE) = %+v, %v, want admin", u, err)
	}
	if u, err := users.LookupBySlack(context.Background(), "U2"); err != nil || u.GitHubLogin != "dave" {
		t.Fatalf("LookupBySlack(U2) = %+v, %v, want dave", u, err)
	}

	// An existing admin is never downgraded by a repeated member-role seed.
	if err := users.UpsertBootstrapUsers(context.Background(), []state.User{{GitHubLogin: "alice", Role: state.UserRoleMember, AddedBy: "bootstrap"}}); err != nil {
		t.Fatal(err)
	}
	if u, _ := users.LookupByGitHub(context.Background(), "alice"); u.Role != state.UserRoleAdmin {
		t.Fatalf("alice role = %q after member re-seed, want admin (no downgrade)", u.Role)
	}
}

// TestSeedBootstrapUsersBatchConflictFallsBackPerEntry covers the
// issue #870 review fix: a seed entry whose Slack user id is already
// held by a *different* store row (e.g. the operator re-maps U2 from
// bob to carol in --slack-user-map) fails the atomic batch wholesale;
// the per-entry fallback must still seed the adminUsers admin floor and
// the conflicting entry's login+role leg — dropping only the conflicting
// Slack attachment — while leaving the pre-existing row untouched.
func TestSeedBootstrapUsersBatchConflictFallsBackPerEntry(t *testing.T) {
	t.Parallel()
	var logMu sync.Mutex
	var logBuf strings.Builder
	old := log.Writer()
	log.SetOutput(&errWriter{mu: &logMu, buf: &logBuf})
	defer log.SetOutput(old)

	users := state.NewMemoryUserStore()
	if _, err := users.CreateUser(context.Background(), &state.User{GitHubLogin: "bob", Role: state.UserRoleMember, SlackUserID: "U2", AddedBy: "manual"}); err != nil {
		t.Fatal(err)
	}
	// The batch [alice admin, carol member+U2] fails: U2 belongs to bob.
	seedBootstrapUsers(users, []string{"alice"}, nil, "U2:carol")

	if u, err := users.LookupByGitHub(context.Background(), "alice"); err != nil || u.Role != state.UserRoleAdmin {
		t.Fatalf("alice = %+v, %v, want admin (the admin floor survives a batch conflict)", u, err)
	}
	if u, err := users.LookupByGitHub(context.Background(), "carol"); err != nil || u.Role != state.UserRoleMember || u.SlackUserID != "" {
		t.Fatalf("carol = %+v, %v, want member seeded without the conflicting slack id", u, err)
	}
	if u, err := users.LookupBySlack(context.Background(), "U2"); err != nil || u.GitHubLogin != "bob" {
		t.Fatalf("LookupBySlack(U2) = %+v, %v, want the pre-existing bob row untouched", u, err)
	}
}

// TestSeedBootstrapUsersNilStoreIsNoop pins the DirStore/dev-mode contract
// (issue #870): seeding is a no-op without a UserStore.
func TestSeedBootstrapUsersNilStoreIsNoop(t *testing.T) {
	t.Parallel()
	seedBootstrapUsers(nil, []string{"alice"}, []string{"bob"}, "U1:carol")
}

// errWriter is a log.Writer double for asserting warning output.
type errWriter struct {
	mu  *sync.Mutex
	buf *strings.Builder
}

func (w *errWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}
