package k8s

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// EGR-14a (issue #406): gateway bearer tokens ride the in-pod Envoy
// credential-injection proxy, never the agent container.

func credProxyTestSpec() hub.SpawnSpec {
	return hub.SpawnSpec{
		SessionID:   "019dbbc7-3333-4444-5555-666677778888",
		SessionName: "cred-proxy-render",
		SessionKind: sessions.KindInteractive,
		Repo:        "wrossmorrow/k8s-agents",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
	}
}

func credProxyTestCfg() PodConfig {
	return PodConfig{
		EgressBackend:     EgressBackendEnvoy,
		GatewaySecretName: "agent-gateway-token",
	}
}

func credProxyTokenSecretName(t *testing.T) string {
	t.Helper()
	return TokenSecretName(credProxyTestSpec().SessionID)
}

func containerEnvVar(c corev1.Container, name string) (corev1.EnvVar, bool) {
	for _, e := range c.Env {
		if e.Name == name {
			return e, true
		}
	}
	return corev1.EnvVar{}, false
}

// TestGatewayCredentialProxyRender pins the proxied render: :10001
// credential_proxy listener + /gateway hop + SDS document in the bootstrap
// ConfigMap, egress-creds mounted in envoy only, no AGENT_GATEWAY_TOKEN in
// agent, AGENT_GATEWAY_URL rewritten with the base path preserved, and the
// gateway host dropped from NO_PROXY. (Issue #407 adds the /session-sink hop
// for the hub URL; this test's spec carries one.)
func TestGatewayCredentialProxyRender(t *testing.T) {
	cfg := credProxyTestCfg().WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	spec := credProxyTestSpec()

	// Bootstrap ConfigMap: credential proxy listener + hop + SDS document.
	cm, err := BuildEnvoyBootstrapConfigMap(cfg, spec)
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	bootstrap := cm.Data["envoy.yaml"]
	for _, want := range []string{
		"name: credential_proxy",
		"port_value: 10001",
		"address: 127.0.0.1",
		"name: cred_hop_gateway",
		"name: cred_up_gateway",
		"envoy.filters.http.credential_injector",
		"prefix: /gateway",
		"path: /gateway",
		"host_rewrite_literal: agent-router.ai-gateway.svc.cluster.local:8080",
		"prefix_rewrite: /v1",
		egresswire.DefaultCredentialSDSDir + "/" + egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug),
	} {
		if !strings.Contains(bootstrap, want) {
			t.Errorf("credential-proxied bootstrap missing %q", want)
		}
	}
	// v0.5.1 (upstream #347): exactly one one-resource DiscoveryResponse per
	// credentialed endpoint, keyed by sds-<slug>.yaml — never the old shared
	// multi-resource sds.yaml.
	gatewaySDSFile := egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug)
	sessionSinkSDSFile := egresswire.CredentialSDSFileForSlug(sessionSinkCredentialSlug)
	if _, ok := cm.Data["sds.yaml"]; ok {
		t.Errorf("bootstrap ConfigMap must not carry the legacy shared sds.yaml key (v0.5.1 per-endpoint layout)")
	}
	var sdsKeys []string
	for k := range cm.Data {
		if strings.HasPrefix(k, "sds-") {
			sdsKeys = append(sdsKeys, k)
		}
	}
	slices.Sort(sdsKeys)
	if !slices.Equal(sdsKeys, []string{egresswire.CredentialSDSFileForSlug(analystCredentialSlug), gatewaySDSFile, sessionSinkSDSFile}) {
		t.Fatalf("credential SDS keys = %v, want the kind-invariant [gateway session-sink analyst] set (issue #413)", sdsKeys)
	}
	sds, ok := cm.Data[gatewaySDSFile]
	if !ok {
		t.Fatalf("bootstrap ConfigMap missing the %s SDS document key", gatewaySDSFile)
	}
	if n := strings.Count(sds, "generic_secret"); n != 1 {
		t.Errorf("%s must hold a single-resource DiscoveryResponse (1 generic_secret), got %d:\n%s", gatewaySDSFile, n, sds)
	}
	for _, want := range []string{"resources:", "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret", "generic_secret", "agent-gateway-token", egresswire.DefaultCredentialSDSDir + "/gateway-token"} {
		if !strings.Contains(sds, want) {
			t.Errorf("credential SDS document missing %q: %q", want, sds)
		}
	}
	// Issue #413: the endpoint set is kind-invariant, so the shared CM also
	// carries the analyst SDS document for interactive spawns, and no SDS
	// document may leak a per-session Secret name.
	analystSDSFile := egresswire.CredentialSDSFileForSlug(analystCredentialSlug)
	for key, doc := range cm.Data {
		if strings.HasPrefix(key, "sds-") && strings.Contains(doc, spec.SessionID) {
			t.Errorf("%s must not embed the per-session Secret name (issue #413 shared-CM stability): %q", key, doc)
		}
	}

	// Pod: egress-creds volume shape + envoy-only mount discipline.
	pod := BuildSandboxPod(cfg, spec)
	credVol := findVolume(pod.Spec.Volumes, credentialVolumeName)
	if credVol == nil || credVol.Projected == nil || len(credVol.Projected.Sources) != 3 {
		t.Fatalf("egress-creds projected volume missing or malformed: %+v", credVol)
	}
	secretSrcs := map[string]*corev1.SecretProjection{}
	var cmSrc *corev1.ConfigMapProjection
	for _, src := range credVol.Projected.Sources {
		if src.Secret != nil {
			secretSrcs[src.Secret.Name] = src.Secret
		}
		if src.ConfigMap != nil {
			cmSrc = src.ConfigMap
		}
	}
	gwProj, ok := secretSrcs["agent-gateway-token"]
	if !ok || len(gwProj.Items) != 1 || gwProj.Items[0].Key != "token" || gwProj.Items[0].Path != "gateway-token" {
		t.Errorf("egress-creds gateway secret projection mismatch: %+v", gwProj)
	}
	sinkProj, ok := secretSrcs[credProxyTokenSecretName(t)]
	if !ok || len(sinkProj.Items) != 1 || sinkProj.Items[0].Key != "token" || sinkProj.Items[0].Path != "session-sink-token" {
		t.Errorf("egress-creds session-sink secret projection mismatch: %+v", sinkProj)
	}
	if cmSrc == nil || cmSrc.Name != cfg.EnvoyBootstrapConfigMapName || len(cmSrc.Items) != 3 {
		t.Errorf("egress-creds ConfigMap projection mismatch: %+v", cmSrc)
	} else {
		items := map[string]string{}
		for _, it := range cmSrc.Items {
			items[it.Key] = it.Path
		}
		for _, f := range []string{gatewaySDSFile, sessionSinkSDSFile, analystSDSFile} {
			if items[f] != f {
				t.Errorf("egress-creds ConfigMap projection missing %s item: %+v", f, cmSrc.Items)
			}
		}
	}
	// Issue #413: the interactive pod projects every shared SDS document but
	// NOT the analyst bearer file — its per-session Secret carries no
	// analyst-token key, so a non-optional item for it would wedge the pod.
	for _, src := range credVol.Projected.Sources {
		if src.Secret != nil {
			for _, it := range src.Secret.Items {
				if it.Path == "analyst-analyst-token" {
					t.Errorf("interactive render must not project the analyst-token key (absent from the per-session Secret): %+v", src.Secret)
				}
			}
		}
	}
	mounts := 0
	for _, c := range append(slices.Clone(pod.Spec.InitContainers), pod.Spec.Containers...) {
		for _, m := range c.VolumeMounts {
			if m.Name != credentialVolumeName {
				continue
			}
			mounts++
			if c.Name != "envoy" {
				t.Errorf("egress-creds mounted in %q; credential-proxy creds must ONLY mount in envoy", c.Name)
			} else if m.MountPath != egresswire.DefaultCredentialSDSDir || !m.ReadOnly {
				t.Errorf("egress-creds must mount read-only at %s in envoy, got %+v", egresswire.DefaultCredentialSDSDir, m)
			}
		}
	}
	if mounts != 1 {
		t.Errorf("egress-creds mount count = %d, want 1 (envoy only)", mounts)
	}

	// Agent container: no bearer env, rewritten URL with /v1 preserved and
	// no double slash, gateway host out of NO_PROXY. The hub host also leaves
	// NO_PROXY now: SESSION_HUB_URL points at the loopback /session-sink hop
	// (already in the bypass set), nothing dials the hub host directly.
	agent := pod.Spec.Containers[0]
	if _, found := containerEnvVar(agent, "AGENT_GATEWAY_TOKEN"); found {
		t.Errorf("AGENT_GATEWAY_TOKEN must not ride the agent container when the credential proxy is active")
	}
	gw, _ := containerEnvVar(agent, "AGENT_GATEWAY_URL")
	if gw.Value != egresswire.CredentialProxyBaseURL+"/gateway/v1" {
		t.Errorf("AGENT_GATEWAY_URL = %q, want %q", gw.Value, egresswire.CredentialProxyBaseURL+"/gateway/v1")
	}
	if strings.Contains(gw.Value, "//gateway") || strings.Contains(gw.Value, "agent-router") {
		t.Errorf("rewritten AGENT_GATEWAY_URL must preserve /v1 with no double slash and no original host: %q", gw.Value)
	}
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		ev, _ := containerEnvVar(agent, key)
		if strings.Contains(ev.Value, "agent-router") {
			t.Errorf("%s must drop the gateway host when the credential proxy is active: %q", key, ev.Value)
		}
		if !strings.Contains(ev.Value, "127.0.0.1") {
			t.Errorf("%s must keep loopback in the bypass set: %q", key, ev.Value)
		}
		if strings.Contains(ev.Value, "session-hub.session-system.svc.cluster.local") {
			t.Errorf("%s must drop the hub host when the session-sink proxy is active: %q", key, ev.Value)
		}
	}
}

// TestGatewayCredentialProxyStrictNoOpWithoutSecret pins the no-op contract:
// with no gateway Secret and no hub URL the bootstrap is byte-identical to
// the shared template, no egress-creds volume exists, and the agent keeps the
// original AGENT_GATEWAY_URL + NO_PROXY gateway host and the legacy
// SESSION_HUB_TOKEN SecretRef env. A non-empty hub URL DOES activate the
// session-sink hop (issue #407), so the no-op render here uses a hub-less
// spec.
func TestGatewayCredentialProxyStrictNoOpWithoutSecret(t *testing.T) {
	cfg := PodConfig{EgressBackend: EgressBackendEnvoy, DynamicGrants: true}.WithDefaults()
	// Hub-less spec: no store to upload to, so no session-sink endpoint and
	// the legacy env-token shape for the (empty) hub URL is moot.
	noHubSpec := hub.SpawnSpec{SessionID: credProxyTestSpec().SessionID, SessionKind: sessions.KindInteractive, Repo: "wrossmorrow/k8s-agents"}
	cm, err := BuildEnvoyBootstrapConfigMap(cfg, noHubSpec)
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	if cm.Data["envoy.yaml"] != egresswire.DynamicBootstrapTemplate() {
		t.Errorf("tokenless envoy bootstrap must equal the shared template byte-for-byte (strict no-op)")
	}
	for k := range cm.Data {
		if strings.HasPrefix(k, "sds-") {
			t.Errorf("tokenless bootstrap ConfigMap must not carry any credential SDS document (found %s)", k)
		}
	}
	pod := BuildSandboxPod(cfg, noHubSpec)
	if findVolume(pod.Spec.Volumes, credentialVolumeName) != nil {
		t.Errorf("no egress-creds volume may exist without any credentialed endpoint")
	}
	agent := pod.Spec.Containers[0]
	gw, _ := containerEnvVar(agent, "AGENT_GATEWAY_URL")
	if gw.Value != cfg.GatewayEndpoint {
		t.Errorf("tokenless AGENT_GATEWAY_URL = %q, want the original %q", gw.Value, cfg.GatewayEndpoint)
	}
	noProxy, _ := containerEnvVar(agent, "NO_PROXY")
	if !strings.Contains(noProxy.Value, "agent-router.ai-gateway.svc.cluster.local") {
		t.Errorf("tokenless NO_PROXY must keep the gateway host: %q", noProxy.Value)
	}
	tok, found := containerEnvVar(agent, "SESSION_HUB_TOKEN")
	if !found || tok.ValueFrom == nil || tok.ValueFrom.SecretKeyRef == nil || tok.ValueFrom.SecretKeyRef.Key != "token" {
		t.Errorf("tokenless agent must keep the legacy SESSION_HUB_TOKEN SecretKeyRef env, got %+v", tok)
	}
	if _, found := containerEnvVar(agent, "PI_SESSIOND_TOKEN"); found {
		t.Errorf("tokenless agent must not carry PI_SESSIOND_TOKEN")
	}
}

// TestGatewayCredentialProxyBasePathPreserved pins the base-path discipline:
// a bare "/" normalizes to "" and no path suffix is dropped or doubled.
func TestGatewayCredentialProxyBasePathPreserved(t *testing.T) {
	cases := []struct {
		endpoint string
		wantURL  string
	}{
		{"http://gw.ai-gateway.svc.cluster.local:8080", egresswire.CredentialProxyBaseURL + "/gateway"},
		{"http://gw.ai-gateway.svc.cluster.local:8080/", egresswire.CredentialProxyBaseURL + "/gateway"},
		{"https://gw.ai-gateway.svc.cluster.local/v1/chat", egresswire.CredentialProxyBaseURL + "/gateway/v1/chat"},
		{"http://gw.ai-gateway.svc.cluster.local:8080/v1/", egresswire.CredentialProxyBaseURL + "/gateway/v1/"},
	}
	for _, tc := range cases {
		cfg := PodConfig{
			EgressBackend:     EgressBackendEnvoy,
			GatewaySecretName: "agent-gateway-token",
			GatewayEndpoint:   tc.endpoint,
		}
		pod := BuildSandboxPod(cfg.WithDefaults(), credProxyTestSpec())
		gw, _ := containerEnvVar(pod.Spec.Containers[0], "AGENT_GATEWAY_URL")
		if gw.Value != tc.wantURL {
			t.Errorf("endpoint %q -> AGENT_GATEWAY_URL = %q, want %q", tc.endpoint, gw.Value, tc.wantURL)
		}
		if strings.Contains(gw.Value, "://10001//") {
			t.Errorf("endpoint %q produced a double slash: %q", tc.endpoint, gw.Value)
		}
	}
}

// TestGatewayCredentialValidation pins the fail-closed guards: a credential
// Secret needs a usable http(s) gateway endpoint, and with EGR-01 gating
// enabled the gateway target must match what the rendered NetworkPolicy
// permits — loopback, or <svc>.<AIGatewayNamespace>.svc[.cluster.local]:8080
// (gated egress carries only raw CONNECT tunnels and cannot carry the
// per-request Authorization injection).
func TestGatewayCredentialValidation(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*PodConfig)
		wantErr bool
	}{
		{
			name:    "default endpoint passes with gating",
			mutate:  func(*PodConfig) {},
			wantErr: false,
		},
		{
			name: "loopback gateway passes with gating",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "http://127.0.0.1:9000/v1"
			},
			wantErr: false,
		},
		{
			name: "gateway-namespace gateway without cluster.local suffix passes",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "http://agent-router.ai-gateway.svc:8080/v1"
			},
			wantErr: false,
		},
		{
			name: "custom gateway namespace passes",
			mutate: func(c *PodConfig) {
				c.AIGatewayNamespace = "llm-system"
				c.GatewayEndpoint = "http://agent-router.llm-system.svc.cluster.local:8080/v1"
			},
			wantErr: false,
		},
		{
			name: "external gateway host fails with gating",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "https://api.openai.com/v1"
			},
			wantErr: true,
		},
		{
			name: "private .internal gateway host fails with gating",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "http://gateway.internal:8080/v1"
			},
			wantErr: true,
		},
		{
			name: "RFC1918 gateway IP fails with gating",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "http://10.0.5.7:8080/v1"
			},
			wantErr: true,
		},
		{
			name: "gateway-namespace host on port 443 fails (policy carries no :443 route)",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "https://agent-router.ai-gateway.svc.cluster.local:443/v1"
			},
			wantErr: true,
		},
		{
			name: "gateway-namespace host on implicit :80 fails (policy carries no :80 route)",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "http://agent-router.ai-gateway.svc.cluster.local/v1"
			},
			wantErr: true,
		},
		{
			name: "gateway in another namespace fails (policy scopes :8080 to AIGatewayNamespace)",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "http://gw.other-ns.svc.cluster.local:8080/v1"
			},
			wantErr: true,
		},
		{
			name: "gateway-namespace host fails when AIGatewayNamespace is customized",
			mutate: func(c *PodConfig) {
				c.AIGatewayNamespace = "llm-system"
				c.GatewayEndpoint = "http://agent-router.ai-gateway.svc.cluster.local:8080/v1"
			},
			wantErr: true,
		},
		{
			name: "unparseable endpoint fails with Secret set",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "not a url"
			},
			wantErr: true,
		},
		{
			name: "non-http scheme fails with Secret set",
			mutate: func(c *PodConfig) {
				c.GatewayEndpoint = "ftp://gw.ai-gateway.svc.cluster.local:8080/v1"
			},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := gatedEgressTestCfg().WithDefaults()
			tc.mutate(&cfg)
			if cfg.GatewaySecretName == "" {
				cfg.GatewaySecretName = "agent-gateway-token"
			}
			err := cfg.Validate()
			if tc.wantErr && err == nil {
				t.Fatalf("Validate() = nil, want error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// TestCredentialProxyGatedReachable pins the guard against the exact shape
// BuildSandboxNetworkPolicy permits for in-cluster gateway traffic: loopback
// on any port, or <svc>.<gatewayNamespace>.svc[.cluster.local] on tcp/8080
// only.
func TestCredentialProxyGatedReachable(t *testing.T) {
	cases := []struct {
		host string
		port int
		ns   string
		want bool
	}{
		{"127.0.0.1", 443, "ai-gateway", true},
		{"127.0.0.1", 9000, "ai-gateway", true},
		{"10.0.0.5", 8080, "ai-gateway", false},
		{"agent-router.ai-gateway.svc.cluster.local", 8080, "ai-gateway", true},
		{"agent-router.ai-gateway.svc", 8080, "ai-gateway", true},
		{"agent-router.ai-gateway.svc.cluster.local.", 8080, "ai-gateway", true},
		// Ports the NetworkPolicy does not route.
		{"agent-router.ai-gateway.svc.cluster.local", 443, "ai-gateway", false},
		{"agent-router.ai-gateway.svc.cluster.local", 80, "ai-gateway", false},
		{"agent-router.ai-gateway.svc.cluster.local", 0, "ai-gateway", false},
		// Other namespaces.
		{"gw.other-ns.svc.cluster.local", 8080, "ai-gateway", false},
		{"agent-router.ai-gateway.svc.cluster.local", 8080, "llm-system", false},
		{"agent-router.llm-system.svc.cluster.local", 8080, "llm-system", true},
		// Non cluster-service shapes.
		{"api.openai.com", 443, "ai-gateway", false},
		{"gateway.internal", 8080, "ai-gateway", false},
		{"ai-gateway.svc.cluster.local", 8080, "ai-gateway", false},
		{"agent-router.ai-gateway.svc.cluster.local.evil.example", 8080, "ai-gateway", false},
	}
	for _, tc := range cases {
		if got := credentialProxyGatedReachable(tc.host, tc.port, tc.ns); got != tc.want {
			t.Errorf("credentialProxyGatedReachable(%q, %d, %q) = %v, want %v", tc.host, tc.port, tc.ns, got, tc.want)
		}
	}
}

// TestSessionSinkCredentialProxyRender pins the EGR-14a issue #407 render:
// the archive-ingest hop through the credential proxy — SESSION_HUB_URL
// rewritten to the loopback /session-sink prefix (base path preserved),
// SESSION_HUB_TOKEN gone from the agent container, the daemon RPC bearer
// moved to PI_SESSIOND_TOKEN from the per-session Secret's rpc-token key,
// and the session-sink SDS document sourcing the token key from the
// per-session token Secret.
func TestSessionSinkCredentialProxyRender(t *testing.T) {
	cfg := credProxyTestCfg().WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	spec := credProxyTestSpec()

	cm, err := BuildEnvoyBootstrapConfigMap(cfg, spec)
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	bootstrap := cm.Data["envoy.yaml"]
	for _, want := range []string{
		"name: cred_hop_session-sink",
		"name: cred_up_session-sink",
		"prefix: /session-sink",
		"host_rewrite_literal: session-hub.session-system.svc.cluster.local:8787",
	} {
		if !strings.Contains(bootstrap, want) {
			t.Errorf("session-sink proxied bootstrap missing %q", want)
		}
	}
	sinkSDSFile := egresswire.CredentialSDSFileForSlug(sessionSinkCredentialSlug)
	sinkSDS, ok := cm.Data[sinkSDSFile]
	if !ok {
		t.Fatalf("bootstrap ConfigMap missing the %s SDS document key", sinkSDSFile)
	}
	// Issue #413: the SDS document carries the stable per-deployment secret
	// name, never the per-session Secret name (shared-CM stability).
	for _, want := range []string{"generic_secret", hubCredentialSDSName(sessionSinkCredentialSlug), egresswire.DefaultCredentialSDSDir + "/session-sink-token"} {
		if !strings.Contains(sinkSDS, want) {
			t.Errorf("session-sink SDS document missing %q: %q", want, sinkSDS)
		}
	}
	if strings.Contains(sinkSDS, TokenSecretName(spec.SessionID)) {
		t.Errorf("session-sink SDS document must not embed the per-session Secret name (issue #413): %q", sinkSDS)
	}
	if !strings.Contains(cm.Data["envoy.yaml"], hubCredentialSDSName(sessionSinkCredentialSlug)) {
		t.Errorf("bootstrap hop must reference the stable session-sink SDS secret name %q", hubCredentialSDSName(sessionSinkCredentialSlug))
	}

	pod := BuildSandboxPod(cfg, spec)
	agent := pod.Spec.Containers[0]
	if _, found := containerEnvVar(agent, "SESSION_HUB_TOKEN"); found {
		t.Errorf("SESSION_HUB_TOKEN must not ride the agent container when the session-sink proxy is active")
	}
	sink, _ := containerEnvVar(agent, "SESSION_HUB_URL")
	if sink.Value != egresswire.CredentialProxyBaseURL+"/session-sink" {
		t.Errorf("SESSION_HUB_URL = %q, want %q", sink.Value, egresswire.CredentialProxyBaseURL+"/session-sink")
	}
	if strings.Contains(sink.Value, "session-hub.") {
		t.Errorf("rewritten SESSION_HUB_URL must be loopback with no original host: %q", sink.Value)
	}
	rpc, found := containerEnvVar(agent, "PI_SESSIOND_TOKEN")
	if !found {
		t.Fatal("PI_SESSIOND_TOKEN missing from the agent container on the session-sink render")
	}
	if rpc.ValueFrom == nil || rpc.ValueFrom.SecretKeyRef == nil ||
		rpc.ValueFrom.SecretKeyRef.LocalObjectReference.Name != TokenSecretName(spec.SessionID) ||
		rpc.ValueFrom.SecretKeyRef.Key != "rpc-token" {
		t.Errorf("PI_SESSIOND_TOKEN must reference the per-session Secret's rpc-token key: %+v", rpc.ValueFrom)
	}

	// A hub URL with a base path keeps the path after the hop prefix.
	baseSpec := credProxyTestSpec()
	baseSpec.HubURL = "http://session-hub.session-system.svc.cluster.local/base/"
	basePod := BuildSandboxPod(cfg, baseSpec)
	if got, _ := containerEnvVar(basePod.Spec.Containers[0], "SESSION_HUB_URL"); got.Value != egresswire.CredentialProxyBaseURL+"/session-sink/base/" {
		t.Errorf("base-path SESSION_HUB_URL = %q, want the hop prefix + /base/ verbatim", got.Value)
	}
}

// Issue #683 + EGR-14a: a planner carrying a derived MCP bearer dials
// SESSION_HUB_MCP_URL (spec.HubURL) directly — /mcp is not one of the proxied
// credential endpoints — so the hub host must stay in NO_PROXY even when the
// session-sink hop is active. pi's proxy-aware fetch dispatcher honors
// NO_PROXY per request, so dropping the hub host there would route MCP calls
// through the envoy allowlist (no hub route) and 403 EGRESS_HOST_NOT_ALLOWED.
// A planner without a bearer (legacy mode) has no direct hub client, so the
// hub host still leaves NO_PROXY in sink mode.
func TestPlannerMCPBearerKeepsHubHostOutOfProxy(t *testing.T) {
	cfg := credProxyTestCfg().WithDefaults()
	hubHost := "session-hub.session-system.svc.cluster.local"
	base := hub.SpawnSpec{
		SessionID:   "sess-pl-sink",
		SessionName: "plan-issue",
		SessionKind: sessions.KindPlanner,
		Repo:        "wrossmorrow/k8s-agents",
		HubURL:      "http://" + hubHost + ":8787",
		HubToken:    "tok-planner",
	}

	// With an MCP bearer: hub host stays in NO_PROXY, ingest still rides the
	// loopback /session-sink hop, and SESSION_HUB_MCP_URL is the direct hub URL.
	withMCP := base
	withMCP.McpToken = "pmcp_sess-pl-sink.derivedmac"
	agent := BuildSandboxPod(cfg, withMCP).Spec.Containers[0]
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		ev, ok := containerEnvVar(agent, key)
		if !ok || !strings.Contains(ev.Value, hubHost) {
			t.Errorf("%s must keep the hub host when the planner carries an MCP bearer: %q", key, ev.Value)
		}
	}
	if hubURL, _ := containerEnvVar(agent, "SESSION_HUB_URL"); hubURL.Value != egresswire.CredentialProxyBaseURL+"/session-sink" {
		t.Errorf("sink-mode SESSION_HUB_URL = %q, want the loopback /session-sink hop", hubURL.Value)
	}
	if mcpURL, ok := containerEnvVar(agent, "SESSION_HUB_MCP_URL"); !ok || mcpURL.Value != base.HubURL {
		t.Errorf("SESSION_HUB_MCP_URL = %q (found=%v), want the direct hub URL %q", mcpURL.Value, ok, base.HubURL)
	}

	// Legacy planner (no bearer) in sink mode: nothing dials the hub host
	// directly, so it leaves NO_PROXY as before.
	legacyAgent := BuildSandboxPod(cfg, base).Spec.Containers[0]
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		ev, _ := containerEnvVar(legacyAgent, key)
		if strings.Contains(ev.Value, hubHost) {
			t.Errorf("%s must drop the hub host when no MCP bearer is issued: %q", key, ev.Value)
		}
	}
}

// TestCredentialProxyUniqueProjectedPaths pins the duplicate-path invariant:
// the apiserver rejects projected volumes whose sources share a path
// ("conflicting duplicate paths", validateProjectionSources), and the gateway
// Secret + the per-session Secret both default to the key "token". The
// per-endpoint slug namespacing of TokenFile must keep every projected path
// in the shared egress-creds volume distinct.
func TestCredentialProxyUniqueProjectedPaths(t *testing.T) {
	cfg := credProxyTestCfg().WithDefaults()
	spec := credProxyTestSpec()
	spec.SessionKind = sessions.KindAnalyst
	spec.AnalystToken = "an_sess-analyst.deadbeef"

	eps, err := cfg.credentialProxyEndpoints(spec)
	if err != nil {
		t.Fatalf("credentialProxyEndpoints: %v", err)
	}
	if len(eps) != 3 {
		t.Fatalf("endpoint count = %d, want gateway + session-sink + analyst", len(eps))
	}
	byFile := map[string]string{}
	for _, ep := range eps {
		if other, dup := byFile[ep.TokenFile]; dup {
			t.Fatalf("endpoints %q and %q share projected token file %q (the apiserver rejects conflicting duplicate paths)", other, ep.Slug, ep.TokenFile)
		}
		byFile[ep.TokenFile] = ep.Slug
	}

	// The rendered egress-creds volume carries the same uniqueness across
	// every Secret + ConfigMap projection source.
	pod := BuildSandboxPod(cfg, spec)
	credVol := findVolume(pod.Spec.Volumes, credentialVolumeName)
	if credVol == nil || credVol.Projected == nil {
		t.Fatal("egress-creds volume missing on the analyst render")
	}
	seen := map[string]bool{}
	for _, src := range credVol.Projected.Sources {
		var items []corev1.KeyToPath
		switch {
		case src.Secret != nil:
			items = src.Secret.Items
		case src.ConfigMap != nil:
			items = src.ConfigMap.Items
		}
		for _, it := range items {
			if seen[it.Path] {
				t.Errorf("projected path %q appears more than once in the egress-creds volume (apiserver: conflicting duplicate paths)", it.Path)
			}
			seen[it.Path] = true
		}
	}
}

// TestAnalystCredentialProxyRender pins the analyst endpoint render
// (EGR-14a, issue #407): the loopback /analyst hop, SESSION_ANALYST_URL
// rewritten to it, SESSION_ANALYST_TOKEN gone, and the analyst SDS document
// sourcing the per-session Secret's analyst-token key.
func TestAnalystCredentialProxyRender(t *testing.T) {
	cfg := credProxyTestCfg().WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	spec := credProxyTestSpec()
	spec.SessionKind = sessions.KindAnalyst
	spec.AnalystToken = "an_sess-analyst.deadbeef"

	cm, err := BuildEnvoyBootstrapConfigMap(cfg, spec)
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	bootstrap := cm.Data["envoy.yaml"]
	for _, want := range []string{
		"name: cred_hop_analyst",
		"name: cred_up_analyst",
		"prefix: /analyst",
	} {
		if !strings.Contains(bootstrap, want) {
			t.Errorf("analyst proxied bootstrap missing %q", want)
		}
	}
	var sdsKeys []string
	for k := range cm.Data {
		if strings.HasPrefix(k, "sds-") {
			sdsKeys = append(sdsKeys, k)
		}
	}
	slices.Sort(sdsKeys)
	if !slices.Equal(sdsKeys, []string{
		egresswire.CredentialSDSFileForSlug(analystCredentialSlug),
		egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug),
		egresswire.CredentialSDSFileForSlug(sessionSinkCredentialSlug),
	}) {
		t.Fatalf("credential SDS keys = %v, want gateway+session-sink+analyst", sdsKeys)
	}
	analystSDSFile := egresswire.CredentialSDSFileForSlug(analystCredentialSlug)
	analystSDS := cm.Data[analystSDSFile]
	// Issue #413: stable per-deployment SDS secret name, never the
	// per-session Secret name.
	for _, want := range []string{"generic_secret", hubCredentialSDSName(analystCredentialSlug), egresswire.DefaultCredentialSDSDir + "/analyst-analyst-token"} {
		if !strings.Contains(analystSDS, want) {
			t.Errorf("analyst SDS document missing %q: %q", want, analystSDS)
		}
	}
	if strings.Contains(analystSDS, TokenSecretName(spec.SessionID)) {
		t.Errorf("analyst SDS document must not embed the per-session Secret name (issue #413): %q", analystSDS)
	}

	pod := BuildSandboxPod(cfg, spec)
	agent := pod.Spec.Containers[0]
	if _, found := containerEnvVar(agent, "SESSION_ANALYST_TOKEN"); found {
		t.Errorf("SESSION_ANALYST_TOKEN must not ride the agent container when the analyst proxy is active")
	}
	if _, found := containerEnvVar(agent, "SESSION_HUB_TOKEN"); found {
		t.Errorf("SESSION_HUB_TOKEN must not ride the agent container when the session-sink proxy is active")
	}
	an, _ := containerEnvVar(agent, "SESSION_ANALYST_URL")
	if an.Value != egresswire.CredentialProxyBaseURL+"/analyst" {
		t.Errorf("SESSION_ANALYST_URL = %q, want %q", an.Value, egresswire.CredentialProxyBaseURL+"/analyst")
	}
	// The analyst hop rides the per-session Secret too: one extra projected
	// item, still one mount in envoy only.
	credVol := findVolume(pod.Spec.Volumes, credentialVolumeName)
	if credVol == nil || credVol.Projected == nil {
		t.Fatal("egress-creds volume missing on the analyst render")
	}
	var tokenProj *corev1.SecretProjection
	for _, src := range credVol.Projected.Sources {
		if src.Secret != nil && src.Secret.Name == TokenSecretName(spec.SessionID) {
			tokenProj = src.Secret
		}
	}
	if tokenProj == nil || len(tokenProj.Items) != 2 {
		t.Fatalf("analyst render must project token + analyst-token from the per-session Secret: %+v", tokenProj)
	}
}

// TestHubEndpointGatedGuard pins the EGR-01 fail-closed guard for the
// hub-side credentialed endpoints (issue #407): with the egress gate enabled
// the hub URL host must be loopback or cluster-service DNS; anything else
// fails closed at endpoint resolution (bootstrap render + Spawn) instead of
// rendering a blackholing dial. Ungated renders impose no host constraint.
func TestHubEndpointGatedGuard(t *testing.T) {
	for _, host := range []string{"session-hub.session-system.svc.cluster.local", "session-hub.session-system.svc", "127.0.0.1", "::1", "localhost"} {
		if !hubEndpointGatedReachable(host) {
			t.Errorf("hubEndpointGatedReachable(%q) = false, want true", host)
		}
	}
	for _, host := range []string{"api.github.com", "example.com", "evil.svc.cluster.local.attacker.net", "10.96.0.10", "svc.ns.svc.cluster.local.evil"} {
		if hubEndpointGatedReachable(host) {
			t.Errorf("hubEndpointGatedReachable(%q) = true, want false", host)
		}
	}

	spec := credProxyTestSpec()
	gated := gatedEgressTestCfg()
	if err := gated.validateHubEndpointReachable(mustSinkEndpoint(t, spec.HubURL), spec.HubURL); err != nil {
		t.Fatalf("cluster-service hub URL must pass the gated guard: %v", err)
	}

	externalSpec := credProxyTestSpec()
	externalSpec.HubURL = "http://hub.example.com:8787"
	externalSpec.SessionKind = sessions.KindAnalyst
	externalSpec.AnalystToken = "an_sess-analyst.deadbeef"
	if _, err := gated.credentialProxyEndpoints(externalSpec); err == nil || !strings.Contains(err.Error(), "EGR-01") {
		t.Fatalf("gated external hub URL must fail closed at endpoint resolution, got %v", err)
	}
	// The bootstrap render surfaces the same fail-closed error.
	if _, err := BuildEnvoyBootstrapConfigMap(gated, externalSpec); err == nil {
		t.Fatal("gated external hub URL must fail the bootstrap render")
	}
	// Ungated renders impose no host constraint (external DNS is allowed).
	if _, err := credProxyTestCfg().credentialProxyEndpoints(externalSpec); err != nil {
		t.Fatalf("ungated external hub URL must resolve: %v", err)
	}

	// Loopback hub URL always passes the gated guard.
	loopSpec := credProxyTestSpec()
	loopSpec.HubURL = "http://127.0.0.1:8787"
	if _, err := gated.credentialProxyEndpoints(loopSpec); err != nil {
		t.Fatalf("loopback hub URL must pass the gated guard: %v", err)
	}
}

func mustSinkEndpoint(t *testing.T, hubURL string) egresswire.CredentialProxyEndpoint {
	t.Helper()
	ep, err := parseCredentialEndpoint(sessionSinkCredentialSlug, sessionSinkCredentialPrefix, hubURL, "x", "token", "session-hub")
	if err != nil {
		t.Fatalf("parseCredentialEndpoint: %v", err)
	}
	return ep
}

// TestSharedBootstrapCMSpecIndependent pins the issue #413 contract: the
// shared sandbox-envoy-bootstrap ConfigMap renders spec-independently — the
// analyst hop/SDS render for every session kind, and no per-session Secret
// name (TokenSecretName(spec.SessionID)) leaks into any key or value — so
// concurrent analyst + interactive sessions never mutate the shared CM.
func TestSharedBootstrapCMSpecIndependent(t *testing.T) {
	cfg := credProxyTestCfg().WithDefaults()

	analystSpec := credProxyTestSpec()
	analystSpec.SessionKind = sessions.KindAnalyst
	analystSpec.AnalystToken = "an_sess-analyst.deadbeef"
	interactiveA := credProxyTestSpec()
	interactiveB := credProxyTestSpec()
	interactiveB.SessionID = "019dbbc7-4444-4444-5555-777788889999"
	interactiveB.SessionName = "other-interactive"

	var base map[string]string
	for _, spec := range []hub.SpawnSpec{analystSpec, interactiveA, interactiveB, interactiveA} {
		cm, err := BuildEnvoyBootstrapConfigMap(cfg, spec)
		if err != nil {
			t.Fatalf("BuildEnvoyBootstrapConfigMap(%s): %v", spec.SessionKind, err)
		}
		for key, doc := range cm.Data {
			if strings.Contains(key, spec.SessionID) || strings.Contains(doc, spec.SessionID) || strings.Contains(doc, TokenSecretName(spec.SessionID)) {
				t.Errorf("shared CM %s for kind %q embeds per-session content %q (issue #413)", key, spec.SessionKind, spec.SessionID)
			}
		}
		if base == nil {
			base = cm.Data
			continue
		}
		if !reflect.DeepEqual(base, cm.Data) {
			t.Errorf("bootstrap CM data drifted between kinds/sessions (issue #413):\nbase=%v\ngot=%v", base, cm.Data)
		}
	}
}
