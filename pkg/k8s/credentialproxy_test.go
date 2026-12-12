package k8s

import (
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
// gateway host dropped from NO_PROXY.
func TestGatewayCredentialProxyRender(t *testing.T) {
	cfg := credProxyTestCfg().WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	// Bootstrap ConfigMap: credential proxy listener + hop + SDS document.
	cm, err := BuildEnvoyBootstrapConfigMap(cfg)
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
	if _, ok := cm.Data["sds.yaml"]; ok {
		t.Errorf("bootstrap ConfigMap must not carry the legacy shared sds.yaml key (v0.5.1 per-endpoint layout)")
	}
	var sdsKeys []string
	for k := range cm.Data {
		if strings.HasPrefix(k, "sds-") {
			sdsKeys = append(sdsKeys, k)
		}
	}
	if len(sdsKeys) != 1 || sdsKeys[0] != gatewaySDSFile {
		t.Fatalf("credential SDS keys = %v, want exactly [%s]", sdsKeys, gatewaySDSFile)
	}
	sds, ok := cm.Data[gatewaySDSFile]
	if !ok {
		t.Fatalf("bootstrap ConfigMap missing the %s SDS document key", gatewaySDSFile)
	}
	if n := strings.Count(sds, "generic_secret"); n != 1 {
		t.Errorf("%s must hold a single-resource DiscoveryResponse (1 generic_secret), got %d:\n%s", gatewaySDSFile, n, sds)
	}
	for _, want := range []string{"resources:", "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.Secret", "generic_secret", "agent-gateway-token", egresswire.DefaultCredentialSDSDir + "/token"} {
		if !strings.Contains(sds, want) {
			t.Errorf("credential SDS document missing %q: %q", want, sds)
		}
	}

	// Pod: egress-creds volume shape + envoy-only mount discipline.
	pod := BuildSandboxPod(cfg, credProxyTestSpec())
	credVol := findVolume(pod.Spec.Volumes, credentialVolumeName)
	if credVol == nil || credVol.Projected == nil || len(credVol.Projected.Sources) != 2 {
		t.Fatalf("egress-creds projected volume missing or malformed: %+v", credVol)
	}
	var secretSrc, cmSrc bool
	for _, src := range credVol.Projected.Sources {
		if src.Secret != nil {
			secretSrc = true
			if src.Secret.Name != "agent-gateway-token" ||
				len(src.Secret.Items) != 1 ||
				src.Secret.Items[0].Key != "token" || src.Secret.Items[0].Path != "token" {
				t.Errorf("egress-creds secret projection mismatch: %+v", src.Secret)
			}
		}
		if src.ConfigMap != nil {
			cmSrc = true
			if src.ConfigMap.Name != cfg.EnvoyBootstrapConfigMapName ||
				len(src.ConfigMap.Items) != 1 ||
				src.ConfigMap.Items[0].Key != egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug) ||
				src.ConfigMap.Items[0].Path != egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug) {
				t.Errorf("egress-creds ConfigMap projection mismatch: %+v", src.ConfigMap)
			}
		}
	}
	if !secretSrc || !cmSrc {
		t.Errorf("egress-creds volume must carry both the gateway Secret key and the per-endpoint sds-<slug>.yaml document")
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
	// no double slash, gateway host out of NO_PROXY (hub stays in).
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
		if !strings.Contains(ev.Value, "session-hub.session-system.svc.cluster.local") {
			t.Errorf("%s must keep the hub host in the bypass set: %q", key, ev.Value)
		}
	}
}

// TestGatewayCredentialProxyStrictNoOpWithoutSecret pins the negative half:
// with no gateway Secret on the envoy backend the bootstrap is
// byte-identical to the shared template, no egress-creds volume exists, and
// the agent keeps the original AGENT_GATEWAY_URL + NO_PROXY gateway host.
// The squid backend (Secret set) never injects and keeps the same legacy
// token-env shape as before EGR-14a.
func TestGatewayCredentialProxyStrictNoOpWithoutSecret(t *testing.T) {
	cfg := PodConfig{EgressBackend: EgressBackendEnvoy}.WithDefaults()
	cm, err := BuildEnvoyBootstrapConfigMap(cfg)
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	if cm.Data["envoy.yaml"] != egresswire.DynamicBootstrapTemplate() {
		t.Errorf("tokenless envoy bootstrap must equal the shared template byte-for-byte (strict no-op)")
	}
	if _, ok := cm.Data[egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug)]; ok {
		t.Errorf("tokenless bootstrap ConfigMap must not carry the %s SDS document", egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug))
	}
	for k := range cm.Data {
		if strings.HasPrefix(k, "sds-") {
			t.Errorf("tokenless bootstrap ConfigMap must not carry any credential SDS document (found %s)", k)
		}
	}
	pod := BuildSandboxPod(cfg, credProxyTestSpec())
	if findVolume(pod.Spec.Volumes, credentialVolumeName) != nil {
		t.Errorf("no egress-creds volume may exist without a gateway Secret")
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

	// Squid backend with the Secret set: byte-identical legacy env behavior
	// (bearer stays in the agent env, URL untouched, gateway host in NO_PROXY).
	squidCfg := PodConfig{EgressBackend: EgressBackendSquid, GatewaySecretName: "agent-gateway-token"}.WithDefaults()
	squidPod := BuildSandboxPod(squidCfg, credProxyTestSpec())
	if findVolume(squidPod.Spec.Volumes, credentialVolumeName) != nil {
		t.Errorf("the squid backend must never render the egress-creds volume")
	}
	squidAgent := squidPod.Spec.Containers[0]
	tok, found := containerEnvVar(squidAgent, "AGENT_GATEWAY_TOKEN")
	if !found || tok.ValueFrom == nil || tok.ValueFrom.SecretKeyRef == nil || tok.ValueFrom.SecretKeyRef.Name != "agent-gateway-token" {
		t.Errorf("the squid backend must keep the legacy AGENT_GATEWAY_TOKEN SecretKeyRef env, got %+v", tok)
	}
	squidGW, _ := containerEnvVar(squidAgent, "AGENT_GATEWAY_URL")
	if squidGW.Value != squidCfg.GatewayEndpoint {
		t.Errorf("squid AGENT_GATEWAY_URL = %q, want the original %q", squidGW.Value, squidCfg.GatewayEndpoint)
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
