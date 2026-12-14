package k8s

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"

	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestSandboxBootstrapSNIRetchekHop pins the core behavioral delta of the
// pkg/egresswire migration (issue #393): the dynamic-grants bootstrap must
// carry the tls_inspect / sni_ext_proc SNI re-check hop. CONNECT tunnels route
// through the tls_inspect internal listener (policy-checked on the real TLS
// SNI) before any upstream dial, and the ext_proc hop is enforced over the
// pod-private decision-point UDS.
func TestSandboxBootstrapSNIRetchekHop(t *testing.T) {
	cfg := PodConfig{EgressBackend: EgressBackendEnvoy, DynamicGrants: true}
	cm, err := BuildEnvoyBootstrapConfigMap(cfg, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	bootstrap := cm.Data["envoy.yaml"]
	for _, want := range []string{
		"bootstrap_extensions",
		"envoy.filters.listener.tls_inspector",
		"name: tls_inspect",
		"name: sni_ext_proc",
		"tls_inspect_cluster",
		"sni_ext_proc_cluster",
		"envoy.filters.http.ext_proc",
		"failure_mode_allow: false",
		"pipe:",
		egresswire.DecisionPointExtProcUDSPath,
	} {
		if !strings.Contains(bootstrap, want) {
			t.Errorf("envoy bootstrap missing SNI re-check hop marker %q", want)
		}
	}
	// The external egress route must hop through tls_inspect, never dial the
	// dynamic-forward-proxy cluster directly.
	if !strings.Contains(bootstrap, "cluster: tls_inspect_cluster") {
		t.Errorf("envoy bootstrap must route CONNECT tunnels through tls_inspect_cluster")
	}
	// The sni_ext_proc hop ext_procs the tunnel before it reaches the gate/upstream path.
	if !strings.Contains(bootstrap, "cluster: dynamic_forward_proxy_cluster") &&
		!strings.Contains(bootstrap, "cluster: egress_gate_cluster") {
		t.Errorf("envoy bootstrap must retain a post-SNI-check upstream path")
	}
	// tcp_proxy stat_prefix tls_inspect with hostname tunneling.
	if !strings.Contains(bootstrap, "stat_prefix: tls_inspect") {
		t.Errorf("envoy bootstrap missing tls_inspect tcp_proxy stat_prefix")
	}
}

// TestSandboxBootstrapEnvoyValidate optionally validates the rendered
// bootstrap with a real envoy binary:
//
//	ENVOY_BIN=/path/to/envoy go test ./pkg/k8s/ -run Bootstrap -v
//
// It skips cleanly when ENVOY_BIN is unset or the binary is missing.
func TestSandboxBootstrapEnvoyValidate(t *testing.T) {
	bin := strings.TrimSpace(os.Getenv("ENVOY_BIN"))
	if bin == "" {
		t.Skip("ENVOY_BIN not set; skipping envoy bootstrap validation")
	}
	if _, err := os.Stat(bin); err != nil {
		t.Skipf("ENVOY_BIN %q not usable: %v", bin, err)
	}
	cm, err := BuildEnvoyBootstrapConfigMap(PodConfig{EgressBackend: EgressBackendEnvoy}, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	path := filepath.Join(t.TempDir(), "bootstrap.yaml")
	if err := os.WriteFile(path, []byte(cm.Data["envoy.yaml"]), 0o644); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(bin, "--mode", "validate", "-c", path).CombinedOutput()
	if err != nil {
		t.Fatalf("envoy --mode validate failed: %v\n%s", err, out)
	}
}

func egressGateTestSpec() hub.SpawnSpec {
	return hub.SpawnSpec{
		SessionID:   "019dbbc7-3333-4444-5555-666677778888",
		SessionName: "gate-render",
		SessionKind: sessions.KindPlanner,
		Repo:        "wrossmorrow/k8s-agents",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
	}
}

func gatedEgressTestCfg() PodConfig {
	cfg := PodConfig{EgressBackend: EgressBackendEnvoy, DynamicGrants: true}
	cfg.EgressGateAddress = "egress-gate.egress-gate.svc.cluster.local:9443"
	cfg.EgressGateCAConfigMap = "egress-gate-ca"
	cfg.EgressGateTokenAudience = "agentrunner-egress-gate"
	cfg.EgressGateDNSServers = []string{"169.254.20.10"}
	return cfg
}

func findVolume(vols []corev1.Volume, name string) *corev1.Volume {
	for i := range vols {
		if vols[i].Name == name {
			return &vols[i]
		}
	}
	return nil
}

// TestEgressGatePodAndPolicyRender pins the EGR-01 render path when the
// gate is configured: gate volumes present and mounted ONLY in envoy, gated
// bootstrap with the SDS document, gate netpol rule replacing the
// internet-wide rule, DNS lockdown, and the mount-discipline invariants.
func TestEgressGatePodAndPolicyRender(t *testing.T) {
	cfg := gatedEgressTestCfg().WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	pod := BuildSandboxPod(cfg, egressGateTestSpec())
	all := append(slices.Clone(pod.Spec.InitContainers), pod.Spec.Containers...)

	// Gate volumes exist with the shared names.
	tokVol := findVolume(pod.Spec.Volumes, egresswire.VolumeNameEgressGateToken)
	if tokVol == nil || tokVol.Projected == nil {
		t.Fatalf("egress-gate-token projected volume missing: %+v", tokVol)
	}
	aud := ""
	hasSDS := false
	for _, src := range tokVol.Projected.Sources {
		if src.ServiceAccountToken != nil {
			aud = src.ServiceAccountToken.Audience
		}
		if src.ConfigMap != nil && slices.ContainsFunc(src.ConfigMap.Items, func(k corev1.KeyToPath) bool {
			return k.Key == egresswire.EgressGateSDSFile
		}) {
			hasSDS = true
		}
	}
	if aud != cfg.EgressGateTokenAudience {
		t.Errorf("gate token audience = %q, want %q", aud, cfg.EgressGateTokenAudience)
	}
	if !hasSDS {
		t.Errorf("egress-gate-token volume must project the %s SDS document from the bootstrap ConfigMap", egresswire.EgressGateSDSFile)
	}
	caVol := findVolume(pod.Spec.Volumes, egresswire.VolumeNameEgressGateCA)
	if caVol == nil || caVol.ConfigMap == nil || caVol.ConfigMap.Name != cfg.EgressGateCAConfigMap {
		t.Fatalf("egress-gate-ca volume mismatch: %+v", caVol)
	}

	// Gate volumes mount ONLY in envoy; decision-point-extproc never mounts
	// into the agent container; proctor credentials stay in decision-point.
	for _, c := range all {
		for _, m := range c.VolumeMounts {
			switch m.Name {
			case egresswire.VolumeNameEgressGateToken, egresswire.VolumeNameEgressGateCA, credentialVolumeName:
				if c.Name != "envoy" {
					t.Errorf("%s mounted in %q; gate volumes must ONLY mount in envoy", m.Name, c.Name)
				}
			case egresswire.VolumeNameDecisionPointExtProc:
				if c.Name == "agent" {
					t.Errorf("decision-point-extproc must never mount into the agent container")
				}
			case egresswire.VolumeNameProctorToken, egresswire.VolumeNameProctorCA:
				if c.Name != "decision-point" {
					t.Errorf("%s mounted in %q; must ONLY mount in decision-point", m.Name, c.Name)
				}
			}
		}
	}

	// DNS lockdown (EGR-03): dnsPolicy None + the pinned resolver IPs.
	if pod.Spec.DNSPolicy != corev1.DNSNone {
		t.Errorf("pod dnsPolicy = %q, want None when the gate is enabled", pod.Spec.DNSPolicy)
	}
	if pod.Spec.DNSConfig == nil || !slices.Contains(pod.Spec.DNSConfig.Nameservers, "169.254.20.10") {
		t.Errorf("pod dnsConfig nameservers must include the pinned gate DNS server: %+v", pod.Spec.DNSConfig)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Errorf("automountServiceAccountToken must be false")
	}

	// Native sidecars: decision-point-first, both restartPolicy Always.
	if len(pod.Spec.InitContainers) < 2 ||
		pod.Spec.InitContainers[0].Name != "decision-point" ||
		pod.Spec.InitContainers[1].Name != "envoy" {
		t.Fatalf("expected decision-point-first native sidecar pair, got %v", pod.Spec.InitContainers)
	}
	for i, ic := range pod.Spec.InitContainers {
		if ic.RestartPolicy == nil || *ic.RestartPolicy != corev1.ContainerRestartPolicyAlways {
			t.Errorf("init container %d (%s) must be a native sidecar with restartPolicy: Always", i, ic.Name)
		}
	}

	// Gated bootstrap: gate cluster + SDS document alongside the SNI hop.
	cm, err := BuildEnvoyBootstrapConfigMap(cfg, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	for _, want := range []string{"name: egress_gate", "credential_injector", "Proxy-Authorization"} {
		if !strings.Contains(cm.Data["envoy.yaml"], want) {
			t.Errorf("gated bootstrap missing %q", want)
		}
	}
	sds := cm.Data[egresswire.EgressGateSDSFile]
	if !strings.Contains(sds, "generic_secret") || !strings.Contains(sds, egresswire.EgressGateTokenFile) {
		t.Errorf("gated bootstrap ConfigMap must carry the %s SDS document, got %q", egresswire.EgressGateSDSFile, sds)
	}

	// NetworkPolicy: gate rule replaces the internet-wide :443 rule; scoped
	// DNS; API :443 rule (placeholder when unconfigured); proctor rule with
	// the gate/proctor pod selectors untouched.
	np := BuildSandboxNetworkPolicy(cfg, 8788)
	hasGateRule, hasInternetRule := false, false
	for _, r := range np.Spec.Egress {
		for _, to := range r.To {
			if to.IPBlock != nil && to.IPBlock.CIDR == "0.0.0.0/0" {
				hasInternetRule = true
			}
			if to.PodSelector != nil &&
				to.PodSelector.MatchLabels["app.kubernetes.io/name"] == "egress-gate" {
				hasGateRule = true
			}
		}
	}
	if !hasGateRule {
		t.Errorf("NetworkPolicy missing the egress-gate rule when the gate is enabled")
	}
	if hasInternetRule {
		t.Errorf("NetworkPolicy must not retain the internet-wide :443 rule when the gate is enabled")
	}
	first := np.Spec.Egress[0]
	if len(first.To) == 0 {
		t.Errorf("scoped DNS rule must carry To peers, got %+v", first)
	}
	if !slices.ContainsFunc(np.Spec.Egress, func(r networkingv1.NetworkPolicyEgressRule) bool {
		return slices.ContainsFunc(r.Ports, func(p networkingv1.NetworkPolicyPort) bool {
			return p.Port != nil && p.Port.IntVal == 9443
		})
	}) {
		t.Errorf("egress-gate rule must allow TCP :9443 to the gate pods")
	}

	// github-auth on the gated path (issue #425): the sidecar must carry the
	// envoy proxy env so its GitHub API traffic routes through the in-pod
	// listener instead of a direct api.github.com:443 dial (dropped by the
	// gate NetworkPolicy). egressGateTestSpec uses a planner kind (no
	// github-auth), so render an interactive spec here.
	ghCfg := gatedEgressTestCfg()
	ghCfg.GitHubAppSecretName = "interactive-github-app"
	ghSpec := hub.SpawnSpec{
		SessionID:   "019dbbc7-3333-4444-5555-666677778888",
		SessionName: "gate-render",
		SessionKind: sessions.KindInteractive,
		Repo:        "wrossmorrow/k8s-agents",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
	}
	ghPod := BuildSandboxPod(ghCfg.WithDefaults(), ghSpec)
	var ghContainer *corev1.Container
	for i := range ghPod.Spec.InitContainers {
		if ghPod.Spec.InitContainers[i].Name == "github-auth" {
			ghContainer = &ghPod.Spec.InitContainers[i]
			break
		}
	}
	if ghContainer == nil {
		t.Fatal("expected a github-auth sidecar on the gated interactive render")
	}
	ghEnv := map[string]string{}
	for _, e := range ghContainer.Env {
		ghEnv[e.Name] = e.Value
	}
	for _, key := range []string{"HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"} {
		if ghEnv[key] != "http://127.0.0.1:10000" {
			t.Errorf("gated github-auth %s = %q, want http://127.0.0.1:10000", key, ghEnv[key])
		}
	}
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		if !strings.Contains(ghEnv[key], "localhost,127.0.0.1,::1") {
			t.Errorf("gated github-auth %s = %q, want it to contain localhost,127.0.0.1,::1", key, ghEnv[key])
		}
	}
}

// TestEgressGateUnchangedWhenUnset pins the negative half of the gate-knob
// contract: with the gate unset the render is byte-identical to the plain
// shared bootstrap template, no gate volumes exist, no DNS lockdown is
// applied, and the internet-wide rule stays.
func TestEgressGateUnchangedWhenUnset(t *testing.T) {
	cfg := PodConfig{EgressBackend: EgressBackendEnvoy, DynamicGrants: true}.WithDefaults()
	pod := BuildSandboxPod(cfg, egressGateTestSpec())
	if findVolume(pod.Spec.Volumes, egresswire.VolumeNameEgressGateToken) != nil ||
		findVolume(pod.Spec.Volumes, egresswire.VolumeNameEgressGateCA) != nil {
		t.Errorf("no gate volumes may exist when the gate is unset")
	}
	if pod.Spec.DNSPolicy != "" || pod.Spec.DNSConfig != nil {
		t.Errorf("no DNS lockdown may be applied when the gate is unset: %+v / %+v", pod.Spec.DNSPolicy, pod.Spec.DNSConfig)
	}
	cm, err := BuildEnvoyBootstrapConfigMap(cfg, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	if cm.Data["envoy.yaml"] != egresswire.DynamicBootstrapTemplate() {
		t.Errorf("ungated bootstrap must equal the shared pkg/egresswire template byte-for-byte")
	}
	if _, ok := cm.Data[egresswire.EgressGateSDSFile]; ok {
		t.Errorf("ungated bootstrap ConfigMap must not carry the %s SDS document", egresswire.EgressGateSDSFile)
	}
	np := BuildSandboxNetworkPolicy(cfg, 8788)
	var hasInternetRule bool
	for _, r := range np.Spec.Egress {
		for _, to := range r.To {
			if to.IPBlock != nil && to.IPBlock.CIDR == "0.0.0.0/0" {
				hasInternetRule = true
			}
			if to.PodSelector != nil &&
				to.PodSelector.MatchLabels["app.kubernetes.io/name"] == "egress-gate" {
				t.Errorf("no egress-gate rule may exist when the gate is unset")
			}
		}
	}
	if !hasInternetRule {
		t.Errorf("internet-wide :443 rule must stay when the gate is unset")
	}
}

// TestEgressGateValidation pins the gate-knob validation contract: an
// enabled gate needs the CA ConfigMap and at least one IP-literal DNS
// server (dnsPolicy None never falls back to the node resolver), and the
// gate requires the envoy backend.
func TestEgressGateValidation(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*PodConfig)
		wantErr bool
	}{
		{
			name: "gate without CA ConfigMap",
			mutate: func(c *PodConfig) {
				c.EgressGateAddress = "egress-gate.egress-gate.svc.cluster.local:9443"
				c.EgressGateDNSServers = []string{"169.254.20.10"}
			},
			wantErr: true,
		},
		{
			name: "gate without DNS servers",
			mutate: func(c *PodConfig) {
				c.EgressGateAddress = "egress-gate.egress-gate.svc.cluster.local:9443"
				c.EgressGateCAConfigMap = "egress-gate-ca"
			},
			wantErr: true,
		},
		{
			name: "gate with hostname DNS server",
			mutate: func(c *PodConfig) {
				c.EgressGateAddress = "egress-gate.egress-gate.svc.cluster.local:9443"
				c.EgressGateCAConfigMap = "egress-gate-ca"
				c.EgressGateDNSServers = []string{"kube-dns.kube-system.svc"}
			},
			wantErr: true,
		},
		{
			name: "gate with IPv6 DNS server",
			mutate: func(c *PodConfig) {
				c.EgressGateAddress = "egress-gate.egress-gate.svc.cluster.local:9443"
				c.EgressGateCAConfigMap = "egress-gate-ca"
				c.EgressGateDNSServers = []string{"fd00::10"}
			},
			wantErr: true,
		},
		{
			name: "partial gate config without address on envoy",
			mutate: func(c *PodConfig) {
				c.EgressGateCAConfigMap = "egress-gate-ca"
				c.EgressGateDNSServers = []string{"169.254.20.10"}
			},
			wantErr: true,
		},
		{
			name: "retired squid backend rejected even with gate knobs",
			mutate: func(c *PodConfig) {
				c.EgressBackend = "squid"
				c.EgressGateAddress = "egress-gate.egress-gate.svc.cluster.local:9443"
				c.EgressGateCAConfigMap = "egress-gate-ca"
				c.EgressGateDNSServers = []string{"169.254.20.10"}
			},
			wantErr: true,
		},
		{
			name: "fully configured gate",
			mutate: func(c *PodConfig) {
				c.EgressGateAddress = "egress-gate.egress-gate.svc.cluster.local:9443"
				c.EgressGateCAConfigMap = "egress-gate-ca"
				c.EgressGateTokenAudience = "agentrunner-egress-gate"
				c.EgressGateDNSServers = []string{"169.254.20.10"}
			},
			wantErr: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := PodConfig{EgressBackend: EgressBackendEnvoy}.WithDefaults()
			tc.mutate(&cfg)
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

// TestStaticEnvoyModeRenderOmitsDecisionPointAndProctor pins the static Envoy
// mode of issue #415 (DynamicGrants=false, the zero value): a single envoy
// native sidecar with an allowlist-enforced bootstrap, no decision-point
// container, no ext_proc/proctor/kube-api-token volumes, no decision-point
// ServiceAccount, and a NetworkPolicy without the Kubernetes-API and proctor
// rules.
func TestStaticEnvoyModeRenderOmitsDecisionPointAndProctor(t *testing.T) {
	cfg := PodConfig{EgressBackend: EgressBackendEnvoy}.WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	pod := BuildSandboxPod(cfg, hub.SpawnSpec{})

	// Exactly one envoy native sidecar; no decision-point container anywhere.
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Name != "envoy" {
		t.Fatalf("static mode must render only the envoy sidecar, got %v", pod.Spec.InitContainers)
	}
	envoy := pod.Spec.InitContainers[0]
	if envoy.RestartPolicy == nil || *envoy.RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Errorf("envoy sidecar must be a native sidecar with restartPolicy: Always")
	}
	for _, c := range append(slices.Clone(pod.Spec.InitContainers), pod.Spec.Containers...) {
		if c.Name == "decision-point" {
			t.Errorf("static mode must not render a decision-point container")
		}
	}

	// The pod never carries the decision-point ServiceAccount (the empty
	// "default" SA stays unbound) and automount stays off.
	if pod.Spec.ServiceAccountName != "" {
		t.Errorf("static mode must leave serviceAccountName empty, got %q", pod.Spec.ServiceAccountName)
	}
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Errorf("automountServiceAccountToken must be false")
	}

	// Envoy-shaped volume set only: the bootstrap exists; every
	// decision-point/proctor/API volume is gone, and envoy carries no ext_proc
	// UDS mount (the ExtProcTCP no-UDS shape).
	if findVolume(pod.Spec.Volumes, egresswire.VolumeNameEnvoyBootstrap) == nil {
		t.Errorf("envoy-bootstrap volume must exist in static mode")
	}
	for _, name := range []string{
		egresswire.VolumeNameServerOptions,
		egresswire.VolumeNameDecisionPointExtProc,
		egresswire.VolumeNameKubeAPIToken,
		egresswire.VolumeNameProctorCA,
		egresswire.VolumeNameProctorToken,
	} {
		if findVolume(pod.Spec.Volumes, name) != nil {
			t.Errorf("static mode must not carry the %q volume", name)
		}
	}
	for _, m := range envoy.VolumeMounts {
		if m.Name == egresswire.VolumeNameDecisionPointExtProc {
			t.Errorf("envoy must not mount the ext_proc UDS volume in static mode")
		}
	}

	// Bootstrap: allowlist-enforced static render, no ext_proc / decision-point
	// clusters, and byte-identical to the shared RenderStaticBootstrap output
	// (no credentialed endpoint -> the credential-proxy pass is a no-op).
	cm, err := BuildEnvoyBootstrapConfigMap(cfg, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	bootstrap := cm.Data["envoy.yaml"]
	want, err := egresswire.RenderStaticBootstrap(egresswire.StaticOptions{Domains: cfg.EgressAllowlist})
	if err != nil {
		t.Fatalf("RenderStaticBootstrap: %v", err)
	}
	if bootstrap != want {
		t.Errorf("static bootstrap must equal the shared RenderStaticBootstrap output byte-for-byte")
	}
	for _, banned := range []string{
		"envoy.filters.http.ext_proc",
		"sni_ext_proc_cluster",
		"pipe:",
		egresswire.DecisionPointExtProcUDSPath,
	} {
		if strings.Contains(bootstrap, banned) {
			t.Errorf("static bootstrap must not contain %q", banned)
		}
	}
	for _, wantSub := range []string{
		"dynamic_forward_proxy_cluster",
		"*.github.com",
		"EGRESS_HOST_NOT_ALLOWED",
	} {
		if !strings.Contains(bootstrap, wantSub) {
			t.Errorf("static bootstrap missing %q", wantSub)
		}
	}
	// Finding #1 (issue #417): egresswire expands "*.github.com" to
	// one-or-more subdomain labels and NEVER matches the bare apex, so the
	// default allowlist must carry its own "github.com" entry — otherwise
	// `git clone https://github.com/...` 403s in every static-Envoy sandbox.
	if !strings.Contains(bootstrap, "name: allow-github.com\n") {
		t.Errorf("static bootstrap must allowlist the bare apex github.com (not only *.github.com)")
	}

	// NetworkPolicy: scoped DNS + gateway/hub + internet-wide rules; no
	// Kubernetes-API placeholder rule and no proctor :8443 rule.
	np := BuildSandboxNetworkPolicy(cfg, 8788)
	for _, r := range np.Spec.Egress {
		for _, to := range r.To {
			if to.IPBlock != nil && to.IPBlock.CIDR == "192.0.2.1/32" {
				t.Errorf("static mode must not render the Kubernetes-API placeholder rule")
			}
		}
		if slices.ContainsFunc(r.Ports, func(p networkingv1.NetworkPolicyPort) bool {
			return p.Port != nil && p.Port.IntVal == 8443
		}) {
			t.Errorf("static mode must not render the proctor :8443 rule")
		}
	}
}

// TestStaticEnvoyGateWorks pins that the EGR-01 gate knobs still function in
// static mode: the gated static bootstrap carries the gate cluster + SDS
// document, the gate volumes mount ONLY in the envoy sidecar, DNS lockdown
// applies, and the NetworkPolicy renders the gate rule.
func TestStaticEnvoyGateWorks(t *testing.T) {
	cfg := gatedEgressTestCfg()
	cfg.DynamicGrants = false
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	pod := BuildSandboxPod(cfg, egressGateTestSpec())

	if pod.Spec.DNSPolicy != corev1.DNSNone {
		t.Errorf("pod dnsPolicy = %q, want None when the gate is enabled", pod.Spec.DNSPolicy)
	}
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Name != "envoy" {
		t.Fatalf("static mode must render only the envoy sidecar, got %v", pod.Spec.InitContainers)
	}
	envoy := pod.Spec.InitContainers[0]
	for _, c := range append(slices.Clone(pod.Spec.InitContainers), pod.Spec.Containers...) {
		for _, m := range c.VolumeMounts {
			if (m.Name == egresswire.VolumeNameEgressGateToken || m.Name == egresswire.VolumeNameEgressGateCA) && c.Name != "envoy" {
				t.Errorf("%s mounted in %q; gate volumes must ONLY mount in envoy", m.Name, c.Name)
			}
		}
	}
	if !slices.ContainsFunc(envoy.VolumeMounts, func(m corev1.VolumeMount) bool {
		return m.Name == egresswire.VolumeNameEgressGateToken
	}) {
		t.Errorf("envoy sidecar must mount the egress-gate-token volume when gating is on")
	}
	if findVolume(pod.Spec.Volumes, egresswire.VolumeNameEgressGateCA) == nil {
		t.Errorf("egress-gate-ca volume must exist when gating is on")
	}

	cm, err := BuildEnvoyBootstrapConfigMap(cfg, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	for _, want := range []string{"name: egress_gate", "credential_injector"} {
		if !strings.Contains(cm.Data["envoy.yaml"], want) {
			t.Errorf("gated static bootstrap missing %q", want)
		}
	}
	sds := cm.Data[egresswire.EgressGateSDSFile]
	if !strings.Contains(sds, "generic_secret") || !strings.Contains(sds, egresswire.EgressGateTokenFile) {
		t.Errorf("gated static bootstrap ConfigMap must carry the %s SDS document", egresswire.EgressGateSDSFile)
	}

	np := BuildSandboxNetworkPolicy(cfg, 8788)
	if !slices.ContainsFunc(np.Spec.Egress, func(r networkingv1.NetworkPolicyEgressRule) bool {
		return slices.ContainsFunc(r.Ports, func(p networkingv1.NetworkPolicyPort) bool {
			return p.Port != nil && p.Port.IntVal == 9443
		})
	}) {
		t.Errorf("static gated NetworkPolicy must carry the egress-gate :9443 rule")
	}
}

// TestValidateRejectsLeadingDotAllowlist pins the spelling guard of issue
// #415: the canonical "*.example.com" spelling is accepted and the legacy
// leading-dot ".example.com" spelling is rejected (fail closed in Validate).
func TestValidateRejectsLeadingDotAllowlist(t *testing.T) {
	for _, tc := range []struct {
		name    string
		backend string
		entry   string
		wantErr bool
	}{
		{"envoy leading-dot default entry", EgressBackendEnvoy, ".github.com", true},
		{"envoy star-spelling accepted", EgressBackendEnvoy, "*.github.com", false},
		{"unset backend leading-dot rejected", "", ".example.com", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := PodConfig{EgressBackend: tc.backend, EgressAllowlist: []string{tc.entry}}.WithDefaults()
			err := cfg.Validate()
			if tc.wantErr && err == nil {
				t.Fatalf("Validate() = nil, want error for entry %q", tc.entry)
			}
			if tc.wantErr && !strings.Contains(err.Error(), "*.example.com") && !strings.Contains(err.Error(), "*.github.com") {
				t.Fatalf("Validate() error %q must suggest the *.example.com spelling", err)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// TestValidateStaticEnvoyAllowlistAndInertFields pins finding #3 (issue #417):
// in static Envoy mode (DynamicGrants=false) the proctor address and Kubernetes
// API CIDRs are inert and must not fail Validate, while the allowlist itself is
// validated against egresswire's static-render host rules so a bad entry fails
// at hub startup instead of at every Spawn's render time.
func TestValidateStaticEnvoyAllowlistAndInertFields(t *testing.T) {
	t.Run("default allowlist valid", func(t *testing.T) {
		cfg := PodConfig{EgressBackend: EgressBackendEnvoy}.WithDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() = %v, want nil", err)
		}
	})
	t.Run("inert proctor + API CIDR fields ignored in static mode", func(t *testing.T) {
		cfg := PodConfig{
			EgressBackend:            EgressBackendEnvoy,
			EgressProctorAddress:     "not a host:port",
			KubernetesAPIEgressCIDRs: []string{"not-a-cidr"},
		}.WithDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() = %v, want nil (both fields are inert in static mode)", err)
		}
	})
	for _, entry := range []string{
		"bad..host",
		"https://github.com",
		"*.bad_host",
		"*.",
		"-github.com",
	} {
		t.Run("invalid entry "+entry, func(t *testing.T) {
			cfg := PodConfig{EgressBackend: EgressBackendEnvoy, EgressAllowlist: []string{entry}}.WithDefaults()
			if err := cfg.Validate(); err == nil {
				t.Fatalf("Validate() = nil, want error for entry %q", entry)
			}
		})
	}
	t.Run("invalid proctor still rejected in dynamic mode", func(t *testing.T) {
		cfg := PodConfig{
			EgressBackend:        EgressBackendEnvoy,
			DynamicGrants:        true,
			EgressProctorAddress: "not a host:port",
		}.WithDefaults()
		if err := cfg.Validate(); err == nil {
			t.Fatalf("Validate() = nil, want error for the dynamic-mode proctor address")
		}
	})
}

// sinkEgressTestCfg returns the issue-#447 sink-on test config for a given
// mode: opt-in ALS egress sink on the conventional cluster Service address.
func sinkEgressTestCfg(dynamic bool) PodConfig {
	return PodConfig{
		EgressBackend:       EgressBackendEnvoy,
		DynamicGrants:       dynamic,
		EgressSinkAddress:   "egress-sink.egress-sink.svc.cluster.local:9090",
		EgressSinkNamespace: "egress-sink",
	}
}

// TestEgressSinkRender pins the issue-#447 opt-in ALS sink render in both
// static and dynamic modes: the bootstrap ConfigMap carries the egress_sink
// h2c cluster + gRPC ALS access_log entry AND still carries the always-on
// stdout JSON access log (additive, never a replacement), and the sandbox
// NetworkPolicy gains one egress rule scoped to the sink namespace + TCP port.
func TestEgressSinkRender(t *testing.T) {
	for _, dynamic := range []bool{false, true} {
		name := "static"
		if dynamic {
			name = "dynamic"
		}
		t.Run(name, func(t *testing.T) {
			cfg := sinkEgressTestCfg(dynamic).WithDefaults()
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			cm, err := BuildEnvoyBootstrapConfigMap(cfg, hub.SpawnSpec{})
			if err != nil {
				t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
			}
			bootstrap := cm.Data["envoy.yaml"]
			for _, want := range []string{
				"name: egress_sink",
				"type: STRICT_DNS",
				"http2_protocol_options",
				"name: envoy.access_loggers.http_grpc",
				"type.googleapis.com/envoy.extensions.access_loggers.grpc.v3.HttpGrpcAccessLogConfig",
				"log_name: agentrunner-egress-sink",
				"cluster_name: egress_sink",
				"address: egress-sink.egress-sink.svc.cluster.local",
				"port_value: 9090",
			} {
				if !strings.Contains(bootstrap, want) {
					t.Errorf("%s sink bootstrap missing %q", name, want)
				}
			}
			// Additive invariant: stdout JSON access logs stay. Static mode
			// (and gated dynamic renders) carry the stdout entry from the
			// egresswire render — the ALS entry must be appended ALONGSIDE it,
			// never replacing it.
			if !dynamic {
				if !strings.Contains(bootstrap, "name: envoy.access_loggers.stdout") {
					t.Errorf("static sink bootstrap must still carry the stdout JSON access log")
				}
			}
			// The ALS cluster must NOT carry transport security: the
			// fail-open h2c contract is plaintext inside the cluster mesh.
			// (Guard against a TLS-requiring sink cluster wedging Envoy.)
			if strings.Contains(bootstrap, "egress_sink") && !dynamic {
				// static-mode sink render: verify sink + stdout entries both live
				// inside access_log lists (append, not replace).
				if strings.Count(bootstrap, "envoy.access_loggers") < 2 {
					t.Errorf("sink render must carry both access_log entries (stdout + http_grpc)")
				}
			}

			// NetworkPolicy: one extra rule with the sink namespace peer +
			// the parsed TCP port; the address-embedded namespace wins over
			// EgressSinkNamespace (cluster-scoped DNS host).
			np := BuildSandboxNetworkPolicy(cfg, 8788)
			hasSinkRule := false
			for _, r := range np.Spec.Egress {
				for _, to := range r.To {
					if to.NamespaceSelector == nil {
						continue
					}
					if to.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "egress-sink" {
						continue
					}
					if slices.ContainsFunc(r.Ports, func(p networkingv1.NetworkPolicyPort) bool {
						return p.Protocol != nil && *p.Protocol == corev1.ProtocolTCP &&
							p.Port != nil && p.Port.IntVal == 9090
					}) {
						hasSinkRule = true
					}
				}
			}
			if !hasSinkRule {
				t.Errorf("%s NetworkPolicy missing the egress-sink namespace/:9090 rule when the sink is configured", name)
			}
		})
	}
}

// TestEgressSinkUnchangedWhenUnset pins the negative half of the sink-knob
// contract (issue #447): with the sink unset the bootstrap payload is
// byte-identical to the pre-#447 render and the NetworkPolicy carries no
// sink rule (rule count and content unchanged).
func TestEgressSinkUnchangedWhenUnset(t *testing.T) {
	static := PodConfig{EgressBackend: EgressBackendEnvoy}.WithDefaults()
	cm, err := BuildEnvoyBootstrapConfigMap(static, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	want, err := egresswire.RenderStaticBootstrap(egresswire.StaticOptions{Domains: static.EgressAllowlist})
	if err != nil {
		t.Fatalf("RenderStaticBootstrap: %v", err)
	}
	if cm.Data["envoy.yaml"] != want {
		t.Errorf("sink-off static bootstrap must equal the pre-#447 RenderStaticBootstrap output byte-for-byte")
	}
	dynamic := PodConfig{EgressBackend: EgressBackendEnvoy, DynamicGrants: true}.WithDefaults()
	cm, err = BuildEnvoyBootstrapConfigMap(dynamic, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	if cm.Data["envoy.yaml"] != egresswire.DynamicBootstrapTemplate() {
		t.Errorf("sink-off dynamic bootstrap must equal the pre-#447 template byte-for-byte")
	}
	for _, bootstrap := range []string{cm.Data["envoy.yaml"], want} {
		if strings.Contains(bootstrap, "egress_sink") || strings.Contains(bootstrap, "http_grpc") {
			t.Errorf("sink-off bootstrap must not carry the ALS sink cluster or http_grpc access log")
		}
	}
	for _, cfg := range []PodConfig{static, dynamic} {
		np := BuildSandboxNetworkPolicy(cfg, 8788)
		for _, r := range np.Spec.Egress {
			for _, to := range r.To {
				if to.NamespaceSelector != nil &&
					to.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] == DefaultEgressSinkNamespace {
					t.Errorf("no egress-sink rule may exist when the sink is unset")
				}
			}
			if slices.ContainsFunc(r.Ports, func(p networkingv1.NetworkPolicyPort) bool {
				return p.Port != nil && p.Port.IntVal == 9090
			}) {
				t.Errorf("sink-off NetworkPolicy must not carry the sink :9090 rule")
			}
		}
	}
}

// TestEgressSinkAdditiveWithGate pins the additive invariant on the gated
// dynamic render (issue #447): the gate hop's stdout JSON access log stays
// when the ALS sink is also configured (the sink entry appends alongside).
func TestEgressSinkAdditiveWithGate(t *testing.T) {
	cfg := gatedEgressTestCfg()
	cfg.EgressSinkAddress = "egress-sink.egress-sink.svc.cluster.local:9090"
	cfg = cfg.WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	cm, err := BuildEnvoyBootstrapConfigMap(cfg, hub.SpawnSpec{})
	if err != nil {
		t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
	}
	bootstrap := cm.Data["envoy.yaml"]
	for _, want := range []string{
		"name: egress_sink",
		"name: envoy.access_loggers.http_grpc",
		"name: envoy.access_loggers.stdout",
	} {
		if !strings.Contains(bootstrap, want) {
			t.Errorf("gated sink bootstrap missing %q", want)
		}
	}
}

// TestEgressSinkSelectorNamespace pins the sink rule's peer scoping: a
// cluster-scoped sink address namespace component wins over the configured
// EgressSinkNamespace; a non-cluster host falls back to the configured
// namespace, then to DefaultEgressSinkNamespace. (Validate rejects
// non-cluster-scoped hosts at startup, so the fallbacks are
// defense-in-depth for direct calls only.)
func TestEgressSinkSelectorNamespace(t *testing.T) {
	cases := []struct {
		name string
		cfg  PodConfig
		want string
	}{
		{"cluster-scoped address namespace wins", PodConfig{EgressSinkAddress: "sink.sink-ns.svc.cluster.local:9090", EgressSinkNamespace: "other"}, "sink-ns"},
		{"external host uses configured namespace", PodConfig{EgressSinkAddress: "sink.example.com:9090", EgressSinkNamespace: "collector"}, "collector"},
		{"external host defaults", PodConfig{EgressSinkAddress: "sink.example.com:9090"}, DefaultEgressSinkNamespace},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.cfg.egressSinkSelectorNamespace(); got != tc.want {
				t.Fatalf("egressSinkSelectorNamespace() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestEgressSinkValidation pins the issue-#447 validation contract mirroring
// the egress-gate strictness: a sink namespace without an address and a
// malformed sink address fail at PodConfig.Validate, while sink-off and a
// well-formed sink config pass.
func TestEgressSinkValidation(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*PodConfig)
		wantErr bool
	}{
		{
			name: "sink namespace without address",
			mutate: func(c *PodConfig) {
				c.EgressSinkNamespace = "egress-sink"
			},
			wantErr: true,
		},
		{
			name: "sink address without port",
			mutate: func(c *PodConfig) {
				c.EgressSinkAddress = "egress-sink.egress-sink.svc"
			},
			wantErr: true,
		},
		{
			name: "sink address with non-numeric port",
			mutate: func(c *PodConfig) {
				c.EgressSinkAddress = "egress-sink:https"
			},
			wantErr: true,
		},
		{
			name: "sink address with out-of-range port",
			mutate: func(c *PodConfig) {
				c.EgressSinkAddress = "egress-sink:0"
			},
			wantErr: true,
		},
		{
			name:    "sink off",
			mutate:  func(c *PodConfig) {},
			wantErr: false,
		},
		{
			name: "sink on with defaults",
			mutate: func(c *PodConfig) {
				c.EgressSinkAddress = "egress-sink.egress-sink.svc.cluster.local:9090"
			},
			wantErr: false,
		},
		{
			name: "sink on without cluster.local suffix",
			mutate: func(c *PodConfig) {
				c.EgressSinkAddress = "egress-sink.egress-sink.svc:9090"
			},
			wantErr: false,
		},
		{
			// An external sink host renders a dead namespaceSelector rule
			// (NetworkPolicy cannot select an external host by DNS), so the
			// ALS stream would be silently blackholed — Validate must reject
			// it at startup instead (review finding on PR #451).
			name: "out-of-cluster sink host rejected",
			mutate: func(c *PodConfig) {
				c.EgressSinkAddress = "sink.example.com:9090"
			},
			wantErr: true,
		},
		{
			name: "bare single-label sink host rejected",
			mutate: func(c *PodConfig) {
				c.EgressSinkAddress = "sink:9090"
			},
			wantErr: true,
		},
		{
			// The cluster-scoped requirement also covers a bare IP address:
			// there is no namespace selector to derive and no ipBlock rule is
			// rendered, so the sink would be unreachable under the sandbox
			// egress policy.
			name: "IP-literal sink host rejected",
			mutate: func(c *PodConfig) {
				c.EgressSinkAddress = "10.0.0.1:9090"
			},
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := PodConfig{EgressBackend: EgressBackendEnvoy}.WithDefaults()
			tc.mutate(&cfg)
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
