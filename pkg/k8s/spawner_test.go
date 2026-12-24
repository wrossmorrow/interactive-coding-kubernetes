package k8s

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	fstesting "k8s.io/client-go/testing"

	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func requireProxyProbes(t *testing.T, c corev1.Container) {
	t.Helper()
	// Envoy binds 127.0.0.1 only; kubelet TCPSocket probes dial the pod IP from
	// the node and can never succeed, so the startup probe must be an exec probe
	// that dials loopback from inside the container netns.
	if c.StartupProbe == nil {
		t.Fatal("envoy sidecar must configure a StartupProbe so kubelet delays the agent container until Envoy is listening")
	}
	exec := c.StartupProbe.Exec
	if exec == nil {
		t.Fatalf("envoy StartupProbe must be an Exec probe (envoy binds 127.0.0.1 only, unreachable by kubelet TCPSocket probes), got %+v", c.StartupProbe)
	}
	want := fmt.Sprintf("exec 3<>/dev/tcp/127.0.0.1/%d", DefaultEnvoyProxyPort)
	if len(exec.Command) != 3 || exec.Command[1] != "-c" || exec.Command[2] != want {
		t.Fatalf("envoy StartupProbe must exec-dial loopback port %d, got %v", DefaultEnvoyProxyPort, exec.Command)
	}
}

func TestBuildSandboxPodTopologyAndIsolation(t *testing.T) {
	cfg := PodConfig{
		GatewaySecretName:      "agent-gateway-token",
		GitHubAppSecretName:    "interactive-github-app",
		GitHubAppConfigMapName: "interactive-github-app-config",
		ModelCatalogConfigMap:  "session-model-catalog",
	}.WithDefaults()

	spec := hub.SpawnSpec{
		SessionID:   "019dbbc7-1111-2222-3333-444455556666",
		SessionName: "fix-tests",
		SessionKind: sessions.KindInteractive,
		Repo:        "wrossmorrow/k8s-agents",
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "scoped-secret",
	}

	pod := BuildSandboxPod(cfg, spec)

	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Fatal("AutomountServiceAccountToken must be false on sandbox pods")
	}
	if pod.Spec.EnableServiceLinks == nil || *pod.Spec.EnableServiceLinks {
		t.Fatal("EnableServiceLinks must be false on sandbox pods")
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Fatalf("RestartPolicy = %q, want Never", pod.Spec.RestartPolicy)
	}
	if len(pod.Spec.InitContainers) != 2 {
		t.Fatalf("expected 2 native sidecars (envoy + github-auth), got %d", len(pod.Spec.InitContainers))
	}
	if pod.Spec.InitContainers[0].Name != "envoy" || pod.Spec.InitContainers[1].Name != "github-auth" {
		t.Fatalf("unexpected sidecars: %s, %s", pod.Spec.InitContainers[0].Name, pod.Spec.InitContainers[1].Name)
	}
	if pod.Spec.InitContainers[1].StartupProbe == nil {
		t.Fatal("github-auth sidecar must configure StartupProbe so agent waits for /tokens/token")
	}
	requireProxyProbes(t, pod.Spec.InitContainers[0])

	// PSS "restricted" baseline (issue #432): pod-level hardening applies to
	// every container in the pod.
	if pod.Spec.SecurityContext == nil {
		t.Fatal("sandbox pod must set a pod-level SecurityContext")
	} else {
		if pod.Spec.SecurityContext.RunAsNonRoot == nil || !*pod.Spec.SecurityContext.RunAsNonRoot {
			t.Error("pod SecurityContext must set RunAsNonRoot=true")
		}
		// RunAsNonRoot alone is not kubelet-verifiable when an image ends in a
		// non-numeric USER (sandbox image uses `USER node`); the pod must pin a
		// numeric RunAsUser (uid of the node user, matching FSGroup).
		if pod.Spec.SecurityContext.RunAsUser == nil || *pod.Spec.SecurityContext.RunAsUser != 1000 {
			t.Errorf("pod SecurityContext RunAsUser = %+v, want 1000 (numeric uid; image USER is non-numeric)", pod.Spec.SecurityContext.RunAsUser)
		}
		if pod.Spec.SecurityContext.SeccompProfile == nil ||
			pod.Spec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
			t.Errorf("pod SecurityContext seccompProfile = %+v, want RuntimeDefault", pod.Spec.SecurityContext.SeccompProfile)
		}
		if pod.Spec.SecurityContext.FSGroup == nil || *pod.Spec.SecurityContext.FSGroup != 1000 {
			t.Errorf("pod SecurityContext FSGroup = %+v, want 1000", pod.Spec.SecurityContext.FSGroup)
		}
	}

	// github-auth sidecar: fully hardened, including a read-only rootfs.
	if ghAuthSC := pod.Spec.InitContainers[1].SecurityContext; ghAuthSC == nil {
		t.Fatal("github-auth sidecar must set a container SecurityContext")
	} else {
		if ghAuthSC.AllowPrivilegeEscalation == nil || *ghAuthSC.AllowPrivilegeEscalation {
			t.Error("github-auth must set AllowPrivilegeEscalation=false")
		}
		if ghAuthSC.Capabilities == nil || !slices.Contains(ghAuthSC.Capabilities.Drop, corev1.Capability("ALL")) {
			t.Errorf("github-auth must Drop ALL capabilities, got %+v", ghAuthSC.Capabilities)
		}
		if ghAuthSC.ReadOnlyRootFilesystem == nil || !*ghAuthSC.ReadOnlyRootFilesystem {
			t.Error("github-auth must set ReadOnlyRootFilesystem=true")
		}
	}

	// agent container: hardened but rootfs stays writable (toolchain images
	// need scratch space until /tmp and $HOME become emptyDirs).
	if agentSC := pod.Spec.Containers[0].SecurityContext; agentSC == nil {
		t.Fatal("agent container must set a container SecurityContext")
	} else {
		if agentSC.AllowPrivilegeEscalation == nil || *agentSC.AllowPrivilegeEscalation {
			t.Error("agent must set AllowPrivilegeEscalation=false")
		}
		if agentSC.Capabilities == nil || !slices.Contains(agentSC.Capabilities.Drop, corev1.Capability("ALL")) {
			t.Errorf("agent must Drop ALL capabilities, got %+v", agentSC.Capabilities)
		}
		if agentSC.ReadOnlyRootFilesystem != nil && *agentSC.ReadOnlyRootFilesystem {
			t.Error("agent must NOT set ReadOnlyRootFilesystem (toolchain images need a writable rootfs)")
		}
	}

	// github-auth must route GitHub API traffic through the in-pod envoy
	// listener (issue #425) so EGR-01 gated sandboxes can mint /tokens/token.
	ghEnv := map[string]string{}
	for _, e := range pod.Spec.InitContainers[1].Env {
		ghEnv[e.Name] = e.Value
	}
	for _, key := range []string{"HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"} {
		if ghEnv[key] != "http://127.0.0.1:10000" {
			t.Errorf("github-auth %s = %q, want http://127.0.0.1:10000", key, ghEnv[key])
		}
	}
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		if !strings.Contains(ghEnv[key], "localhost,127.0.0.1,::1") {
			t.Errorf("github-auth %s = %q, want it to contain localhost,127.0.0.1,::1", key, ghEnv[key])
		}
	}
	if len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Image != "ghcr.io/wrossmorrow/k8s-agents-sandbox-golang:latest" {
		t.Fatalf("unexpected main container: %+v", pod.Spec.Containers)
	}

	// Broker mode is opt-in (default off, issue #436): the golden render is
	// unchanged — the agent keeps the legacy /tokens mount and no container
	// carries any broker env.
	var agentTokensMount, hasBrokerEnv bool
	for _, m := range pod.Spec.Containers[0].VolumeMounts {
		if m.Name == "gh-token" && m.MountPath == "/tokens" && m.ReadOnly {
			agentTokensMount = true
		}
	}
	if !agentTokensMount {
		t.Fatal("default (broker-disabled) render must keep the agent /tokens mount")
	}
	for _, ctr := range append(append([]corev1.Container{}, pod.Spec.Containers...), pod.Spec.InitContainers...) {
		for _, ev := range ctr.Env {
			if ev.Name == "AGENTRUNNER_GH_BROKER_URL" || ev.Name == "GH_BROKER_MODE" || ev.Name == "GH_BROKER_ADDR" {
				hasBrokerEnv = true
			}
		}
	}
	if hasBrokerEnv {
		t.Fatal("default (broker-disabled) render must not set broker env")
	}
	if cmd := strings.Join(pod.Spec.InitContainers[1].StartupProbe.Exec.Command, " "); cmd != "test -s /tokens/token" {
		t.Fatalf("default github-auth StartupProbe = %q, want plain token check", cmd)
	}

	// Verify analyst sessions omit github-auth sidecar and wire analyst AGENTS.md + loopback /analyst credential proxy URL (no raw analyst token in env).
	analystSpec := spec
	analystSpec.SessionKind = sessions.KindAnalyst
	analystSpec.AnalystToken = "an_test_tok"
	analystPod := BuildSandboxPod(cfg, analystSpec)
	if len(analystPod.Spec.InitContainers) != 1 || analystPod.Spec.InitContainers[0].Name != "envoy" {
		t.Fatalf("analyst pod should only have envoy sidecar, got %+v", analystPod.Spec.InitContainers)
	}
	var hasAnalystMD, hasAnalystURL, hasAnalystTok bool
	for _, ev := range analystPod.Spec.Containers[0].Env {
		if ev.Name == "PI_AGENTS_MD" && ev.Value == "/opt/agents/analyst.md" {
			hasAnalystMD = true
		}
		if ev.Name == "SESSION_ANALYST_URL" && ev.Value == egresswire.CredentialProxyBaseURL+analystCredentialPrefix {
			hasAnalystURL = true
		}
		if ev.Name == "SESSION_ANALYST_TOKEN" {
			hasAnalystTok = true
		}
	}
	if !hasAnalystMD || !hasAnalystURL || hasAnalystTok {
		t.Fatalf("analyst pod env mismatch (hasAnalystMD=%v, hasAnalystURL=%v, hasAnalystTok=%v)", hasAnalystMD, hasAnalystURL, hasAnalystTok)
	}
}

func TestBuildSandboxPodGitHubBroker(t *testing.T) {
	cfg := PodConfig{
		GatewaySecretName:      "agent-gateway-token",
		GitHubAppSecretName:    "interactive-github-app",
		GitHubAppConfigMapName: "interactive-github-app-config",
		GitHubBroker:           true,
	}.WithDefaults()

	spec := hub.SpawnSpec{
		SessionID:   "019dbbc7-1111-2222-3333-444455556677",
		SessionName: "broker-push",
		SessionKind: sessions.KindInteractive,
		Repo:        "wrossmorrow/k8s-agents",
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "scoped-secret",
	}

	pod := BuildSandboxPod(cfg, spec)

	var gh *corev1.Container
	for i := range pod.Spec.InitContainers {
		if pod.Spec.InitContainers[i].Name == "github-auth" {
			gh = &pod.Spec.InitContainers[i]
		}
	}
	if gh == nil {
		t.Fatal("broker-mode interactive pod must include the github-auth sidecar")
	}
	agent := pod.Spec.Containers[0]

	// Zero readable GitHub bearer in the agent: no /tokens or gh-token
	// volume mount; the gh-token volume itself still exists for the sidecar.
	for _, m := range agent.VolumeMounts {
		if m.MountPath == "/tokens" || m.Name == "gh-token" {
			t.Fatalf("broker-mode agent must not mount %s at %s", m.Name, m.MountPath)
		}
	}
	var hasGhTokenVolume bool
	for _, v := range pod.Spec.Volumes {
		if v.Name == "gh-token" {
			hasGhTokenVolume = true
		}
	}
	if !hasGhTokenVolume {
		t.Fatal("gh-token volume must still exist for the github-auth sidecar")
	}

	// Agent env: the dual-mode gh shim + insteadOf transport point at the
	// loopback broker; GITHUB_REPO keeps feeding pi-sessiond's clone step.
	agentEnv := map[string]string{}
	for _, e := range agent.Env {
		agentEnv[e.Name] = e.Value
	}
	if agentEnv["AGENTRUNNER_GH_BROKER_URL"] != "http://"+DefaultGitHubBrokerAddr {
		t.Errorf("agent AGENTRUNNER_GH_BROKER_URL = %q, want http://%s", agentEnv["AGENTRUNNER_GH_BROKER_URL"], DefaultGitHubBrokerAddr)
	}
	if agentEnv["GITHUB_REPOSITORY"] != "wrossmorrow/k8s-agents" {
		t.Errorf("agent GITHUB_REPOSITORY = %q, want wrossmorrow/k8s-agents", agentEnv["GITHUB_REPOSITORY"])
	}
	if agentEnv["GITHUB_REPO"] != "wrossmorrow/k8s-agents" {
		t.Errorf("agent GITHUB_REPO = %q, want it kept for pi-sessiond's clone", agentEnv["GITHUB_REPO"])
	}
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		if !strings.Contains(agentEnv[key], "127.0.0.1") {
			t.Errorf("agent %s = %q, want it to contain 127.0.0.1 so broker dials bypass envoy", key, agentEnv[key])
		}
	}

	// github-auth env: write-mode broker on the shared addr, pinned to the
	// single repo, and the envoy proxy env (issue #425) still present.
	ghEnv := map[string]string{}
	for _, e := range gh.Env {
		ghEnv[e.Name] = e.Value
	}
	if ghEnv["GH_BROKER_MODE"] != "write" {
		t.Errorf("github-auth GH_BROKER_MODE = %q, want write", ghEnv["GH_BROKER_MODE"])
	}
	if ghEnv["GH_BROKER_ADDR"] != DefaultGitHubBrokerAddr {
		t.Errorf("github-auth GH_BROKER_ADDR = %q, want %s", ghEnv["GH_BROKER_ADDR"], DefaultGitHubBrokerAddr)
	}
	if ghEnv["GITHUB_REPO_NAME"] != "wrossmorrow/k8s-agents" {
		t.Errorf("github-auth GITHUB_REPO_NAME = %q, want wrossmorrow/k8s-agents", ghEnv["GITHUB_REPO_NAME"])
	}
	for _, key := range []string{"HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"} {
		if ghEnv[key] != "http://127.0.0.1:10000" {
			t.Errorf("github-auth %s = %q, want http://127.0.0.1:10000 (issue #425)", key, ghEnv[key])
		}
	}
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		if !strings.Contains(ghEnv[key], "localhost,127.0.0.1,::1") {
			t.Errorf("github-auth %s = %q, want it to contain localhost,127.0.0.1,::1", key, ghEnv[key])
		}
	}

	// Both probes prove the broker listener is up (refresh.sh binds it after
	// the first mint), not just the token file.
	for _, probe := range []struct {
		name string
		p    *corev1.Probe
	}{{"StartupProbe", gh.StartupProbe}, {"ReadinessProbe", gh.ReadinessProbe}} {
		if probe.p == nil || probe.p.Exec == nil {
			t.Fatalf("github-auth %s missing", probe.name)
		}
		cmd := strings.Join(probe.p.Exec.Command, " ")
		if !strings.Contains(cmd, "test -s /tokens/token") {
			t.Errorf("github-auth %s = %q, want token check", probe.name, cmd)
		}
		if !strings.Contains(cmd, "/dev/tcp/127.0.0.1/8585") {
			t.Errorf("github-auth %s = %q, want broker listener dial", probe.name, cmd)
		}
	}

	// Zero-repo interactive session: explicit legacy fallback — gh-broker
	// cannot run without GITHUB_REPO_NAME, so render exactly as today.
	zeroRepoSpec := spec
	zeroRepoSpec.SessionID = "019dbbc7-1111-2222-3333-444455556688"
	zeroRepoSpec.Repo = ""
	zeroRepoPod := BuildSandboxPod(cfg, zeroRepoSpec)
	zeroAgent := zeroRepoPod.Spec.Containers[0]
	var zeroTokensMount bool
	for _, m := range zeroAgent.VolumeMounts {
		if m.Name == "gh-token" && m.MountPath == "/tokens" {
			zeroTokensMount = true
		}
	}
	if !zeroTokensMount {
		t.Fatal("zero-repo session must keep the legacy /tokens mount")
	}
	for _, e := range zeroAgent.Env {
		if e.Name == "AGENTRUNNER_GH_BROKER_URL" || e.Name == "GITHUB_REPOSITORY" {
			t.Fatalf("zero-repo session must not set %s", e.Name)
		}
	}
	var zeroGh *corev1.Container
	for i := range zeroRepoPod.Spec.InitContainers {
		if zeroRepoPod.Spec.InitContainers[i].Name == "github-auth" {
			zeroGh = &zeroRepoPod.Spec.InitContainers[i]
		}
	}
	if zeroGh == nil {
		t.Fatal("zero-repo session must still include github-auth (legacy token mint)")
	}
	for _, e := range zeroGh.Env {
		if e.Name == "GH_BROKER_MODE" || e.Name == "GH_BROKER_ADDR" || e.Name == "GITHUB_REPO_NAME" {
			t.Fatalf("zero-repo session github-auth must not set %s", e.Name)
		}
	}
	if cmd := strings.Join(zeroGh.StartupProbe.Exec.Command, " "); cmd != "test -s /tokens/token" {
		t.Fatalf("zero-repo github-auth StartupProbe = %q, want plain token check", cmd)
	}
}

func TestBuildSandboxPodActiveDeadlineBackstop(t *testing.T) {
	base := PodConfig{
		GatewaySecretName:      "agent-gateway-token",
		GitHubAppSecretName:    "interactive-github-app",
		GitHubAppConfigMapName: "interactive-github-app-config",
		ModelCatalogConfigMap:  "session-model-catalog",
	}
	spec := hub.SpawnSpec{
		SessionID:   "019dbbc7-1111-2222-3333-444455556666",
		SessionName: "deadline-backstop",
		Repo:        "wrossmorrow/k8s-agents",
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "scoped-secret",
	}

	// 0 (default) must leave pod.Spec.ActiveDeadlineSeconds unset: WithDefaults
	// deliberately does NOT substitute DefaultActiveDeadlineSeconds so operators
	// can pass 0 (e.g. -k8s-active-deadline-seconds=0) to disable the backstop.
	unset := BuildSandboxPod(base.WithDefaults(), spec)
	if unset.Spec.ActiveDeadlineSeconds != nil {
		t.Fatalf("ActiveDeadlineSeconds = %d, want unset when configured as 0", *unset.Spec.ActiveDeadlineSeconds)
	}

	// Configured (> 0) must render onto the pod spec.
	cfg := base.WithDefaults()
	cfg.ActiveDeadlineSeconds = 60
	pod := BuildSandboxPod(cfg, spec)
	if pod.Spec.ActiveDeadlineSeconds == nil || *pod.Spec.ActiveDeadlineSeconds != 60 {
		t.Fatalf("ActiveDeadlineSeconds = %v, want 60", pod.Spec.ActiveDeadlineSeconds)
	}

	// The operator-facing default constant must be the documented 10h backstop.
	if DefaultActiveDeadlineSeconds != 36000 {
		t.Fatalf("DefaultActiveDeadlineSeconds = %d, want 36000", DefaultActiveDeadlineSeconds)
	}

	// Negative values are rejected at Validate time.
	bad := base.WithDefaults()
	bad.ActiveDeadlineSeconds = -1
	if err := bad.Validate(); err == nil {
		t.Fatal("Validate must reject negative ActiveDeadlineSeconds")
	}
}

func TestBuildSandboxNetworkPolicyBlocksMetadataAndLateralTraffic(t *testing.T) {
	np := BuildSandboxNetworkPolicy(PodConfig{}.WithDefaults(), 0)
	if len(np.Spec.Ingress) != 1 {
		t.Fatalf("expected 1 ingress rule (session-hub only), got %d", len(np.Spec.Ingress))
	}
	var blockedMetadata bool
	for _, rule := range np.Spec.Egress {
		for _, peer := range rule.To {
			if peer.IPBlock != nil && slices.Contains(peer.IPBlock.Except, "169.254.169.254/32") {
				blockedMetadata = true
			}
		}
	}
	if !blockedMetadata {
		t.Fatal("NetworkPolicy must explicitly exclude 169.254.169.254/32")
	}
}

func TestHubPortFromURL(t *testing.T) {
	cases := []struct {
		u        string
		fallback int32
		want     int32
	}{
		{"http://session-hub.session-system.svc.cluster.local:8788", 8787, 8788},
		{"https://hub.example.com:9443", 8787, 9443},
		{"http://hub.example.com", 8787, 80},
		{"https://hub.example.com", 8787, 443},
		{"", 8787, 8787},
		{"not a url", 8787, 8787},
		{"ftp://hub.example.com", 8787, 8787},
		{"http://hub.example.com:notaport", 8787, 8787},
		{"http://hub.example.com:0", 8787, 8787},
		{"http://hub.example.com:65536", 8787, 8787},
	}
	for _, tc := range cases {
		if got := HubPortFromURL(tc.u, tc.fallback); got != tc.want {
			t.Errorf("HubPortFromURL(%q, %d) = %d, want %d", tc.u, tc.fallback, got, tc.want)
		}
	}
}

func networkPolicyPortInt(t *testing.T, port *intstr.IntOrString) int32 {
	t.Helper()
	if port == nil {
		t.Fatal("expected a port")
	}
	return int32(port.IntValue())
}

func ingressPort(t *testing.T, np *networkingv1.NetworkPolicy) int32 {
	t.Helper()
	if len(np.Spec.Ingress) != 1 || len(np.Spec.Ingress[0].Ports) != 1 {
		t.Fatalf("expected exactly 1 ingress rule with 1 port, got %+v", np.Spec.Ingress)
	}
	return networkPolicyPortInt(t, np.Spec.Ingress[0].Ports[0].Port)
}

func hubEgressPort(t *testing.T, np *networkingv1.NetworkPolicy) int32 {
	t.Helper()
	for _, rule := range np.Spec.Egress {
		if len(rule.To) != 1 {
			continue
		}
		peer := rule.To[0]
		if peer.PodSelector == nil || peer.PodSelector.MatchLabels[LabelApp] != "session-hub" {
			continue
		}
		if len(rule.Ports) != 1 {
			t.Fatalf("expected 1 port on hub egress rule, got %+v", rule.Ports)
		}
		return networkPolicyPortInt(t, rule.Ports[0].Port)
	}
	t.Fatal("no egress rule targeting the session-hub service found")
	return 0
}

func TestBuildSandboxNetworkPolicyHubEgressPort(t *testing.T) {
	cfg := PodConfig{}.WithDefaults()

	// Single-listener mode: hub URL on the sessiond port; both ingress and
	// egress rules target 8787 (unchanged from pre-split behavior).
	single := BuildSandboxNetworkPolicy(cfg, 8787)
	if got := ingressPort(t, single); got != 8787 {
		t.Errorf("ingress port = %d, want 8787", got)
	}
	if got := hubEgressPort(t, single); got != 8787 {
		t.Errorf("egress hub port = %d, want 8787", got)
	}

	// Split-listener mode: hub URL on the internal port; the sandbox pod keeps
	// serving its own sessiond on 8787 (ingress), while egress to the hub service
	// moves to the internal port.
	split := BuildSandboxNetworkPolicy(cfg, 8788)
	if got := ingressPort(t, split); got != 8787 {
		t.Errorf("ingress port = %d, want 8787 (pod-side sessiond)", got)
	}
	if got := hubEgressPort(t, split); got != 8788 {
		t.Errorf("egress hub port = %d, want 8788", got)
	}

	// hubPort <= 0 falls back to the pod SessiondPort (backwards compatible).
	fallback := BuildSandboxNetworkPolicy(cfg, 0)
	if got := hubEgressPort(t, fallback); got != 8787 {
		t.Errorf("egress hub port (fallback) = %d, want 8787", got)
	}
}

func TestEnsureNamespacePoliciesUpdatesNetworkPolicyOnHubURLChange(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	ctx := context.Background()

	// Single-listener hub URL: the egress rule targets the sessiond port.
	single := hub.SpawnSpec{SessionID: "019dbbc7-3333-4444-5555-666677778888", HubURL: "http://session-hub.session-system.svc.cluster.local:8787"}
	if err := spawner.ensureNamespacePolicies(ctx, single); err != nil {
		t.Fatalf("first ensureNamespacePolicies: %v", err)
	}
	ep, err := cs.NetworkingV1().NetworkPolicies(cfg.Namespace).Get(ctx, NetworkPolicyName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get network policy: %v", err)
	}
	if got := hubEgressPort(t, ep); got != 8787 {
		t.Fatalf("initial egress hub port = %d, want 8787", got)
	}

	// Split-listener hub URL: the existing policy is updated to allow egress
	// to the internal port instead of the stale fixed port.
	split := hub.SpawnSpec{SessionID: "019dbbc7-3333-4444-5555-666677778888", HubURL: "http://session-hub.session-system.svc.cluster.local:8788"}
	if err := spawner.ensureNamespacePolicies(ctx, split); err != nil {
		t.Fatalf("second ensureNamespacePolicies: %v", err)
	}
	ep, err = cs.NetworkingV1().NetworkPolicies(cfg.Namespace).Get(ctx, NetworkPolicyName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get network policy after update: %v", err)
	}
	if got := hubEgressPort(t, ep); got != 8788 {
		t.Fatalf("updated egress hub port = %d, want 8788", got)
	}

	// Idempotence: a matching hub URL leaves the policy untouched.
	if err := spawner.ensureNamespacePolicies(ctx, split); err != nil {
		t.Fatalf("third ensureNamespacePolicies: %v", err)
	}
	ep, err = cs.NetworkingV1().NetworkPolicies(cfg.Namespace).Get(ctx, NetworkPolicyName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get network policy after idempotent call: %v", err)
	}
	if got := hubEgressPort(t, ep); got != 8788 {
		t.Fatalf("idempotent egress hub port = %d, want 8788", got)
	}
}

func TestEnsureNamespacePoliciesFailsClosedOnNetworkPolicyGetError(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	ctx := context.Background()

	// Simulate a transient API failure on the NetworkPolicy Get: the create
	// and update paths must not run, and the error must surface so Spawn
	// cannot proceed with a stale policy in place.
	creates := 0
	cs.PrependReactor("get", "networkpolicies", func(action fstesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("boom: simulated transient API latency")
	})
	cs.PrependReactor("create", "networkpolicies", func(action fstesting.Action) (bool, runtime.Object, error) {
		creates++
		return true, nil, nil
	})

	err := spawner.ensureNamespacePolicies(ctx, hub.SpawnSpec{SessionID: "019dbbc7-3333-4444-5555-666677778888", HubURL: "http://session-hub.session-system.svc.cluster.local:8787"})
	if err == nil {
		t.Fatal("ensureNamespacePolicies = nil, want the wrapped get error")
	}
	if !strings.Contains(err.Error(), "get sandbox networkpolicy") {
		t.Fatalf("error = %v, want a wrapped get error", err)
	}
	if creates != 0 {
		t.Fatalf("create called %d times, want 0 on Get failure", creates)
	}
}

// TestSpawnFreshReportsCreationVsAdoption verifies the freshness report
// behind the issue #923 generation bump: SpawnFresh returns created=true
// only when it genuinely created the pod; the adopt path (a live pod already
// holding the name, discovered when Running under-reported) reports
// created=false so the hub does not stamp a generation the adopted pod never
// saw in its env.
func TestSpawnFreshReportsCreationVsAdoption(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	spec := hub.SpawnSpec{
		SessionID:   "sess-k8s-fresh",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "agent",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-fresh",
	}
	ctx := context.Background()

	// Seed a live pod, as if a previous spawn (or a different hub replica)
	// already created it and Running under-reported it.
	live := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName(spec.SessionID), Namespace: cfg.Namespace},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.21",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(ctx, live, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create live pod: %v", err)
	}

	ep, created, err := spawner.SpawnFresh(ctx, spec)
	if err != nil {
		t.Fatalf("SpawnFresh (live pod present): %v", err)
	}
	if created {
		t.Fatal("SpawnFresh against a live pod reported created=true, want adoption (created=false)")
	}
	if ep != "http://10.42.0.21:8787" {
		t.Fatalf("endpoint = %q, want http://10.42.0.21:8787", ep)
	}

	// Remove the pod so the next SpawnFresh takes the create path.
	if err := spawner.Stop(ctx, spec.SessionID); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}

	// Simulate kubelet assigning a PodIP shortly after creation.
	go func() {
		for i := 0; i < 100; i++ {
			time.Sleep(25 * time.Millisecond)
			pod, err := cs.CoreV1().Pods(cfg.Namespace).Get(ctx, PodName(spec.SessionID), metav1.GetOptions{})
			if err != nil {
				continue
			}
			pod.Status.Phase = corev1.PodRunning
			pod.Status.PodIP = "10.42.0.22"
			if _, err := cs.CoreV1().Pods(cfg.Namespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{}); err == nil {
				return
			}
		}
	}()

	spawnCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ep, created, err = spawner.SpawnFresh(spawnCtx, spec)
	if err != nil {
		t.Fatalf("SpawnFresh (fresh create): %v", err)
	}
	if !created {
		t.Fatal("SpawnFresh (fresh create) reported created=false, want created=true")
	}
	if ep != "http://10.42.0.22:8787" {
		t.Fatalf("endpoint = %q, want http://10.42.0.22:8787", ep)
	}
}

func TestPodSpawnerLifecycleAndRediscovery(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	spec := hub.SpawnSpec{
		SessionID:   "sess-k8s-1",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "agent",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-123",
	}

	// Simulate kubelet assigning a PodIP and transitioning the Pod to Running shortly after creation.
	// Poll-retry (like the other pod-IP simulators in this file) so a slow pod
	// Create does not push the update past a single one-shot Get.
	go func() {
		for i := 0; i < 100; i++ {
			time.Sleep(25 * time.Millisecond)
			pod, err := cs.CoreV1().Pods(cfg.Namespace).Get(context.Background(), PodName(spec.SessionID), metav1.GetOptions{})
			if err != nil {
				continue
			}
			pod.UID = types.UID("uid-pod-1")
			pod.Status.Phase = corev1.PodRunning
			pod.Status.PodIP = "10.42.0.15"
			if _, err := cs.CoreV1().Pods(cfg.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{}); err == nil {
				return
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ep, err := spawner.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn failed: %v", err)
	}
	if ep != "http://10.42.0.15:8787" {
		t.Fatalf("endpoint = %q, want http://10.42.0.15:8787", ep)
	}

	// Verify envoy bootstrap ConfigMap, NetworkPolicy, and token Secret were created.
	if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(ctx, cfg.EnvoyBootstrapConfigMapName, metav1.GetOptions{}); err != nil {
		t.Fatalf("envoy bootstrap configmap missing: %v", err)
	}
	if _, err := cs.NetworkingV1().NetworkPolicies(cfg.Namespace).Get(ctx, NetworkPolicyName, metav1.GetOptions{}); err != nil {
		t.Fatalf("networkpolicy missing: %v", err)
	}
	if _, err := cs.CoreV1().Secrets(cfg.Namespace).Get(ctx, TokenSecretName(spec.SessionID), metav1.GetOptions{}); err != nil {
		t.Fatalf("token secret missing: %v", err)
	}

	// Simulate session-hub restart with a fresh PodSpawner instance -> rediscovers running PodIP and Secret token.
	spawner2 := NewPodSpawner(cs, cfg, nil)
	if got, ok := spawner2.Endpoint(spec.SessionID); !ok || got != "http://10.42.0.15:8787" {
		t.Fatalf("rediscovered endpoint = (%q, %v), want (http://10.42.0.15:8787, true)", got, ok)
	}
	if tok, ok := spawner2.LookupToken(spec.SessionID); !ok || tok != "tok-123" {
		t.Fatalf("rediscovered token = (%q, %v), want (tok-123, true)", tok, ok)
	}

	// Stop deletes the Pod via the restarted spawner instance.
	if err := spawner2.Stop(ctx, spec.SessionID); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if spawner2.Running(spec.SessionID) {
		t.Fatal("expected Running=false after Stop")
	}
}

func TestAgentContainerTerminatedInRunningPod(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	spec := hub.SpawnSpec{
		SessionID:   "sess-agent-exit",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "agent",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-agent-exit",
	}
	podName := PodName(spec.SessionID)

	// PodRunning pod with an IP, but the agent container has terminated while
	// a native sidecar keeps the pod phase Running.
	terminated := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: cfg.Namespace},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.99",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
				{Name: "envoy", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), terminated, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create terminated pod: %v", err)
	}

	// A stale cached endpoint must be invalidated, not blindly returned.
	spawner.setEndpoint(spec.SessionID, "http://10.42.0.99:8787")
	if ep, ok := spawner.Endpoint(spec.SessionID); ok {
		t.Fatalf("Endpoint with stale cache = (%q, true), want (\"\", false)", ep)
	}

	// Endpoint/Running must treat the pod as not running even though phase is Running.
	if ep, ok := spawner.Endpoint(spec.SessionID); ok {
		t.Fatalf("Endpoint = (%q, true), want (\"\", false) for terminated agent container", ep)
	}
	if spawner.Running(spec.SessionID) {
		t.Fatal("Running = true, want false for terminated agent container")
	}

	// WaitExit must return promptly for a terminated agent container.
	weCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	done := make(chan struct{})
	go func() {
		spawner.WaitExit(weCtx, spec.SessionID)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("WaitExit did not return for terminated agent container")
	}
	cancel()

	// Simulate kubelet bringing the replacement pod to Running with a new IP.
	go func() {
		for i := 0; i < 100; i++ {
			time.Sleep(50 * time.Millisecond)
			pod, err := cs.CoreV1().Pods(cfg.Namespace).Get(context.Background(), podName, metav1.GetOptions{})
			if err != nil || pod.Status.Phase != "" {
				continue
			}
			pod.Status.Phase = corev1.PodRunning
			pod.Status.PodIP = "10.42.0.100"
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			}
			_, _ = cs.CoreV1().Pods(cfg.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
		}
	}()

	// Spawn must delete the terminated pod and create a fresh one.
	ctx, cancel2 := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel2()
	ep, err := spawner.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn failed: %v", err)
	}
	if ep != "http://10.42.0.100:8787" {
		t.Fatalf("endpoint = %q, want http://10.42.0.100:8787", ep)
	}

	// Verify the old terminated pod was replaced by a fresh one.
	got, err := cs.CoreV1().Pods(cfg.Namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get replacement pod: %v", err)
	}
	if got.Status.PodIP != "10.42.0.100" {
		t.Fatalf("replacement pod IP = %q, want 10.42.0.100", got.Status.PodIP)
	}
	for _, cst := range got.Status.ContainerStatuses {
		if cst.Name == "agent" && cst.State.Terminated != nil {
			t.Fatal("agent container still terminated after Spawn replacement")
		}
	}
	if !spawner.Running(spec.SessionID) {
		t.Fatal("expected Running=true after respawn")
	}
}

func TestWatchExitIgnoresReplacedPodGeneration(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	exitCh := make(chan string, 1)
	spawner := NewPodSpawner(cs, cfg, func(id string) { exitCh <- id })

	spec := hub.SpawnSpec{SessionID: "sess-replaced-watcher"}
	podName := PodName(spec.SessionID)

	// The pod now occupying the name is a different generation (new UID)
	// whose agent has already terminated.
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: cfg.Namespace, UID: types.UID("uid-new-gen")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.50",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create replaced pod: %v", err)
	}

	// The stale watcher (started for the old generation) must stop silently
	// instead of firing onExit for the new generation.
	go spawner.watchExit(spec.SessionID, podName, types.UID("uid-old-gen"))
	select {
	case id := <-exitCh:
		t.Fatalf("onExit fired for replaced pod generation: %s", id)
	case <-time.After(4 * time.Second):
	}
}

func TestWatchExitStaysSilentDuringInFlightReplacement(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	exitCh := make(chan string, 1)
	spawner := NewPodSpawner(cs, cfg, func(id string) { exitCh <- id })
	spawner.exitPoll = 50 * time.Millisecond

	sessionID := "sess-replace-gap"
	podName := PodName(sessionID)
	// No pod exists: the old generation's watcher is in the delete->create
	// gap of a replacement that Spawn is currently performing.
	spawner.markReplacing(sessionID)
	defer spawner.unmarkReplacing(sessionID)
	go spawner.watchExit(sessionID, podName, types.UID("uid-old-gen"))

	// Many more than two ticks elapse while the replacement is in flight;
	// the stale watcher must stay silent even though the pod is missing.
	select {
	case id := <-exitCh:
		t.Fatalf("onExit fired while replacement in flight: %s", id)
	case <-time.After(1 * time.Second):
	}

	// Once the replacement mark is cleared (spawn failed / returned), the
	// watcher must report the exit on the next debounced ticks.
	spawner.unmarkReplacing(sessionID)
	select {
	case id := <-exitCh:
		if id != sessionID {
			t.Fatalf("onExit = %s, want %s", id, sessionID)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("onExit did not fire after replacement mark cleared")
	}
}

func TestSpawnFailsClearlyWhenStalePodSurvivesForceDelete(t *testing.T) {
	cs := fake.NewSimpleClientset()
	// Simulate a stuck deletion (finalizer / slow sidecar teardown): pod
	// Delete calls are acknowledged but the pod object stays behind.
	cs.PrependReactor("delete", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true
	spawner.deleteWait = 300 * time.Millisecond

	spec := hub.SpawnSpec{
		SessionID:   "sess-stuck-delete",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-stuck",
	}
	stalePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName(spec.SessionID), Namespace: cfg.Namespace, UID: types.UID("uid-stuck")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.77",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), stalePod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create stale pod: %v", err)
	}

	_, err := spawner.Spawn(context.Background(), spec)
	if err == nil {
		t.Fatal("Spawn succeeded, want a clear error while the stale pod still holds the name")
	}
	if !strings.Contains(err.Error(), "still exists after force-delete") {
		t.Fatalf("error = %q, want a clear force-delete message", err)
	}
	if spawner.isReplacing(spec.SessionID) {
		t.Fatal("replacement mark leaked after failed Spawn")
	}
}

func TestSpawnAdoptsConcurrentReplacementPod(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	tracker := cs.Tracker()
	// Deterministic stand-in for an overlapping Spawn (no per-session spawn
	// lock): as soon as the stale pod is force-deleted, a new-generation
	// pod (new UID, live agent) takes the same name.
	cs.PrependReactor("delete", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		del := action.(fstesting.DeleteAction)
		podsGVR := corev1.SchemeGroupVersion.WithResource("pods")
		_ = tracker.Delete(podsGVR, cfg.Namespace, del.GetName())
		concurrent := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: del.GetName(), Namespace: cfg.Namespace, UID: types.UID("uid-new-gen")},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: "10.42.0.200",
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				},
			},
		}
		_ = tracker.Add(concurrent)
		return true, nil, nil
	})
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true
	spawner.deleteWait = 500 * time.Millisecond

	spec := hub.SpawnSpec{
		SessionID:   "sess-concurrent-replace",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-concurrent",
	}
	stalePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName(spec.SessionID), Namespace: cfg.Namespace, UID: types.UID("uid-old")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.77",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), stalePod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create stale pod: %v", err)
	}

	// The concurrent replacement pod occupies the name while the stale pod
	// is being deleted; waitDeleted must return early on the foreign UID
	// and Spawn must adopt the replacement instead of failing with a
	// stale-pod error.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ep, err := spawner.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn with concurrent replacement pod failed: %v", err)
	}
	if ep != "http://10.42.0.200:8787" {
		t.Fatalf("endpoint = %q, want adopted http://10.42.0.200:8787", ep)
	}
	// The concurrent-generation pod must survive, not be replaced again.
	got, err := cs.CoreV1().Pods(cfg.Namespace).Get(ctx, PodName(spec.SessionID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get replacement pod: %v", err)
	}
	if got.UID != "uid-new-gen" {
		t.Fatalf("pod UID = %q, want adopted uid-new-gen", got.UID)
	}
	if spawner.isReplacing(spec.SessionID) {
		t.Fatal("replacement mark leaked after adopting concurrent pod")
	}
}

func TestSpawnFailsClearlyWhenDeletionCannotBeConfirmed(t *testing.T) {
	cs := fake.NewSimpleClientset()
	// Deletions are acked but do not remove the pod, and every pod Get after
	// the preflight and existing-pod lookups fails with a transient API
	// error: waitDeleted polls into the deadline, and the confirmation
	// re-Get must surface the API error instead of falling through to a
	// Create that could hit AlreadyExists.
	cs.PrependReactor("delete", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})
	gets := 0
	cs.PrependReactor("get", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		gets++
		if gets > 2 {
			return true, nil, fmt.Errorf("api server unavailable")
		}
		return false, nil, nil
	})
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true
	spawner.deleteWait = 300 * time.Millisecond

	spec := hub.SpawnSpec{
		SessionID:   "sess-unconfirmed-delete",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-unconfirmed",
	}
	stalePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName(spec.SessionID), Namespace: cfg.Namespace, UID: types.UID("uid-stuck")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.77",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), stalePod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create stale pod: %v", err)
	}

	_, err := spawner.Spawn(context.Background(), spec)
	if err == nil {
		t.Fatal("Spawn succeeded, want a clear error when the deletion cannot be confirmed")
	}
	if !strings.Contains(err.Error(), "confirm deletion of stale sandbox pod") {
		t.Fatalf("error = %q, want a clear deletion-confirmation message", err)
	}
	if spawner.isReplacing(spec.SessionID) {
		t.Fatal("replacement mark leaked after failed Spawn")
	}
}

func TestEndpointMemoizesLiveValidationWithinTTL(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)

	running := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName("sess-memo"), Namespace: cfg.Namespace},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.50",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), running, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create pod: %v", err)
	}

	gets := 0
	cs.PrependReactor("get", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		gets++
		return false, nil, nil
	})

	// A running pod is verified live once, then served from the memo
	// within the TTL: the proxy hot path must not pay a Get per request.
	if ep, ok := spawner.Endpoint("sess-memo"); !ok || ep != "http://10.42.0.50:8787" {
		t.Fatalf("Endpoint = (%q, %v), want running endpoint", ep, ok)
	}
	if _, ok := spawner.Endpoint("sess-memo"); !ok {
		t.Fatal("memoized Endpoint = not ok, want the validated endpoint")
	}
	if gets != 1 {
		t.Fatalf("pod Gets = %d, want 1 (second call served from the memo)", gets)
	}

	// After the TTL expires the endpoint is verified live again.
	spawner.liveCheckTTL = 10 * time.Millisecond
	time.Sleep(20 * time.Millisecond)
	if _, ok := spawner.Endpoint("sess-memo"); !ok {
		t.Fatal("Endpoint after TTL expiry = not ok")
	}
	if gets != 2 {
		t.Fatalf("pod Gets = %d, want 2 after TTL expiry", gets)
	}

	// Not-running outcomes are never memoized: rejoin/pause/close decisions
	// depend on them being current.
	for i := 0; i < 2; i++ {
		if _, ok := spawner.Endpoint("sess-missing"); ok {
			t.Fatal("Endpoint for a missing pod = ok, want not ok")
		}
	}
	if gets != 4 {
		t.Fatalf("pod Gets = %d, want 4 (negative results are not memoized)", gets)
	}

	// A cleared endpoint invalidates the memo even within the TTL.
	spawner.liveCheckTTL = time.Hour
	spawner.setEndpoint("sess-memo", "http://10.42.0.50:8787")
	spawner.compareAndClearEndpoint("sess-memo", "http://10.42.0.50:8787")
	before := gets
	if _, ok := spawner.Endpoint("sess-memo"); !ok {
		t.Fatal("Endpoint after cache clear = not ok, want live re-validation")
	}
	if gets != before+1 {
		t.Fatalf("pod Gets = %d, want %d (cleared endpoint must force a live check)", gets, before+1)
	}
}

func TestSpawnFailsClearlyOnTransientPreflightError(t *testing.T) {
	cs := fake.NewSimpleClientset()
	// The first pod Get (Endpoint's live check) succeeds; the preflight Get
	// fails transiently, so Spawn must fail with a clear error instead of
	// proceeding to the token-secret re-create against an unknown pod-name
	// state (which could clobber a live concurrent pod's bearer token).
	gets := 0
	cs.PrependReactor("get", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		gets++
		if gets > 1 {
			return true, nil, fmt.Errorf("api server unavailable")
		}
		return false, nil, nil
	})
	for _, verb := range []string{"delete", "create"} {
		for _, kind := range []string{"secrets", "pods"} {
			verb, kind := verb, kind
			cs.PrependReactor(verb, kind, func(action fstesting.Action) (bool, runtime.Object, error) {
				t.Fatalf("%s %s issued despite transient preflight error", verb, kind)
				return false, nil, nil
			})
		}
	}
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	spec := hub.SpawnSpec{
		SessionID:   "sess-preflight-transient",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-preflight-transient",
	}
	_, err := spawner.Spawn(context.Background(), spec)
	if err == nil {
		t.Fatal("Spawn succeeded, want a clear error on a transient preflight Get")
	}
	if !strings.Contains(err.Error(), "preflight get sandbox pod") {
		t.Fatalf("error = %q, want a clear preflight message", err)
	}
	if spawner.isReplacing(spec.SessionID) {
		t.Fatal("replacement mark leaked after failed Spawn")
	}
}

func TestCompareAndClearEndpointKeepsFreshEntry(t *testing.T) {
	spawner := NewPodSpawner(fake.NewSimpleClientset(), PodConfig{Namespace: "interactive-sessions"}.WithDefaults(), nil)

	// A stale cached value matching the current entry is cleared...
	spawner.setEndpoint("s1", "http://10.42.0.1:8787")
	spawner.compareAndClearEndpoint("s1", "http://10.42.0.1:8787")
	spawner.mu.RLock()
	_, stillThere := spawner.endpoints["s1"]
	spawner.mu.RUnlock()
	if stillThere {
		t.Fatal("stale endpoint not cleared")
	}

	// ...but a concurrent Spawn's fresh entry must survive an invalidation
	// triggered by an older Get that captured the previous value.
	spawner.setEndpoint("s2", "http://10.42.0.2:8787")
	spawner.compareAndClearEndpoint("s2", "http://10.42.0.1:8787")
	spawner.mu.RLock()
	fresh := spawner.endpoints["s2"]
	spawner.mu.RUnlock()
	if fresh != "http://10.42.0.2:8787" {
		t.Fatalf("fresh endpoint = %q, want http://10.42.0.2:8787 kept", fresh)
	}
}

func TestSpawnAdoptFailsWhenReplacementUnhealthy(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	tracker := cs.Tracker()
	// As with the adopt-success test, a new-generation pod takes the name
	// when the stale one is deleted — but its PodIP is unreachable, so the
	// adopt path's health check must fail the adopt instead of returning a
	// dead endpoint as success.
	cs.PrependReactor("delete", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		del := action.(fstesting.DeleteAction)
		podsGVR := corev1.SchemeGroupVersion.WithResource("pods")
		_ = tracker.Delete(podsGVR, cfg.Namespace, del.GetName())
		concurrent := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: del.GetName(), Namespace: cfg.Namespace, UID: types.UID("uid-new-gen")},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: "10.42.0.200",
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				},
			},
		}
		_ = tracker.Add(concurrent)
		return true, nil, nil
	})
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.deleteWait = 500 * time.Millisecond
	spawner.healthyWait = 500 * time.Millisecond
	// Health checks enabled (skipHealthCheck stays false).

	spec := hub.SpawnSpec{
		SessionID:   "sess-unhealthy-adopt",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-unhealthy-adopt",
	}
	stalePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName(spec.SessionID), Namespace: cfg.Namespace, UID: types.UID("uid-old")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.77",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), stalePod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create stale pod: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := spawner.Spawn(ctx, spec); err == nil {
		t.Fatal("Spawn adopted an unhealthy replacement pod, want a health check error")
	} else if !strings.Contains(err.Error(), "health check failed") {
		t.Fatalf("error = %q, want a replacement health check failure", err)
	}
	// The concurrent pod must not be deleted by the failed adopt (it is not
	// ours to Stop); the creator Spawn owns its lifecycle.
	got, err := cs.CoreV1().Pods(cfg.Namespace).Get(ctx, PodName(spec.SessionID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get replacement pod: %v", err)
	}
	if got.UID != "uid-new-gen" {
		t.Fatalf("pod UID = %q, want uid-new-gen (failed adopt must not Stop the pod)", got.UID)
	}
}

func TestSpawnMutesWatcherForEntireCall(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	// Slow the token secret Create so Spawn stays in flight (past the
	// preflight Get and past any stale-pod cleanup) while the test
	// observes the replacement mute — the mute must cover the whole call,
	// not just the delete->create gap.
	cs.PrependReactor("create", "secrets", func(action fstesting.Action) (bool, runtime.Object, error) {
		time.Sleep(300 * time.Millisecond)
		return false, nil, nil
	})
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	spec := hub.SpawnSpec{
		SessionID:   "sess-mute-window",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-mute-window",
	}

	// Simulate kubelet assigning the fresh pod an IP.
	go func() {
		for i := 0; i < 100; i++ {
			time.Sleep(20 * time.Millisecond)
			pod, err := cs.CoreV1().Pods(cfg.Namespace).Get(context.Background(), PodName(spec.SessionID), metav1.GetOptions{})
			if err != nil || pod.Status.Phase != "" {
				continue
			}
			pod.Status.Phase = corev1.PodRunning
			pod.Status.PodIP = "10.42.0.60"
			_, _ = cs.CoreV1().Pods(cfg.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
			return
		}
	}()

	done := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		defer close(done)
		_, _ = spawner.Spawn(ctx, spec)
	}()

	// While Spawn is in flight (blocked in the slow secret Create), the
	// old generation's watcher must already be muted.
	time.Sleep(100 * time.Millisecond)
	if !spawner.isReplacing(spec.SessionID) {
		t.Fatal("replacement mute not held for the whole Spawn (not set during the in-flight call)")
	}
	<-done
	if spawner.isReplacing(spec.SessionID) {
		t.Fatal("replacement mark leaked after Spawn returned")
	}
}

func TestSpawnAdoptsConcurrentPodOnCreateAlreadyExists(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	stalePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName("sess-create-aex"), Namespace: cfg.Namespace, UID: types.UID("uid-old")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.77",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), stalePod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create stale pod: %v", err)
	}

	tracker := cs.Tracker()
	// The name is released when the stale pod is deleted, but by the time
	// this Spawn's own pod Create runs, a concurrent Spawn has created the
	// replacement: the Create returns AlreadyExists and a new-generation
	// pod now occupies the name.
	cs.PrependReactor("create", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		create := action.(fstesting.CreateAction)
		obj := create.GetObject().(*corev1.Pod)
		concurrent := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: obj.Name, Namespace: cfg.Namespace, UID: types.UID("uid-new-gen")},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: "10.42.0.200",
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				},
			},
		}
		_ = tracker.Add(concurrent)
		return true, nil, apierrors.NewAlreadyExists(corev1.Resource("pods"), obj.Name)
	})
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	spec := hub.SpawnSpec{
		SessionID:   "sess-create-aex",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-create-aex",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ep, err := spawner.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn with AlreadyExists pod Create failed: %v", err)
	}
	if ep != "http://10.42.0.200:8787" {
		t.Fatalf("endpoint = %q, want adopted http://10.42.0.200:8787", ep)
	}
	got, err := cs.CoreV1().Pods(cfg.Namespace).Get(ctx, PodName(spec.SessionID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get replacement pod: %v", err)
	}
	if got.UID != "uid-new-gen" {
		t.Fatalf("pod UID = %q, want adopted uid-new-gen", got.UID)
	}
	// The token secret this Spawn (re)created must be bound to the adopted
	// pod for GC, not left orphaned.
	sec, err := cs.CoreV1().Secrets(cfg.Namespace).Get(ctx, TokenSecretName(spec.SessionID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get token secret: %v", err)
	}
	if len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != "uid-new-gen" || sec.OwnerReferences[0].Kind != "Pod" {
		t.Fatalf("secret owner refs = %+v, want exactly one Pod ref with UID uid-new-gen", sec.OwnerReferences)
	}
}

func TestSpawnAEXAdoptFailureKeepsSharedSecret(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName("sess-aex-fail"), Namespace: cfg.Namespace, UID: types.UID("uid-old")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.77",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
			},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create stale pod: %v", err)
	}
	tracker := cs.Tracker()
	cs.PrependReactor("create", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		create := action.(fstesting.CreateAction)
		obj := create.GetObject().(*corev1.Pod)
		// The concurrent replacement has an IP but is unreachable, so the
		// adopt's health check fails.
		concurrent := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: obj.Name, Namespace: cfg.Namespace, UID: types.UID("uid-new-gen")},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: "10.42.0.200",
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				},
			},
		}
		_ = tracker.Add(concurrent)
		return true, nil, apierrors.NewAlreadyExists(corev1.Resource("pods"), obj.Name)
	})
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.healthyWait = 500 * time.Millisecond
	// Health checks enabled (skipHealthCheck stays false).

	spec := hub.SpawnSpec{
		SessionID:   "sess-aex-fail",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-aex-fail",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := spawner.Spawn(ctx, spec); err == nil {
		t.Fatal("Spawn succeeded, want the failed adopt to surface an error")
	} else if !strings.Contains(err.Error(), "health check failed") {
		t.Fatalf("error = %q, want a replacement health check failure", err)
	}
	// The shared token secret must survive a failed adopt: the adopted pod
	// is still alive (its creator owns its lifecycle) and authenticates
	// against it, so deleting it would brick the replacement session. It
	// must also stay bound to the pod for GC.
	sec, err := cs.CoreV1().Secrets(cfg.Namespace).Get(ctx, TokenSecretName(spec.SessionID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("token secret after failed adopt: %v, want kept (pod still alive)", err)
	}
	if len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].UID != "uid-new-gen" || sec.OwnerReferences[0].Kind != "Pod" {
		t.Fatalf("secret owner refs = %+v, want exactly one Pod ref with UID uid-new-gen", sec.OwnerReferences)
	}
}

func TestSpawnReusesConcurrentSecretOnCreateAlreadyExists(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	tracker := cs.Tracker()
	// A concurrent Spawn creates the token secret between our Delete and
	// Create; the Create returns AlreadyExists.
	cs.PrependReactor("create", "secrets", func(action fstesting.Action) (bool, runtime.Object, error) {
		concurrent := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: TokenSecretName("sess-secret-aex"), Namespace: cfg.Namespace},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"token": []byte("tok-other-gen")},
		}
		_ = tracker.Add(concurrent)
		return true, nil, apierrors.NewAlreadyExists(corev1.Resource("secrets"), concurrent.Name)
	})
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	spec := hub.SpawnSpec{
		SessionID:   "sess-secret-aex",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-this-spawn",
	}

	// Simulate kubelet assigning the pod an IP.
	go func() {
		for i := 0; i < 100; i++ {
			time.Sleep(20 * time.Millisecond)
			pod, err := cs.CoreV1().Pods(cfg.Namespace).Get(context.Background(), PodName(spec.SessionID), metav1.GetOptions{})
			if err != nil || pod.Status.Phase != "" {
				continue
			}
			pod.Status.Phase = corev1.PodRunning
			pod.Status.PodIP = "10.42.0.61"
			_, _ = cs.CoreV1().Pods(cfg.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
			return
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := spawner.Spawn(ctx, spec); err != nil {
		t.Fatalf("Spawn with AlreadyExists secret Create failed: %v", err)
	}
	// The concurrent secret's content must be preserved (not clobbered by
	// this Spawn's token): the pod reads it at container start.
	sec, err := cs.CoreV1().Secrets(cfg.Namespace).Get(ctx, TokenSecretName(spec.SessionID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get token secret: %v", err)
	}
	if string(sec.Data["token"]) != "tok-other-gen" {
		t.Fatalf("secret token = %q, want the concurrent tok-other-gen preserved", string(sec.Data["token"]))
	}
	if len(sec.OwnerReferences) != 1 || sec.OwnerReferences[0].Kind != "Pod" || sec.OwnerReferences[0].Name != PodName(spec.SessionID) {
		t.Fatalf("secret owner refs = %+v, want exactly one Pod ref for GC", sec.OwnerReferences)
	}
}

func TestSpawnPodCreateFailureKeepsReusedSecret(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	tracker := cs.Tracker()
	cs.PrependReactor("create", "secrets", func(action fstesting.Action) (bool, runtime.Object, error) {
		concurrent := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: TokenSecretName("sess-pod-fail"), Namespace: cfg.Namespace},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"token": []byte("tok-other-gen")},
		}
		_ = tracker.Add(concurrent)
		return true, nil, apierrors.NewAlreadyExists(corev1.Resource("secrets"), concurrent.Name)
	})
	cs.PrependReactor("create", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewInternalError(fmt.Errorf("api server unavailable"))
	})
	spawner := NewPodSpawner(cs, cfg, nil)

	spec := hub.SpawnSpec{
		SessionID:   "sess-pod-fail",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-this-spawn",
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := spawner.Spawn(ctx, spec); err == nil {
		t.Fatal("Spawn succeeded, want the pod Create failure to surface")
	} else if !strings.Contains(err.Error(), "api server unavailable") {
		t.Fatalf("error = %q, want the pod Create failure", err)
	}
	// The secret was reused from the concurrent Spawn, so the failed pod
	// Create must not delete it (it may be bound to a healthy concurrent
	// pod that authenticates against it).
	sec, err := cs.CoreV1().Secrets(cfg.Namespace).Get(ctx, TokenSecretName(spec.SessionID), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("token secret after failed pod Create: %v, want kept (reused, not ours)", err)
	}
	if string(sec.Data["token"]) != "tok-other-gen" {
		t.Fatalf("secret token = %q, want tok-other-gen intact", string(sec.Data["token"]))
	}
}

func TestWaitDeletedReturnsEarlyOnForeignUID(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	tracker := cs.Tracker()
	cs.PrependReactor("delete", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		del := action.(fstesting.DeleteAction)
		podsGVR := corev1.SchemeGroupVersion.WithResource("pods")
		_ = tracker.Delete(podsGVR, cfg.Namespace, del.GetName())
		concurrent := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: del.GetName(), Namespace: cfg.Namespace, UID: types.UID("uid-new-gen")},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: "10.42.0.200",
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				},
			},
		}
		_ = tracker.Add(concurrent)
		return true, nil, nil
	})
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true
	// A long delete deadline: if waitDeleted does not return early on the
	// foreign-UID pod, the short ctx below expires first and Spawn fails.
	spawner.deleteWait = 30 * time.Second

	spec := hub.SpawnSpec{
		SessionID:   "sess-early-wait",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-early-wait",
	}
	stalePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName(spec.SessionID), Namespace: cfg.Namespace, UID: types.UID("uid-old")},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.77",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
			},
		},
	}
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(context.Background(), stalePod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create stale pod: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	ep, err := spawner.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn failed: %v (waitDeleted did not return early on the foreign-UID pod?)", err)
	}
	if ep != "http://10.42.0.200:8787" {
		t.Fatalf("endpoint = %q, want adopted http://10.42.0.200:8787", ep)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Spawn took %v, want well under the 30s deleteWait deadline", d)
	}
}

func TestReplacingMarkRefcountsOverlappingSpawns(t *testing.T) {
	spawner := NewPodSpawner(fake.NewSimpleClientset(), PodConfig{Namespace: "interactive-sessions"}.WithDefaults(), nil)
	sessionID := "sess-refcount"

	if spawner.isReplacing(sessionID) {
		t.Fatal("isReplacing = true before any mark")
	}
	// Two overlapping Spawns for the same session: the first one's deferred
	// unmark must not lift the mute while the second is still in its gap.
	spawner.markReplacing(sessionID)
	spawner.markReplacing(sessionID)
	spawner.unmarkReplacing(sessionID)
	if !spawner.isReplacing(sessionID) {
		t.Fatal("isReplacing = false after one of two overlapping marks cleared")
	}
	spawner.unmarkReplacing(sessionID)
	if spawner.isReplacing(sessionID) {
		t.Fatal("isReplacing = true after all marks cleared")
	}
	// Unmark with no outstanding mark is a no-op (never drives count negative).
	spawner.unmarkReplacing(sessionID)
	spawner.markReplacing(sessionID)
	if !spawner.isReplacing(sessionID) {
		t.Fatal("isReplacing = false after mark")
	}
	spawner.unmarkReplacing(sessionID)
	if spawner.isReplacing(sessionID) {
		t.Fatal("isReplacing = true after mark cleared")
	}
}

func TestBuildSandboxPodNonPlannerNoMCPEnv(t *testing.T) {
	cfg := PodConfig{}.WithDefaults()
	for _, kind := range []sessions.Kind{sessions.KindInteractive, sessions.KindAnalyst} {
		pod := BuildSandboxPod(cfg, hub.SpawnSpec{
			SessionID:   "sess-nomcp-1",
			SessionName: "work",
			SessionKind: kind,
			Repo:        "wrossmorrow/k8s-agents",
			HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
			HubToken:    "tok",
			McpToken:    "pmcp_sess-nomcp-1.derivedmac",
		})
		for _, ev := range pod.Spec.Containers[0].Env {
			if ev.Name == "SESSION_HUB_MCP_TOKEN" || ev.Name == "SESSION_HUB_MCP_URL" {
				t.Fatalf("%s pod must not set %s (planner-only MCP wiring, issue #683)", kind, ev.Name)
			}
		}
	}
}

func TestBuildTokenSecretAndLookupAnalystToken(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	ctx := context.Background()

	// Defense in depth: non-analyst sessions must never get analyst-token even if passed one.
	interactiveSec := BuildTokenSecret(cfg.Namespace, "sess-int-1", sessions.KindInteractive, "hub-tok-int", "rpc-tok-int", "spurious-analyst-tok", "spurious-mcp-tok")
	if _, ok := interactiveSec.Labels[LabelKind]; ok {
		t.Fatalf("interactive secret should not carry analyst label, got %q", interactiveSec.Labels[LabelKind])
	}
	if _, ok := interactiveSec.Data["analyst-token"]; ok {
		t.Fatal("interactive secret should not carry analyst-token")
	}
	if _, ok := interactiveSec.Data["mcp-token"]; ok {
		t.Fatal("interactive secret should not carry mcp-token")
	}
	if got := string(interactiveSec.Data["rpc-token"]); got != "rpc-tok-int" {
		t.Fatalf("interactive secret Data[rpc-token] = %q, want %q", got, "rpc-tok-int")
	}

	// EGR-14a (issue #407): an empty rpcToken (no-sink-hop / pre-#407 session) stores no key.
	legacySec := BuildTokenSecret(cfg.Namespace, "sess-sq-1", sessions.KindInteractive, "hub-tok-sq", "", "", "")
	if _, ok := legacySec.Data["rpc-token"]; ok {
		t.Fatal("secret with empty rpcToken must not carry the rpc-token key")
	}

	analystTok := "an_sess-an-1.deadbeef"
	analystSec := BuildTokenSecret(cfg.Namespace, "sess-an-1", sessions.KindAnalyst, "hub-tok-an", "rpc-tok-an", analystTok, "")
	if analystSec.Labels[LabelKind] != string(sessions.KindAnalyst) {
		t.Fatalf("analyst secret label = %q, want %q", analystSec.Labels[LabelKind], sessions.KindAnalyst)
	}
	if got := string(analystSec.Data["analyst-token"]); got != analystTok {
		t.Fatalf("analyst secret Data[analyst-token] = %q, want %q", got, analystTok)
	}

	// Issue #683: only planner sessions store the derived read-only mcp-token
	// key (and only when one was issued — legacy mode issues none).
	plannerTok := "pmcp_sess-pl-1.abcdef"
	plannerSec := BuildTokenSecret(cfg.Namespace, "sess-pl-1", sessions.KindPlanner, "hub-tok-pl", "rpc-tok-pl", "", plannerTok)
	if got := string(plannerSec.Data["mcp-token"]); got != plannerTok {
		t.Fatalf("planner secret Data[mcp-token] = %q, want %q", got, plannerTok)
	}
	legacyPlannerSec := BuildTokenSecret(cfg.Namespace, "sess-pl-2", sessions.KindPlanner, "hub-tok-pl2", "", "", "")
	if _, ok := legacyPlannerSec.Data["mcp-token"]; ok {
		t.Fatal("planner secret with empty mcpToken must not carry the mcp-token key")
	}
	analystMcpSec := BuildTokenSecret(cfg.Namespace, "sess-an-2", sessions.KindAnalyst, "hub-tok-an2", "", "", "pmcp_sess-an-2.deadbeef")
	if _, ok := analystMcpSec.Data["mcp-token"]; ok {
		t.Fatal("analyst secret should not carry mcp-token")
	}

	for _, sec := range []*corev1.Secret{interactiveSec, analystSec} {
		if _, err := cs.CoreV1().Secrets(cfg.Namespace).Create(ctx, sec, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create secret %s: %v", sec.Name, err)
		}
	}

	if got, ok := spawner.LookupAnalystToken("sess-an-1"); !ok || got != analystTok {
		t.Fatalf("LookupAnalystToken(sess-an-1) = (%q, %v), want (%q, true)", got, ok, analystTok)
	}
	if got, ok := spawner.LookupAnalystToken("sess-int-1"); ok || got != "" {
		t.Fatalf("LookupAnalystToken(sess-int-1) = (%q, %v), want (\"\", false)", got, ok)
	}
	if got, ok := spawner.LookupAnalystToken("sess-missing"); ok || got != "" {
		t.Fatalf("LookupAnalystToken(sess-missing) = (%q, %v), want (\"\", false)", got, ok)
	}
	if got, ok := spawner.LookupAnalystToken(""); ok || got != "" {
		t.Fatalf("LookupAnalystToken(\"\") = (%q, %v), want (\"\", false)", got, ok)
	}

	// EGR-14a (issue #407): LookupRPCToken recovers the rpc-token key, and
	// secrets without it (pre-#407 / no-sink-hop) yield false.
	if got, ok := spawner.LookupRPCToken("sess-int-1"); !ok || got != "rpc-tok-int" {
		t.Fatalf("LookupRPCToken(sess-int-1) = (%q, %v), want (%q, true)", got, ok, "rpc-tok-int")
	}
	if got, ok := spawner.LookupRPCToken("sess-sq-1"); ok || got != "" {
		t.Fatalf("LookupRPCToken(sess-sq-1) = (%q, %v), want (\"\", false)", got, ok)
	}
	if got, ok := spawner.LookupRPCToken("sess-missing"); ok || got != "" {
		t.Fatalf("LookupRPCToken(sess-missing) = (%q, %v), want (\"\", false)", got, ok)
	}

	// Verify TokenManager integrates with LookupAnalystToken for post-restart verification.
	tm := hub.NewTokenManager()
	tm.SetAnalystLookup(spawner.LookupAnalystToken)
	if !tm.VerifyAnalyst(analystTok) {
		t.Fatal("TokenManager.VerifyAnalyst should accept valid analyst token via LookupAnalystToken")
	}
	if tm.VerifyAnalyst("an_sess-an-1.wrongsecret") {
		t.Fatal("TokenManager.VerifyAnalyst should reject wrong secret for valid analyst session")
	}
	if tm.VerifyAnalyst("hub-tok-int") {
		t.Fatal("TokenManager.VerifyAnalyst should reject interactive hub token")
	}
}

func TestBuildSandboxPodResourceSizes(t *testing.T) {
	cfg := PodConfig{}.WithDefaults()
	cases := []struct {
		name      string
		kind      sessions.Kind
		toolchain string
		size      string
		wantCPU   string
		wantMem   string
		wantDisk  string
	}{
		{"golang auto defaults to medium", sessions.KindInteractive, "golang", "", "2", "4Gi", "8Gi"},
		{"arc versioned go-1.26 normalizes to golang medium", sessions.KindInteractive, "go-1.26", "", "2", "4Gi", "8Gi"},
		{"rust auto defaults to medium", sessions.KindInteractive, "rust", "", "2", "4Gi", "8Gi"},
		{"python auto defaults to small", sessions.KindInteractive, "python", "", "1", "2Gi", "4Gi"},
		{"analyst auto defaults to small even on golang", sessions.KindAnalyst, "golang", "", "1", "2Gi", "4Gi"},
		{"planner auto defaults to small even on golang", sessions.KindPlanner, "golang", "", "1", "2Gi", "4Gi"},
		{"explicit small overrides golang", sessions.KindInteractive, "golang", sessions.SizeSmall, "1", "2Gi", "4Gi"},
		{"explicit large", sessions.KindInteractive, "golang", sessions.SizeLarge, "4", "8Gi", "8Gi"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := BuildSandboxPod(cfg, hub.SpawnSpec{
				SessionID:   "sess-size-1",
				SessionKind: tc.kind,
				Toolchain:   tc.toolchain,
				Size:        tc.size,
			})
			req := pod.Spec.Containers[0].Resources.Requests
			if got := req.Cpu().String(); got != tc.wantCPU {
				t.Fatalf("cpu = %q, want %q", got, tc.wantCPU)
			}
			if got := req.Memory().String(); got != tc.wantMem {
				t.Fatalf("memory = %q, want %q", got, tc.wantMem)
			}
			if got := req.StorageEphemeral().String(); got != tc.wantDisk {
				t.Fatalf("ephemeral-storage = %q, want %q", got, tc.wantDisk)
			}
		})
	}
}

func TestBuildSandboxPodPlannerKind(t *testing.T) {
	cfg := PodConfig{
		GatewaySecretName:      "agent-gateway-token",
		GitHubAppSecretName:    "interactive-github-app",
		GitHubAppConfigMapName: "interactive-github-app-config",
		// GitHubBroker must not reach planner pods: the kind gate wins over
		// the flag (issue #436) — no broker env, legacy /tokens render.
		GitHubBroker: true,
	}.WithDefaults()

	hubURL := "http://session-hub.session-system.svc.cluster.local:8787"
	pod := BuildSandboxPod(cfg, hub.SpawnSpec{
		SessionID:   "sess-planner-1",
		SessionName: "plan-issue",
		SessionKind: sessions.KindPlanner,
		Repo:        "wrossmorrow/k8s-agents",
		Branch:      "main",
		Toolchain:   "agent",
		HubURL:      hubURL,
		HubToken:    "tok-planner",
		McpToken:    "pmcp_sess-planner-1.derivedmac",
	})

	// Planner pods omit the github-auth sidecar entirely: only the envoy
	// sidecar runs, no gh-app-key volume, no GITHUB_APP_* env wiring, no author-bot secret mounts.
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Name != "envoy" {
		t.Fatalf("planner pod should only have the envoy sidecar, got %+v", pod.Spec.InitContainers)
	}
	// Without the github-auth sidecar to gate on, the envoy sidecar's own
	// probes must keep the agent container from racing Envoy's bind.
	requireProxyProbes(t, pod.Spec.InitContainers[0])
	for _, vol := range pod.Spec.Volumes {
		if vol.Name == "gh-app-key" {
			t.Fatal("planner pod must not mount the gh-app-key volume")
		}
	}
	for _, ctr := range append(append([]corev1.Container{}, pod.Spec.Containers...), pod.Spec.InitContainers...) {
		for _, mount := range ctr.VolumeMounts {
			if mount.Name == "gh-app-key" || mount.Name == "gh-app-token" {
				t.Fatalf("planner container %s must not mount %s", ctr.Name, mount.Name)
			}
		}
		for _, ev := range ctr.Env {
			if strings.HasPrefix(ev.Name, "GITHUB_APP_") || ev.Name == "GITHUB_REPO_NAME" ||
				ev.Name == "GH_BROKER_MODE" || ev.Name == "GH_BROKER_ADDR" || ev.Name == "AGENTRUNNER_GH_BROKER_URL" {
				t.Fatalf("planner container %s must not set %s", ctr.Name, ev.Name)
			}
		}
	}

	// Planner pod wires PI_AGENTS_MD=/opt/agents/planner.md, the requested repo
	// (read-only clone via envoy), the issue #683 MCP env pair, and no analyst
	// token.
	var hasPlannerMD, hasAnalystTok, hasRepo, hasMCPURL, hasMCPToken bool
	for _, ev := range pod.Spec.Containers[0].Env {
		if ev.Name == "PI_AGENTS_MD" && ev.Value == "/opt/agents/planner.md" {
			hasPlannerMD = true
		}
		if ev.Name == "SESSION_ANALYST_TOKEN" {
			hasAnalystTok = true
		}
		if ev.Name == "GITHUB_REPO" && ev.Value == "wrossmorrow/k8s-agents" {
			hasRepo = true
		}
		if ev.Name == "SESSION_HUB_MCP_URL" {
			hasMCPURL = ev.Value == hubURL
		}
		if ev.Name == "SESSION_HUB_MCP_TOKEN" {
			// The bearer rides the per-session token Secret via SecretKeyRef
			// (mcp-token key) — never a literal env value.
			hasMCPToken = ev.Value == "" && ev.ValueFrom != nil && ev.ValueFrom.SecretKeyRef != nil &&
				ev.ValueFrom.SecretKeyRef.Name == TokenSecretName("sess-planner-1") &&
				ev.ValueFrom.SecretKeyRef.Key == "mcp-token"
		}
	}
	if !hasPlannerMD {
		t.Fatal("planner pod missing PI_AGENTS_MD=/opt/agents/planner.md")
	}
	if hasAnalystTok {
		t.Fatal("planner pod must not set SESSION_ANALYST_TOKEN")
	}
	if !hasRepo {
		t.Fatal("planner pod missing GITHUB_REPO=wrossmorrow/k8s-agents")
	}
	if !hasMCPURL {
		t.Fatal("planner pod missing SESSION_HUB_MCP_URL pointing at the hub base URL")
	}
	if !hasMCPToken {
		t.Fatal("planner pod missing SESSION_HUB_MCP_TOKEN SecretKeyRef (mcp-token) on the session token Secret")
	}
	// Issue #683 adds no SA token mounting: AutomountServiceAccountToken stays
	// false (egress allowlist is unchanged by the MCP wiring).
	if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
		t.Fatal("planner pod must keep AutomountServiceAccountToken=false")
	}

	// Planner sessions default to small (1 CPU / 2Gi / 4Gi).
	req := pod.Spec.Containers[0].Resources.Requests
	if got := req.Cpu().String(); got != "1" {
		t.Fatalf("cpu = %q, want 1", got)
	}
	if got := req.Memory().String(); got != "2Gi" {
		t.Fatalf("memory = %q, want 2Gi", got)
	}
	if got := req.StorageEphemeral().String(); got != "4Gi" {
		t.Fatalf("ephemeral-storage = %q, want 4Gi", got)
	}
}

func TestBuildSandboxPodPlannerLegacyNoMCPEnv(t *testing.T) {
	// Legacy mode (no SESSION_TOKEN_SIGNING_KEY) issues no MCP token and
	// BuildTokenSecret stores no "mcp-token" key: the planner pod must keep
	// PI_AGENTS_MD but omit the MCP env pair, else the SecretKeyRef to the
	// missing key wedges every planner pod in CreateContainerConfigError
	// (parity with LocalSpawner and cmd/pi-sessiond, which gate on
	// non-empty McpToken).
	cfg := PodConfig{}.WithDefaults()
	pod := BuildSandboxPod(cfg, hub.SpawnSpec{
		SessionID:   "sess-planner-legacy",
		SessionName: "plan-issue",
		SessionKind: sessions.KindPlanner,
		Repo:        "wrossmorrow/k8s-agents",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-planner",
		McpToken:    "",
	})
	var hasPlannerMD bool
	for _, ev := range pod.Spec.Containers[0].Env {
		if ev.Name == "PI_AGENTS_MD" && ev.Value == "/opt/agents/planner.md" {
			hasPlannerMD = true
		}
		if ev.Name == "SESSION_HUB_MCP_URL" || ev.Name == "SESSION_HUB_MCP_TOKEN" {
			t.Fatalf("legacy planner pod must not set %s: the session token Secret carries no mcp-token key", ev.Name)
		}
	}
	if !hasPlannerMD {
		t.Fatal("legacy planner pod missing PI_AGENTS_MD=/opt/agents/planner.md (must stay unconditional)")
	}
}

func TestPlannerAgentsMDDocumentsReadOnlyHandoff(t *testing.T) {
	// agents/planner.md is the effective system prompt for planner pods. Planner
	// pods omit the github-auth sidecar, so the sandbox is token-level read-only
	// and the instructions must reflect the read-only clone + Hub UI issue-submit handoff.
	body, err := os.ReadFile(filepath.Join("..", "..", "agents", "planner.md"))
	if err != nil {
		t.Fatalf("read agents/planner.md: %v", err)
	}
	text := string(body)
	for _, want := range []string{
		"token-level read-only",
		"Submit as Issue",
		"## Problem",
		"## Requested Changes",
		"## Verification",
		// Planners inspect statically; running builds/tests wastes turns on a
		// lightweight toolchain sandbox (issue #335).
		"statically",
		"linters, or test suites",
		// The prompt must reference the session-hub MCP tools that
		// pkg/hub/mcp.go dispatchMCPTool actually exposes (issue #683:
		// linkage + progress tools included).
		"list_sessions",
		"get_session_summary",
		"list_linked_issues",
		"list_linked_prs",
		"get_session_progress",
		// MCP availability is conditional (no bearer => no session-hub MCP
		// server); the prompt must not claim it is always registered.
		"When the session-hub MCP server is registered",
		// Planners behind an MCP gateway must discover lazily-listed draft
		// tools before falling back to marker blocks (issue #819).
		"gateway tool discovery",
		"genuinely absent",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("agents/planner.md missing %q; planner sandboxes are token-level read-only and issue submission happens via the Hub UI", want)
		}
	}
	for _, unwanted := range []string{"gh issue create", "over-scoped"} {
		if strings.Contains(text, unwanted) {
			t.Fatalf("agents/planner.md must not mention %q; planners have no GitHub write token", unwanted)
		}
	}
}

func TestPlannerAgentsMDRequiresAnswersBeforeDrafts(t *testing.T) {
	// The planner must not emit speculative issue-draft blocks in the same
	// turn as open questions that affect scope or design (issue #649); it
	// should ask first, wait for the answer, then draft.
	body, err := os.ReadFile(filepath.Join("..", "..", "agents", "planner.md"))
	if err != nil {
		t.Fatalf("read agents/planner.md: %v", err)
	}
	normalized := strings.Join(strings.Fields(string(body)), " ")
	const want = "If open questions would change the scope or design of the draft(s), *stop and ask them first \u2014 do not emit speculative `issue-draft` blocks in the same turn.* Wait for the user's answer, then emit the final drafts."
	if !strings.Contains(normalized, want) {
		t.Fatalf("agents/planner.md must require the planner to stop and ask scope/design questions before emitting issue-draft blocks (issue #649)")
	}
}

func TestPodSpawnerRunningSet(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	ns := cfg.Namespace
	ctx := context.Background()

	sandbox := func(id string, mutate func(p *corev1.Pod)) *corev1.Pod {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-" + id,
				Namespace: ns,
				Labels: map[string]string{
					LabelComponent: "sandbox",
					LabelSessionID: id,
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: "10.42.0.1",
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				},
			},
		}
		mutate(pod)
		return pod
	}

	live := sandbox("sess-run-live", func(p *corev1.Pod) {})
	terminated := sandbox("sess-run-dead", func(p *corev1.Pod) {
		p.Status.ContainerStatuses = []corev1.ContainerStatus{
			{Name: "agent", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
		}
	})
	pending := sandbox("sess-run-pending", func(p *corev1.Pod) {
		p.Status.Phase = corev1.PodPending
		p.Status.PodIP = ""
	})
	deleting := sandbox("sess-run-deleting", func(p *corev1.Pod) {
		now := metav1.Now()
		p.DeletionTimestamp = &now
	})
	// Unrelated component in the same namespace (the fake clientset's List
	// ignores label selectors, so the client-side label check must exclude it).
	foreign := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-foreign",
			Namespace: ns,
			Labels: map[string]string{
				LabelComponent: "session-hub",
				LabelSessionID: "sess-run-foreign",
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.7",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
	for _, pod := range []*corev1.Pod{live, terminated, pending, deleting, foreign} {
		if _, err := cs.CoreV1().Pods(ns).Create(ctx, pod, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create pod %s: %v", pod.Name, err)
		}
	}

	lists := 0
	cs.PrependReactor("list", "pods", func(action fstesting.Action) (bool, runtime.Object, error) {
		lists++
		return false, nil, nil
	})

	set, err := spawner.RunningSet(ctx)
	if err != nil {
		t.Fatalf("RunningSet: %v", err)
	}
	if len(set) != 1 || !set["sess-run-live"] {
		t.Fatalf("RunningSet = %v, want exactly {sess-run-live: true}", set)
	}
	if lists != 1 {
		t.Fatalf("pod Lists = %d, want 1 (single batched lookup)", lists)
	}
}

func TestPodSpawnerHandlesTerminatedAgentWithLiveSidecar(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{Namespace: "interactive-sessions"}.WithDefaults()
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	sessionID := "sess-sidecar-1"
	stalePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      PodName(sessionID),
			Namespace: cfg.Namespace,
			UID:       types.UID("uid-old"),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.42.0.99",
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name: "agent",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, Reason: "Completed"},
					},
				},
			},
		},
	}
	ctx := context.Background()
	if _, err := cs.CoreV1().Pods(cfg.Namespace).Create(ctx, stalePod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create stale pod: %v", err)
	}

	// PodRunning with Terminated agent must NOT be considered running.
	if spawner.Running(sessionID) {
		t.Fatal("Running() = true for pod whose agent container terminated, want false")
	}

	// WaitExit must return immediately when agent container is already Terminated.
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	spawner.WaitExit(waitCtx, sessionID)
	if waitCtx.Err() != nil {
		t.Fatalf("WaitExit timed out on PodRunning with Terminated agent: %v", waitCtx.Err())
	}

	// Spawn must delete the stale pod and create a fresh pod with a new PodIP.
	go func() {
		for range 30 {
			time.Sleep(25 * time.Millisecond)
			pod, err := cs.CoreV1().Pods(cfg.Namespace).Get(context.Background(), PodName(sessionID), metav1.GetOptions{})
			if err != nil || pod.UID == "uid-old" {
				continue
			}
			pod.UID = types.UID("uid-new")
			pod.Status.Phase = corev1.PodRunning
			pod.Status.PodIP = "10.42.0.100"
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{
				{Name: "agent", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			}
			_, _ = cs.CoreV1().Pods(cfg.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
			return
		}
	}()

	spawnCtx, spawnCancel := context.WithTimeout(ctx, 5*time.Second)
	defer spawnCancel()
	ep, err := spawner.Spawn(spawnCtx, hub.SpawnSpec{
		SessionID:   sessionID,
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8787",
		HubToken:    "tok-fresh",
	})
	if err != nil {
		t.Fatalf("Spawn replacing terminated-agent pod failed: %v", err)
	}
	if ep != "http://10.42.0.100:8787" {
		t.Fatalf("endpoint = %q, want http://10.42.0.100:8787", ep)
	}
}

func TestEgressBackendRenderAndValidation(t *testing.T) {
	spec := hub.SpawnSpec{
		SessionID:   "019dbbc7-1111-2222-3333-444455557777",
		SessionName: "envoy-check",
		SessionKind: sessions.KindInteractive,
		Repo:        "wrossmorrow/k8s-agents",
		Toolchain:   "golang",
		HubURL:      "http://session-hub.session-system.svc.cluster.local:8788",
		HubToken:    "tok",
	}

	t.Run("default unset backend matches explicit static envoy byte-for-byte", func(t *testing.T) {
		unsetCfg := PodConfig{GatewaySecretName: "gw-sec", GitHubAppSecretName: "gh-sec"}
		envoyCfg := PodConfig{EgressBackend: EgressBackendEnvoy, GatewaySecretName: "gw-sec", GitHubAppSecretName: "gh-sec"}

		podA, _ := json.Marshal(BuildSandboxPod(unsetCfg, spec))
		podB, _ := json.Marshal(BuildSandboxPod(envoyCfg, spec))
		if string(podA) != string(podB) {
			t.Fatalf("unset backend Pod differs from explicit static envoy Pod:\nunset=%s\nenvoy=%s", podA, podB)
		}
		cmObjA, err := BuildEnvoyBootstrapConfigMap(unsetCfg, spec)
		if err != nil {
			t.Fatalf("BuildEnvoyBootstrapConfigMap(unset): %v", err)
		}
		cmObjB, err := BuildEnvoyBootstrapConfigMap(envoyCfg, spec)
		if err != nil {
			t.Fatalf("BuildEnvoyBootstrapConfigMap(envoy): %v", err)
		}
		cmA, _ := json.Marshal(cmObjA)
		cmB, _ := json.Marshal(cmObjB)
		if string(cmA) != string(cmB) {
			t.Fatalf("unset backend ConfigMap differs from explicit static envoy ConfigMap")
		}
		npA, _ := json.Marshal(BuildSandboxNetworkPolicy(unsetCfg, 8788))
		npB, _ := json.Marshal(BuildSandboxNetworkPolicy(envoyCfg, 8788))
		if string(npA) != string(npB) {
			t.Fatalf("unset backend NetworkPolicy differs from explicit static envoy NetworkPolicy")
		}
	})

	t.Run("envoy backend renders 2-sidecar pod, bootstrap/options ConfigMaps, and NetworkPolicy", func(t *testing.T) {
		cfg := PodConfig{
			EgressBackend:            EgressBackendEnvoy,
			DynamicGrants:            true,
			GatewaySecretName:        "gw-sec",
			GitHubAppSecretName:      "gh-sec",
			KubernetesAPIEgressCIDRs: []string{"10.96.0.1/32"},
		}.WithDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}

		pod := BuildSandboxPod(cfg, spec)
		if pod.Spec.AutomountServiceAccountToken == nil || *pod.Spec.AutomountServiceAccountToken {
			t.Fatal("AutomountServiceAccountToken must be false")
		}
		if pod.Spec.ServiceAccountName != cfg.DecisionPointServiceAccountName {
			t.Errorf("ServiceAccountName = %q, want %q", pod.Spec.ServiceAccountName, cfg.DecisionPointServiceAccountName)
		}
		if len(pod.Spec.InitContainers) != 3 {
			t.Fatalf("expected 3 initContainers (decision-point, envoy, github-auth), got %d", len(pod.Spec.InitContainers))
		}
		dp := pod.Spec.InitContainers[0]
		env := pod.Spec.InitContainers[1]
		gh := pod.Spec.InitContainers[2]
		if dp.Name != "decision-point" || env.Name != "envoy" || gh.Name != "github-auth" {
			t.Fatalf("unexpected sidecar order: %s, %s, %s", dp.Name, env.Name, gh.Name)
		}

		// Verify decision-point sidecar hardening, probes, downward API envs, and wildcard translation.
		if dp.SecurityContext == nil || dp.SecurityContext.RunAsUser == nil || *dp.SecurityContext.RunAsUser != DecisionPointSidecarUID {
			t.Errorf("decision-point UID mismatch: %+v", dp.SecurityContext)
		}
		// v0.2.0 UDS ext_proc contract (issue #386): the startup gate is
		// httpGet /healthz (in UDS mode a green healthz implies the socket
		// is bound), and there is no TCP grpc-extproc port.
		if dp.StartupProbe == nil || dp.StartupProbe.HTTPGet == nil ||
			dp.StartupProbe.HTTPGet.Path != "/healthz" || dp.StartupProbe.HTTPGet.Port.String() != "health" ||
			dp.StartupProbe.TCPSocket != nil {
			t.Errorf("decision-point StartupProbe must check httpGet /healthz on port health, got %+v", dp.StartupProbe)
		}
		for _, p := range dp.Ports {
			if p.Name == "grpc-extproc" {
				t.Errorf("decision-point must not declare a grpc-extproc port in UDS mode: %+v", dp.Ports)
			}
		}
		dpEnv := map[string]string{}
		for _, e := range dp.Env {
			if e.ValueFrom != nil && e.ValueFrom.FieldRef != nil {
				dpEnv[e.Name] = e.ValueFrom.FieldRef.FieldPath
			}
		}
		for k, want := range map[string]string{
			"EGRESS_NAMESPACE":       "metadata.namespace",
			"EGRESS_SERVICE_ACCOUNT": "spec.serviceAccountName",
			"EGRESS_INSTANCE_ID":     "metadata.name",
		} {
			if dpEnv[k] != want {
				t.Errorf("decision-point env %s FieldPath = %q, want %q", k, dpEnv[k], want)
			}
		}
		if !slices.Contains(dp.Args, "--allow=*.github.com") {
			t.Errorf("decision-point args %v missing translated wildcard --allow=*.github.com", dp.Args)
		}
		if !slices.Contains(dp.Args, "--proctor-address="+DefaultEgressProctorAddress) {
			t.Errorf("decision-point args %v missing --proctor-address", dp.Args)
		}
		// decision-point v0.2.0 requires the mandatory proctor TLS args
		// (issue #385): --proctor-ca + --proctor-token.
		if !slices.Contains(dp.Args, "--proctor-ca=/etc/envoyegress/proctor-ca/ca.crt") {
			t.Errorf("decision-point args %v missing --proctor-ca", dp.Args)
		}
		if !slices.Contains(dp.Args, "--proctor-token=/var/run/secrets/agentrunner/proctor-token/token") {
			t.Errorf("decision-point args %v missing --proctor-token", dp.Args)
		}
		if !slices.Contains(dp.Args, "--extproc-unix-socket="+DecisionPointExtProcSocketPath) {
			t.Errorf("decision-point args %v missing --extproc-unix-socket", dp.Args)
		}
		// The default decision-point image must be pinned (issue #386):
		// :latest now resolves to the breaking v0.2.0 binary.
		if dp.Image != "ghcr.io/wrossmorrow/agentrunner-egress-decision-point:0.8.0" {
			t.Errorf("decision-point default image = %q, want pinned :0.2.0 tag", dp.Image)
		}

		// proctor-ca (ConfigMap, ca.crt) and proctor-token (projected
		// serviceAccountToken) volumes must exist with the documented shape.
		vols := map[string]*corev1.Volume{}
		for i := range pod.Spec.Volumes {
			vols[pod.Spec.Volumes[i].Name] = &pod.Spec.Volumes[i]
		}
		caVol, ok := vols["proctor-ca"]
		if !ok || caVol.ConfigMap == nil ||
			caVol.ConfigMap.LocalObjectReference.Name != DefaultEgressProctorCAConfigMap ||
			len(caVol.ConfigMap.Items) != 1 ||
			caVol.ConfigMap.Items[0].Key != "ca.crt" || caVol.ConfigMap.Items[0].Path != "ca.crt" {
			t.Errorf("proctor-ca volume mismatch: %+v", caVol)
		}
		tokVol, ok := vols["proctor-token"]
		if !ok || tokVol.Projected == nil || len(tokVol.Projected.Sources) != 1 {
			t.Fatalf("proctor-token projected volume missing: %+v", tokVol)
		}
		sat := tokVol.Projected.Sources[0].ServiceAccountToken
		if sat == nil || sat.Audience != DefaultEgressProctorTokenAudience ||
			sat.ExpirationSeconds == nil || *sat.ExpirationSeconds != 3600 || sat.Path != "token" {
			t.Errorf("proctor-token serviceAccountToken mismatch: %+v", sat)
		}

		// decision-point-extproc emptyDir volume must exist, be mounted
		// writable in decision-point at the socket dir, read-only in envoy,
		// and never in the agent container (issue #386).
		if v, ok := vols["decision-point-extproc"]; !ok || v.EmptyDir == nil {
			t.Errorf("decision-point-extproc volume missing or not emptyDir: %+v", v)
		}
		socketDirMounts := map[string]corev1.VolumeMount{}
		for _, c := range append(pod.Spec.InitContainers, pod.Spec.Containers...) {
			for _, m := range c.VolumeMounts {
				if m.Name == "decision-point-extproc" {
					socketDirMounts[c.Name] = m
				}
			}
		}
		dpMount, ok := socketDirMounts["decision-point"]
		if !ok || dpMount.MountPath != "/var/run/decision-point" || dpMount.ReadOnly {
			t.Errorf("decision-point-extproc must mount writable at /var/run/decision-point in decision-point, got %+v", dpMount)
		}
		envoyMount, ok := socketDirMounts["envoy"]
		if !ok || envoyMount.MountPath != "/var/run/decision-point" || !envoyMount.ReadOnly {
			t.Errorf("decision-point-extproc must mount read-only at /var/run/decision-point in envoy, got %+v", envoyMount)
		}
		if _, ok := socketDirMounts["agent"]; ok {
			t.Error("decision-point-extproc must not be mounted in the agent container")
		}

		// Verify envoy sidecar uses UID 101 and loopback exec probe on 10000.
		if env.Image != DefaultEnvoyImage {
			t.Errorf("envoy image = %q, want %q", env.Image, DefaultEnvoyImage)
		}
		if env.SecurityContext == nil || env.SecurityContext.RunAsUser == nil || *env.SecurityContext.RunAsUser != EnvoySidecarUID {
			t.Errorf("envoy UID mismatch: %+v", env.SecurityContext)
		}
		if env.StartupProbe == nil || env.StartupProbe.Exec == nil || len(env.StartupProbe.Exec.Command) != 3 ||
			env.StartupProbe.Exec.Command[2] != "exec 3<>/dev/tcp/127.0.0.1/10000" {
			t.Errorf("envoy StartupProbe mismatch: %+v", env.StartupProbe)
		}

		// kube-api-token, proctor-ca, and proctor-token must be mounted ONLY in
		// decision-point (read-only, at the documented paths).
		tokenMounts := 0
		caMounts, proctorTokenMounts := 0, 0
		for _, c := range append(pod.Spec.InitContainers, pod.Spec.Containers...) {
			for _, m := range c.VolumeMounts {
				switch m.Name {
				case "kube-api-token":
					tokenMounts++
					if c.Name != "decision-point" {
						t.Errorf("kube-api-token mounted in %q; must ONLY mount in decision-point", c.Name)
					}
				case "proctor-ca":
					caMounts++
					if c.Name != "decision-point" {
						t.Errorf("proctor-ca mounted in %q; must ONLY mount in decision-point", c.Name)
					} else if !m.ReadOnly || m.MountPath != "/etc/envoyegress/proctor-ca" {
						t.Errorf("proctor-ca mount = %+v; want read-only at /etc/envoyegress/proctor-ca", m)
					}
				case "proctor-token":
					proctorTokenMounts++
					if c.Name != "decision-point" {
						t.Errorf("proctor-token mounted in %q; must ONLY mount in decision-point", c.Name)
					} else if !m.ReadOnly || m.MountPath != "/var/run/secrets/agentrunner/proctor-token" {
						t.Errorf("proctor-token mount = %+v; want read-only at /var/run/secrets/agentrunner/proctor-token", m)
					}
				}
			}
		}
		if tokenMounts != 1 {
			t.Errorf("kube-api-token mount count = %d, want 1", tokenMounts)
		}
		if caMounts != 1 {
			t.Errorf("proctor-ca mount count = %d, want 1", caMounts)
		}
		if proctorTokenMounts != 1 {
			t.Errorf("proctor-token mount count = %d, want 1", proctorTokenMounts)
		}

		// Agent container proxy env must point at 127.0.0.1:10000.
		agent := pod.Spec.Containers[0]
		agentEnv := map[string]string{}
		for _, e := range agent.Env {
			agentEnv[e.Name] = e.Value
		}
		for _, key := range []string{"HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"} {
			if agentEnv[key] != "http://127.0.0.1:10000" {
				t.Errorf("agent %s = %q, want http://127.0.0.1:10000", key, agentEnv[key])
			}
		}

		// Rendered ConfigMaps match the pkg/egresswire upstream contract.
		bsCM, err := BuildEnvoyBootstrapConfigMap(cfg, hub.SpawnSpec{})
		if err != nil {
			t.Fatalf("BuildEnvoyBootstrapConfigMap: %v", err)
		}
		for _, want := range []string{"127.0.0.1", "port_value: 10000", "pipe:", "/var/run/decision-point/extproc.sock", "dynamic_forward_proxy_cluster", "failure_mode_allow: false"} {
			if !strings.Contains(bsCM.Data["envoy.yaml"], want) {
				t.Errorf("envoy bootstrap missing %q", want)
			}
		}
		if strings.Contains(bsCM.Data["envoy.yaml"], "port_value: 8443") {
			t.Errorf("envoy bootstrap must not dial a TCP ext_proc port anymore")
		}
		optsCM := BuildDecisionPointServerOptionsConfigMap(cfg)
		// The upstream payload mentions extproc_port only in comments; the
		// YAML key itself must never be set in UDS mode (upstream guards the
		// same invariant in egresswire's hasServerOptionsFields).
		for _, line := range strings.Split(optsCM.Data["options.yaml"], "\n") {
			if strings.HasPrefix(line, "extproc_port") {
				t.Errorf("decision-point options must not pin extproc_port in UDS mode: %q", line)
			}
		}
		if !strings.Contains(optsCM.Data["options.yaml"], "metrics_http_port: 9090") {
			t.Errorf("decision-point options missing metrics_http_port: 9090")
		}

		// NetworkPolicy includes proctor :8443 rule and configured API CIDR :443 rule.
		np := BuildSandboxNetworkPolicy(cfg, 8788)
		hasProctor8443 := false
		hasAPICIDR := false
		for _, r := range np.Spec.Egress {
			for _, p := range r.Ports {
				if p.Port != nil && p.Port.IntVal == 8443 {
					for _, to := range r.To {
						if to.NamespaceSelector != nil && to.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] == "agentrunner-egress" {
							hasProctor8443 = true
						}
					}
				}
				if p.Port != nil && p.Port.IntVal == 443 {
					for _, to := range r.To {
						if to.IPBlock != nil && to.IPBlock.CIDR == "10.96.0.1/32" {
							hasAPICIDR = true
						}
					}
				}
			}
		}
		if !hasProctor8443 {
			t.Error("envoy NetworkPolicy missing TCP 8443 egress rule to agentrunner-egress")
		}
		if !hasAPICIDR {
			t.Error("envoy NetworkPolicy missing TCP 443 egress rule to 10.96.0.1/32")
		}
	})

	t.Run("envoy NetworkPolicy uses fail-closed 192.0.2.1/32 when API CIDRs unset", func(t *testing.T) {
		np := BuildSandboxNetworkPolicy(PodConfig{EgressBackend: EgressBackendEnvoy, DynamicGrants: true}, 8788)
		hasPlaceholder := false
		for _, r := range np.Spec.Egress {
			for _, to := range r.To {
				if to.IPBlock != nil && to.IPBlock.CIDR == egresswire.FailClosedKubernetesAPIPlaceholderCIDR {
					hasPlaceholder = true
				}
			}
		}
		if !hasPlaceholder {
			t.Fatalf("expected fail-closed %s placeholder when KubernetesAPIEgressCIDRs empty", egresswire.FailClosedKubernetesAPIPlaceholderCIDR)
		}
	})

	t.Run("PodConfig.Validate rejects retired squid and invalid envoy configs", func(t *testing.T) {
		cases := []struct {
			name    string
			cfg     PodConfig
			wantSub string
		}{
			{"retired squid backend", PodConfig{EgressBackend: "squid"}, "retired"},
			{"unknown backend", PodConfig{EgressBackend: "iptables"}, "unsupported egress backend"},
			{"invalid API CIDR", PodConfig{EgressBackend: EgressBackendEnvoy, DynamicGrants: true, KubernetesAPIEgressCIDRs: []string{"not-a-cidr"}}, "invalid kubernetes API egress CIDR"},
			{"invalid proctor address", PodConfig{EgressBackend: EgressBackendEnvoy, DynamicGrants: true, EgressProctorAddress: "no-port"}, "invalid egress proctor address"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := tc.cfg.Validate()
				if err == nil {
					t.Fatal("expected Validate error, got nil")
				}
				if !strings.Contains(err.Error(), tc.wantSub) {
					t.Fatalf("Validate error = %q, want substring %q", err.Error(), tc.wantSub)
				}
			})
		}
	})

	t.Run("PodSpawner dynamic envoy mode creates bootstrap and options ConfigMaps", func(t *testing.T) {
		cs := fake.NewSimpleClientset()
		cfg := PodConfig{
			Namespace:                "interactive-sessions",
			EgressBackend:            EgressBackendEnvoy,
			DynamicGrants:            true,
			KubernetesAPIEgressCIDRs: []string{"10.96.0.1/32"},
		}.WithDefaults()
		spawner := NewPodSpawner(cs, cfg, nil)
		spawner.skipHealthCheck = true
		if err := spawner.ensureNamespacePolicies(context.Background(), spec); err != nil {
			t.Fatalf("ensureNamespacePolicies: %v", err)
		}
		if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), cfg.EnvoyBootstrapConfigMapName, metav1.GetOptions{}); err != nil {
			t.Fatalf("missing envoy bootstrap ConfigMap: %v", err)
		}
		if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), cfg.DecisionPointServerOptionsConfigMapName, metav1.GetOptions{}); err != nil {
			t.Fatalf("missing decision-point options ConfigMap: %v", err)
		}
	})

	t.Run("PodSpawner static envoy mode creates the bootstrap but no decision-point options ConfigMap", func(t *testing.T) {
		cs := fake.NewSimpleClientset()
		cfg := PodConfig{
			Namespace:                "interactive-sessions",
			EgressBackend:            EgressBackendEnvoy,
			KubernetesAPIEgressCIDRs: []string{"10.96.0.1/32"},
		}.WithDefaults()
		if cfg.DynamicGrants {
			t.Fatalf("test requires static mode (DynamicGrants=false)")
		}
		spawner := NewPodSpawner(cs, cfg, nil)
		spawner.skipHealthCheck = true
		if err := spawner.ensureNamespacePolicies(context.Background(), spec); err != nil {
			t.Fatalf("ensureNamespacePolicies: %v", err)
		}
		if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), cfg.EnvoyBootstrapConfigMapName, metav1.GetOptions{}); err != nil {
			t.Fatalf("missing envoy bootstrap ConfigMap: %v", err)
		}
		if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), cfg.DecisionPointServerOptionsConfigMapName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("decision-point options ConfigMap should not exist in static mode, got err=%v", err)
		}
		// Static mode NetworkPolicy: no Kubernetes-API or proctor rules.
		np := BuildSandboxNetworkPolicy(cfg, 8788)
		for _, r := range np.Spec.Egress {
			for _, to := range r.To {
				if to.IPBlock != nil && to.IPBlock.CIDR == egresswire.FailClosedKubernetesAPIPlaceholderCIDR {
					t.Error("static mode NetworkPolicy must not carry the fail-closed API CIDR rule")
				}
			}
		}
	})

	t.Run("custom envoy object names flow through render and ensureNamespacePolicies (issue #368)", func(t *testing.T) {
		cs := fake.NewSimpleClientset()
		cfg := PodConfig{
			Namespace:                               "interactive-sessions",
			EgressBackend:                           EgressBackendEnvoy,
			DynamicGrants:                           true,
			KubernetesAPIEgressCIDRs:                []string{"10.96.0.1/32"},
			EnvoyBootstrapConfigMapName:             "rel-a-sandbox-envoy-bootstrap",
			DecisionPointServerOptionsConfigMapName: "rel-a-decision-point-server-options",
			DecisionPointServiceAccountName:         "rel-a-decision-point",
			EgressProctorCAConfigMap:                "rel-a-proctor-ca",
			EgressProctorTokenAudience:              "rel-a-egress-proctor",
		}.WithDefaults()
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}

		pod := BuildSandboxPod(cfg, spec)
		if pod.Spec.ServiceAccountName != "rel-a-decision-point" {
			t.Errorf("ServiceAccountName = %q, want custom %q", pod.Spec.ServiceAccountName, "rel-a-decision-point")
		}
		vols := map[string]*corev1.Volume{}
		for i := range pod.Spec.Volumes {
			vols[pod.Spec.Volumes[i].Name] = &pod.Spec.Volumes[i]
		}
		opts, ok := vols["server-options"]
		if !ok || opts.ConfigMap == nil || opts.ConfigMap.LocalObjectReference.Name != "rel-a-decision-point-server-options" {
			t.Errorf("server-options volume should reference custom options ConfigMap, got %+v", opts)
		}
		bs, ok := vols["envoy-bootstrap"]
		if !ok || bs.ConfigMap == nil || bs.ConfigMap.LocalObjectReference.Name != "rel-a-sandbox-envoy-bootstrap" {
			t.Errorf("envoy-bootstrap volume should reference custom bootstrap ConfigMap, got %+v", bs)
		}
		ca, ok := vols["proctor-ca"]
		if !ok || ca.ConfigMap == nil || ca.ConfigMap.LocalObjectReference.Name != "rel-a-proctor-ca" {
			t.Errorf("proctor-ca volume should reference custom proctor CA ConfigMap, got %+v", ca)
		}
		pt, ok := vols["proctor-token"]
		if !ok || pt.Projected == nil || len(pt.Projected.Sources) != 1 ||
			pt.Projected.Sources[0].ServiceAccountToken == nil ||
			pt.Projected.Sources[0].ServiceAccountToken.Audience != "rel-a-egress-proctor" {
			t.Errorf("proctor-token volume should carry custom audience rel-a-egress-proctor, got %+v", pt)
		}

		spawner := NewPodSpawner(cs, cfg, nil)
		spawner.skipHealthCheck = true
		if err := spawner.ensureNamespacePolicies(context.Background(), spec); err != nil {
			t.Fatalf("ensureNamespacePolicies: %v", err)
		}
		if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), "rel-a-sandbox-envoy-bootstrap", metav1.GetOptions{}); err != nil {
			t.Fatalf("missing custom-named envoy bootstrap ConfigMap: %v", err)
		}
		if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), "rel-a-decision-point-server-options", metav1.GetOptions{}); err != nil {
			t.Fatalf("missing custom-named decision-point options ConfigMap: %v", err)
		}
		// Default-named ConfigMaps must not be created when custom names are set.
		if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), EnvoyBootstrapConfigMapName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("default-named bootstrap ConfigMap must not exist with custom names, got err=%v", err)
		}
		if _, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), DecisionPointServerOptionsConfigMapName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("default-named options ConfigMap must not exist with custom names, got err=%v", err)
		}
	})
}

// TestSharedBootstrapCMNotMutatedAcrossKindSpawns pins the issue #413
// failure mode end-to-end against one PodSpawner: spawning an analyst
// session and then interactive sessions must not mutate the shared
// sandbox-envoy-bootstrap ConfigMap (no Update action, byte-identical data),
// and every running pod's egress-creds projection must find all of its
// ConfigMap-projected keys in the shared CM (no missing projected keys, in
// either order or direction).
func TestSharedBootstrapCMNotMutatedAcrossKindSpawns(t *testing.T) {
	cs := fake.NewSimpleClientset()
	cfg := PodConfig{
		Namespace:         "interactive-sessions",
		EgressBackend:     EgressBackendEnvoy,
		GatewaySecretName: "agent-gateway-token",
	}.WithDefaults()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	spawner := NewPodSpawner(cs, cfg, nil)
	spawner.skipHealthCheck = true

	hubURL := "http://session-hub.session-system.svc.cluster.local:8787"
	mkSpec := func(id, name string, kind sessions.Kind) hub.SpawnSpec {
		s := hub.SpawnSpec{
			SessionID:   id,
			SessionName: name,
			SessionKind: kind,
			Repo:        "wrossmorrow/k8s-agents",
			HubURL:      hubURL,
			HubToken:    "tok-" + name,
		}
		if kind == sessions.KindAnalyst {
			s.AnalystToken = "an_" + name + ".deadbeef"
		}
		return s
	}
	promote := func(sessionID, ip string) {
		go func() {
			for i := 0; i < 200; i++ {
				time.Sleep(25 * time.Millisecond)
				pod, err := cs.CoreV1().Pods(cfg.Namespace).Get(context.Background(), PodName(sessionID), metav1.GetOptions{})
				if err != nil {
					continue
				}
				pod.Status.Phase = corev1.PodRunning
				pod.Status.PodIP = ip
				_, _ = cs.CoreV1().Pods(cfg.Namespace).UpdateStatus(context.Background(), pod, metav1.UpdateOptions{})
				return
			}
		}()
	}

	spawn := func(spec hub.SpawnSpec, ip string) {
		promote(spec.SessionID, ip)
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		if _, err := spawner.Spawn(ctx, spec); err != nil {
			t.Fatalf("Spawn(%s/%s): %v", spec.SessionKind, spec.SessionID, err)
		}
	}

	analystSpec := mkSpec("019dbbc7-1111-2222-3333-444455556667", "analyst-a", sessions.KindAnalyst)
	interactiveSpec := mkSpec("019dbbc7-3333-4444-5555-666677778888", "interactive-a", sessions.KindInteractive)
	secondSpec := mkSpec("019dbbc7-5555-6666-7777-888899990000", "interactive-b", sessions.KindInteractive)

	spawn(analystSpec, "10.42.0.11")
	spawn(interactiveSpec, "10.42.0.12")
	spawn(secondSpec, "10.42.0.13")

	// No Update may ever hit the shared bootstrap ConfigMap: one create and
	// byte-identical data across the analyst + interactive spawns.
	for _, action := range cs.Actions() {
		if action.GetVerb() != "update" || action.GetResource().Resource != "configmaps" {
			continue
		}
		ua, ok := action.(fstesting.UpdateAction)
		if !ok {
			continue
		}
		if cm, ok := ua.GetObject().(*corev1.ConfigMap); ok && cm.Name == cfg.EnvoyBootstrapConfigMapName {
			t.Errorf("shared bootstrap ConfigMap was updated on spawn (issue #413): %+v", cm.Data)
		}
	}

	cm, err := cs.CoreV1().ConfigMaps(cfg.Namespace).Get(context.Background(), cfg.EnvoyBootstrapConfigMapName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get bootstrap ConfigMap: %v", err)
	}
	sdsKeys := map[string]bool{}
	for k, doc := range cm.Data {
		if strings.HasPrefix(k, "sds-") {
			sdsKeys[k] = true
		}
		if strings.Contains(k, "pi-sess-") || strings.Contains(doc, "pi-sess-") {
			t.Errorf("shared bootstrap CM %s embeds per-session content %q (issue #413)", k, doc)
		}
	}
	if len(sdsKeys) != 3 || !sdsKeys[egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug)] ||
		!sdsKeys[egresswire.CredentialSDSFileForSlug(sessionSinkCredentialSlug)] ||
		!sdsKeys[egresswire.CredentialSDSFileForSlug(analystCredentialSlug)] {
		t.Fatalf("shared CM SDS keys = %v, want the kind-invariant gateway+session-sink+analyst set", sdsKeys)
	}

	// Every spawned pod must project exactly the SDS keys the shared CM
	// carries — a pod restarted after ANY other-kind spawn still finds every
	// projected key (no missing projected keys, the #413 wedge).
	pods, err := cs.CoreV1().Pods(cfg.Namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list pods: %v", err)
	}
	if len(pods.Items) != 3 {
		t.Fatalf("pod count = %d, want 3", len(pods.Items))
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		credVol := findVolume(pod.Spec.Volumes, credentialVolumeName)
		if credVol == nil || credVol.Projected == nil {
			t.Fatalf("pod %s missing the egress-creds volume", pod.Name)
		}
		projected := map[string]bool{}
		hasAnalystTokenItem := false
		for _, src := range credVol.Projected.Sources {
			if src.ConfigMap != nil && src.ConfigMap.Name == cfg.EnvoyBootstrapConfigMapName {
				for _, it := range src.ConfigMap.Items {
					projected[it.Path] = true
				}
			}
			if src.Secret != nil && src.Secret.Name == TokenSecretName(pod.Labels[LabelSessionID]) {
				for _, it := range src.Secret.Items {
					if it.Path == "analyst-analyst-token" {
						hasAnalystTokenItem = true
					}
				}
			}
		}
		for k := range sdsKeys {
			if !projected[k] {
				t.Errorf("pod %s does not project shared CM key %s", pod.Name, k)
			}
		}
		if len(projected) != len(sdsKeys) {
			t.Errorf("pod %s projects %v, want exactly the shared CM SDS keys %v", pod.Name, projected, sdsKeys)
		}
		// The analyst bearer file projects only on the analyst pod (its
		// Secret carries the analyst-token key); interactive pods must not
		// project a missing key.
		wantAnalystTokenItem := pod.Labels[LabelKind] == string(sessions.KindAnalyst)
		if hasAnalystTokenItem != wantAnalystTokenItem {
			t.Errorf("pod %s (kind %s) analyst-token item projected = %v, want %v", pod.Name, pod.Labels[LabelKind], hasAnalystTokenItem, wantAnalystTokenItem)
		}
	}
}
