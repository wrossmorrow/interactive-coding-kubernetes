// Package k8s implements the Kubernetes PodSpawner and manifest renderers for
// interactive pi sandboxes on GKE Autopilot.
package k8s

import (
	"fmt"
	"net"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

const (
	LabelApp       = "app.kubernetes.io/name"
	LabelComponent = "app.kubernetes.io/component"
	LabelSessionID = "k8s-agents.io/session-id"
	LabelKind      = "k8s-agents.io/session-kind"
	LabelToolchain = "k8s-agents.io/toolchain"

	DefaultNamespace           = "interactive-sessions"
	DefaultSessionHubNamespace = "session-system"
	DefaultAIGatewayNamespace  = "ai-gateway"
	DefaultSessiondPort        = 8787
	// Envoy egress topology constants are pinned to the shared pkg/egresswire
	// contract so the render and the sidecar builders can never disagree.
	DefaultEnvoyProxyPort   = egresswire.DefaultEgressProxyPort
	EnvoyHealthPort         = egresswire.DecisionPointHealthPort
	EnvoySidecarUID         = int64(egresswire.EnvoySidecarUID)
	DecisionPointSidecarUID = int64(egresswire.DecisionPointSidecarUID)
	DefaultIdlePauseSeconds = 1200 // 20 minutes
	// DefaultGitHubBrokerAddr is the loopback listener the policy-gated
	// in-pod gh-broker (EGR-15b, issue #436) binds inside the github-auth
	// sidecar; both the sidecar env and the agent's gh-shim env derive from
	// githubBrokerBaseURL so they can never disagree.
	DefaultGitHubBrokerAddr = "127.0.0.1:8585"
	// DefaultActiveDeadlineSeconds is the pod-level Kubernetes backstop for
	// wedged sandboxes (issue #434): when pi-sessiond's in-process idle-pause
	// cannot fire, the kubelet still terminates the pod after 10h.
	DefaultActiveDeadlineSeconds = 36000 // 10 hours
	EgressBackendEnvoy           = "envoy"
	DefaultEnvoyImage            = "envoyproxy/envoy:v1.40-latest"
	DefaultDecisionPointImage    = "ghcr.io/wrossmorrow/agentrunner-egress-decision-point:0.8.0"
	// decision-point v0.8.0 (wrossmorrow/github-agent-runner
	// cmd/decision-point) serves ext_proc on a pod-private Unix domain
	// socket: envoy connects via the pipe: transport cluster; there is no
	// TCP ext_proc port.
	DecisionPointExtProcSocketPath = egresswire.DecisionPointExtProcUDSPath
	DecisionPointExtProcSocketDir  = egresswire.DecisionPointExtProcUDSDir
	DefaultEgressProctorAddress    = "agentrunner-envoyegress.agentrunner-egress.svc.cluster.local:8443"
	// decision-point requires --proctor-ca + --proctor-token (TLS +
	// TokenReview auth against the proctor). The proctor-ca ConfigMap is
	// cluster-distributed by the proctor install and is deliberately NOT
	// release-prefixed (issue #385).
	DefaultEgressProctorCAConfigMap   = egresswire.DefaultProctorCAConfigMapName
	DefaultEgressProctorTokenAudience = egresswire.DefaultProctorTokenAudience

	EnvoyBootstrapConfigMapName             = "sandbox-envoy-bootstrap"
	DecisionPointServerOptionsConfigMapName = "decision-point-server-options"
	DecisionPointServiceAccountName         = "decision-point"
	// Historical k8s-agents resource name (kept verbatim so existing
	// RBAC bindings survive; the decision-point now ships from
	// wrossmorrow/github-agent-runner).
	DecisionPointRoleName = "agentrunner-envoyegress-decision-point"
	// EgressGrant API group (renamed from the pre-v0.8.0 group when the
	// CRD moved to wrossmorrow/github-agent-runner; no conversion
	// webhook, so old-group objects do not carry over).
	egressGrantAPIGroup = "agentrunner.wrossmorrow.org"
	NetworkPolicyName   = "sandbox-isolation"
)

// DefaultEgressAllowlist covers GitHub and standard language package registries.
// Wildcard entries use the "*.example.com" spelling (Validate rejects legacy
// leading-dot entries like ".example.com"). The static-Envoy bootstrap never
// matches the bare apex with "*.example.com" (egresswire expands it to
// one-or-more subdomain labels), so apex domains need their own "example.com"
// entry: without it, plain https://github.com/... clones and pushes would 403
// in static mode.
var DefaultEgressAllowlist = []string{
	"github.com",
	"*.github.com",
	"*.githubusercontent.com",
	"proxy.golang.org",
	"sum.golang.org",
	// proxy.golang.org redirects module zip downloads to storage.googleapis.com.
	// Accepted tradeoff: the host allowlist is host-only (no path matching over
	// HTTPS CONNECT), so sandboxes can read public GCS objects; private buckets
	// remain inaccessible because sandbox pods hold zero GCP credentials / WI.
	"storage.googleapis.com",
	"pypi.org",
	"files.pythonhosted.org",
	"crates.io",
	"static.crates.io",
	"registry.npmjs.org",
}

// PodConfig holds cluster-wide settings for rendered interactive sandbox Pods.
type PodConfig struct {
	Namespace            string
	SessionHubNamespace  string
	AIGatewayNamespace   string
	ImageRepository      string
	ImagePrefix          string
	ImageTag             string
	ImagePullPolicy      corev1.PullPolicy
	EgressBackend        string
	EnvoyImage           string
	DecisionPointImage   string
	EgressProctorAddress string
	// EgressProctorCAConfigMap / EgressProctorTokenAudience name the proctor
	// CA ConfigMap (ca.crt) and the projected token audience decision-point
	// v0.2.0+ uses for the mandatory TLS + TokenReview proctor channel
	// (issue #385).
	EgressProctorCAConfigMap   string
	EgressProctorTokenAudience string
	// DynamicGrants opts the envoy backend into the dynamic-grants model
	// (issue #415): the per-pod decision-point ext_proc sidecar + EgressGrant
	// CR watches + the central proctor. The zero value (false) selects the
	// static Envoy mode (EGR-00): the allowlist is enforced inside the
	// rendered bootstrap itself, so no decision-point sidecar, no EgressGrant
	// CRD, and no proctor are required.
	DynamicGrants            bool
	KubernetesAPIEgressCIDRs []string
	GitHubAuthImage          string
	GatewayEndpoint          string
	GatewaySecretName        string
	GatewaySecretKey         string
	GitHubAppSecretName      string
	GitHubAppConfigMapName   string
	// GitHubBroker opts interactive sandbox pods into the policy-gated
	// in-pod GitHub broker (EGR-15b, issue #436): the agent container loses
	// the /tokens mount and all GitHub traffic rides gh-broker in the
	// github-auth sidecar via the toolchain's dual-mode gh shim. Inert
	// without GitHubAppSecretName or a session repo (gh-broker exits without
	// GITHUB_REPO_NAME); zero-repo interactive sessions keep the legacy
	// /tokens mount.
	GitHubBroker          bool
	ModelCatalogConfigMap string
	EgressAllowlist       []string
	// Envoy-backend object names in Namespace (issue #368). Defaults keep the
	// conventional unprefixed names; set them (e.g. to release-prefixed names)
	// so multiple k8s-agents releases sharing one sandbox namespace do not
	// collide on these objects.
	EnvoyBootstrapConfigMapName             string
	DecisionPointServerOptionsConfigMapName string
	DecisionPointServiceAccountName         string
	// Egress-gate (EGR-01) knobs: when EgressGateAddress is set (envoy
	// backend only), SNI-validated CONNECT tunnels hop through the in-pod
	// Envoy credential-injector hop to the cluster egress-gate Service
	// instead of dialing upstream directly. Empty Address disables gating.
	// Namespace/token-audience/selector defaults come from pkg/egresswire.
	// The chart values and --k8s-egress-gate-* CLI flags land in the
	// follow-up issue; until then these are settable via PodConfig only.
	EgressGateAddress       string
	EgressGateCAConfigMap   string
	EgressGateTokenAudience string
	// EgressGateDNSServers are the cluster resolver IPs pinned in the pod
	// dnsConfig when gating is enabled (EGR-03 DNS lockdown: dnsPolicy None
	// never falls back to the node resolver, so the list must be
	// non-empty; Validate enforces IP literals).
	EgressGateDNSServers []string
	// EgressSinkAddress / EgressSinkNamespace are the opt-in Envoy ALS
	// (AccessLogService) egress-sink knobs (issue #447): when
	// EgressSinkAddress is set (envoy backend only), every HCM of the
	// rendered bootstrap streams structured access logs to the sink over
	// gRPC/h2c ALONGSIDE the always-on stdout JSON access log, and the
	// sandbox NetworkPolicy gains one egress rule to the sink. The address
	// host MUST be an in-cluster Service DNS name (<svc>.<ns>.svc or
	// <svc>.<ns>.svc.cluster.local): NetworkPolicy peers cannot select an
	// external host by DNS, so an out-of-cluster sink would render a dead
	// egress rule and silently blackhole the ALS stream — Validate rejects
	// anything else at startup. Empty Address = sink off (renders
	// byte-identical to the pre-#447 path). Fail-open: Envoy drops ALS logs
	// when the sink is unreachable; no volumes/secrets/CRDs are involved and
	// egress is never blocked by sink health. See pkg/k8s/egresssink.go.
	EgressSinkAddress   string
	EgressSinkNamespace string
	SessiondPort        int32
	IdlePauseSeconds    int
	// ActiveDeadlineSeconds maps to pod.Spec.ActiveDeadlineSeconds as a
	// Kubernetes-level backstop for wedged sandboxes (issue #434): 0 leaves
	// the field unset (disabled); the CLI flag and chart default to
	// DefaultActiveDeadlineSeconds so operators can pass 0 to opt out.
	ActiveDeadlineSeconds int
	FlushIntervalSeconds  int
	ServiceAccountName    string
}

// githubBrokerBaseURL is the loopback URL the toolchain gh shim dials and
// pkg/workspace points git's insteadOf transport at in broker mode; the
// github-auth sidecar binds DefaultGitHubBrokerAddr, so both sides derive
// from the same constant and can never disagree.
func githubBrokerBaseURL() string { return "http://" + DefaultGitHubBrokerAddr }

// WithDefaults fills unset fields with hardened GKE Autopilot defaults.
func (c PodConfig) WithDefaults() PodConfig {
	if c.Namespace == "" {
		c.Namespace = DefaultNamespace
	}
	if c.SessionHubNamespace == "" {
		c.SessionHubNamespace = DefaultSessionHubNamespace
	}
	if c.AIGatewayNamespace == "" {
		c.AIGatewayNamespace = DefaultAIGatewayNamespace
	}
	if c.ImageRepository == "" {
		c.ImageRepository = "ghcr.io/wrossmorrow"
	}
	if c.ImagePrefix == "" {
		c.ImagePrefix = "k8s-agents-sandbox"
	}
	if c.ImageTag == "" {
		c.ImageTag = "latest"
	}
	if c.ImagePullPolicy == "" {
		c.ImagePullPolicy = corev1.PullIfNotPresent
	}
	c.EgressBackend = strings.ToLower(strings.TrimSpace(c.EgressBackend))
	if c.EgressBackend == "" {
		c.EgressBackend = EgressBackendEnvoy
	}
	if c.EnvoyImage == "" {
		c.EnvoyImage = DefaultEnvoyImage
	}
	if c.DecisionPointImage == "" {
		c.DecisionPointImage = DefaultDecisionPointImage
	}
	if strings.TrimSpace(c.EgressProctorAddress) == "" {
		c.EgressProctorAddress = DefaultEgressProctorAddress
	}
	if strings.TrimSpace(c.EgressProctorCAConfigMap) == "" {
		c.EgressProctorCAConfigMap = DefaultEgressProctorCAConfigMap
	}
	if strings.TrimSpace(c.EgressProctorTokenAudience) == "" {
		c.EgressProctorTokenAudience = DefaultEgressProctorTokenAudience
	}
	if c.GitHubAuthImage == "" {
		c.GitHubAuthImage = "ghcr.io/wrossmorrow/agentrunner-github-auth:latest"
	}
	if c.GatewayEndpoint == "" {
		c.GatewayEndpoint = "http://agent-router.ai-gateway.svc.cluster.local:8080/v1"
	}
	if c.GatewaySecretKey == "" {
		c.GatewaySecretKey = "token"
	}
	if c.SessiondPort == 0 {
		c.SessiondPort = DefaultSessiondPort
	}
	if c.IdlePauseSeconds == 0 {
		c.IdlePauseSeconds = DefaultIdlePauseSeconds
	}
	// NOTE: ActiveDeadlineSeconds is deliberately NOT defaulted here: 0 means
	// "leave pod.Spec.ActiveDeadlineSeconds unset" (no backstop). The
	// -k8s-active-deadline-seconds flag and sandbox.activeDeadlineSeconds chart
	// value carry DefaultActiveDeadlineSeconds instead.
	if c.FlushIntervalSeconds == 0 {
		c.FlushIntervalSeconds = 30
	}
	if len(c.EgressAllowlist) == 0 {
		c.EgressAllowlist = append([]string(nil), DefaultEgressAllowlist...)
	}
	if c.EnvoyBootstrapConfigMapName == "" {
		c.EnvoyBootstrapConfigMapName = EnvoyBootstrapConfigMapName
	}
	if c.DecisionPointServerOptionsConfigMapName == "" {
		c.DecisionPointServerOptionsConfigMapName = DecisionPointServerOptionsConfigMapName
	}
	if c.DecisionPointServiceAccountName == "" {
		c.DecisionPointServiceAccountName = DecisionPointServiceAccountName
	}
	return c
}

// staticEgressHostLabelPattern matches one DNS label: alphanumeric at both
// ends, hyphens only inside the label. It mirrors egresswire's internal
// validateAllowlistHost rule for the static bootstrap render.
var staticEgressHostLabelPattern = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?$`)

// validateStaticEgressHost validates one egress allowlist entry with the same
// rules egresswire.RenderStaticBootstrap applies to its Domains input (an
// optional "*." prefix followed by hostname labels each matching
// [A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?, total length <= 253). PodConfig.Validate
// uses it in static Envoy mode so a malformed allowlist fails at hub startup
// instead of wedging every Spawn at render time. The leading-dot wildcard
// spelling is rejected here too (a leading empty label cannot match the
// label pattern).
func validateStaticEgressHost(host string) error {
	if len(host) == 0 {
		return fmt.Errorf("host must not be empty")
	}
	if len(host) > 253 {
		return fmt.Errorf("host %q exceeds 253 characters", host)
	}
	rest, isWildcard := strings.CutPrefix(host, "*.")
	if isWildcard && rest == "" {
		return fmt.Errorf("wildcard host %q has no domain after %q", host, "*.")
	}
	for _, label := range strings.Split(rest, ".") {
		if !staticEgressHostLabelPattern.MatchString(label) {
			return fmt.Errorf("host %q has invalid label %q (labels must match [A-Za-z0-9]([A-Za-z0-9-]*[A-Za-z0-9])?)", host, label)
		}
	}
	return nil
}

// Validate checks PodConfig fields (egress backend selection, static
// allowlist, proctor address, Kubernetes API CIDRs, EGR-01 gate, and EGR-14a
// gateway reachability) before rendering or spawning pods.
func (c PodConfig) Validate() error {
	if c.ActiveDeadlineSeconds < 0 {
		return fmt.Errorf("active deadline seconds must be >= 0 (0 disables the pod-level backstop), got %d", c.ActiveDeadlineSeconds)
	}
	backend := strings.ToLower(strings.TrimSpace(c.EgressBackend))
	if backend == "" {
		backend = EgressBackendEnvoy
	}
	// Fail closed on legacy leading-dot allowlist entries: the static-Envoy
	// render feeds EgressAllowlist straight into egresswire.RenderStaticBootstrap,
	// whose validateAllowlistHost rejects ".example.com" at render time — and a
	// render-time failure would wedge every spawn, so the config itself must not
	// carry the legacy spelling (use "*.example.com").
	for _, raw := range c.EgressAllowlist {
		if h := strings.ToLower(strings.TrimSpace(raw)); strings.HasPrefix(h, ".") {
			return fmt.Errorf("egress allowlist entry %q uses the legacy leading-dot wildcard spelling; use %q", raw, "*"+h)
		}
	}
	switch backend {
	case "squid":
		return fmt.Errorf("egress backend %q has been retired (EGR-00): %q is now the only supported egress backend; static Envoy mode is the default, and dynamic EgressGrant mode is opt-in via DynamicGrants / --k8s-egress-dynamic-grants / sandbox.egress.dynamicGrants.enabled", c.EgressBackend, EgressBackendEnvoy)
	case EgressBackendEnvoy:
		if c.DynamicGrants {
			// Dynamic mode needs a usable proctor and (possibly) the
			// Kubernetes API CIDRs; static mode never consumes either, so
			// their validation is gated on the grants model instead of
			// rejecting inert fields.
			proctorAddr := strings.TrimSpace(c.EgressProctorAddress)
			if proctorAddr == "" {
				proctorAddr = DefaultEgressProctorAddress
			}
			host, portStr, err := net.SplitHostPort(proctorAddr)
			if err != nil || strings.TrimSpace(host) == "" {
				return fmt.Errorf("invalid egress proctor address %q: want host:port", proctorAddr)
			}
			if p, err := strconv.Atoi(portStr); err != nil || p < 1 || p > 65535 {
				return fmt.Errorf("invalid egress proctor address port %q", proctorAddr)
			}
			for _, cidr := range c.KubernetesAPIEgressCIDRs {
				trimmed := strings.TrimSpace(cidr)
				if trimmed == "" {
					continue
				}
				if _, _, err := net.ParseCIDR(trimmed); err != nil {
					return fmt.Errorf("invalid kubernetes API egress CIDR %q: %w", cidr, err)
				}
			}
		} else {
			// Static mode (EGR-00) enforces the allowlist inside the rendered
			// bootstrap itself; validate its entries up front with the same
			// host rules egresswire.RenderStaticBootstrap applies, so a bad
			// allowlist fails at hub startup instead of wedging every spawn at
			// render time.
			for _, raw := range c.EgressAllowlist {
				if err := validateStaticEgressHost(strings.ToLower(strings.TrimSpace(raw))); err != nil {
					return fmt.Errorf("invalid egress allowlist entry %q: %w", raw, err)
				}
			}
		}
		// Egress-gate (EGR-01) knobs: partial gate configuration is
		// rejected (fail-closed) so an operator cannot silently render an
		// ungated pod; an enabled gate must carry the CA ConfigMap (ParseTarget
		// enforces) and at least one DNS server IPv4 literal (dnsPolicy None
		// with an empty nameservers list would leave the pod with no resolver at
		// all; the scoped DNS rule only admits IPv4 /32s, so an IPv6 literal
		// would pin an unreachable resolver).
		if !c.egressGateOptions().Enabled() && c.hasEgressGateKnobs() {
			return fmt.Errorf("egress-gate knobs are set but EgressGateAddress is empty: refusing to render an ungated pod")
		}
		if gate := c.egressGateOptions(); gate.Enabled() {
			if _, _, err := gate.ParseTarget(); err != nil {
				return fmt.Errorf("invalid egress-gate config: %w", err)
			}
			servers := 0
			for _, s := range c.EgressGateDNSServers {
				if strings.TrimSpace(s) == "" {
					continue
				}
				ip := net.ParseIP(strings.TrimSpace(s))
				if ip == nil || ip.To4() == nil {
					return fmt.Errorf("invalid egress-gate DNS server %q: want IPv4 literal (the scoped DNS rule only admits IPv4 /32s)", s)
				}
				servers++
			}
			if servers == 0 {
				return fmt.Errorf("egress gate requires at least one EgressGateDNSServers entry (dnsPolicy None pins the resolver; an empty dnsConfig.nameservers leaves the pod with none)")
			}
		}
		// Egress-sink (issue #447) knobs mirror the egress-gate strictness:
		// a sink namespace without an address is a startup error, and an
		// enabled sink address must parse as host:port (both the rendered
		// ALS cluster and the NetworkPolicy sink rule derive from it).
		if strings.TrimSpace(c.EgressSinkNamespace) != "" && strings.TrimSpace(c.EgressSinkAddress) == "" {
			return fmt.Errorf("egress-sink namespace is set but EgressSinkAddress is empty: refusing to render an ALS sink without an address")
		}
		if c.egressSinkEnabled() {
			host, _, err := parseEgressSinkTarget(c.EgressSinkAddress)
			if err != nil {
				return fmt.Errorf("invalid egress-sink config: %w", err)
			}
			// The sink egress rule scopes the peer by namespace label, which
			// NetworkPolicy cannot express for an out-of-cluster host: any
			// non-cluster address would render a dead rule and silently
			// blackhole the ALS stream. Fail fast instead of accepting an
			// address that can never deliver audit records.
			if egresswire.ClusterServiceNamespace(host) == "" {
				return fmt.Errorf("invalid egress-sink config: %q: sink host %q must be an in-cluster Service DNS name (<svc>.<ns>.svc[.cluster.local]); NetworkPolicy cannot scope an egress rule to an external host, so an out-of-cluster sink would silently never receive logs", c.EgressSinkAddress, host)
			}
		}
		// EGR-14a (issue #406): fail-closed guards for the gateway bearer — a
		// credential-proxy Secret needs a usable gateway endpoint, and gated
		// egress can only reach a loopback or gateway-namespace :8080 host
		// (exactly what the rendered NetworkPolicy permits).
		if err := validateGatewayEgress(c); err != nil {
			return err
		}
		return nil
	default:
		return fmt.Errorf("unsupported egress backend %q (want %q)", c.EgressBackend, EgressBackendEnvoy)
	}
}

// egressGateOptions returns the EGR-01 gate options for the render path.
// An empty EgressGateAddress yields the zero value (gating disabled); the
// namespace and token-audience defaults come from pkg/egresswire.
func (c PodConfig) egressGateOptions() egresswire.GateOptions {
	return egresswire.GateOptions{
		Address:     strings.TrimSpace(c.EgressGateAddress),
		CAConfigMap: strings.TrimSpace(c.EgressGateCAConfigMap),
		Audience:    strings.TrimSpace(c.EgressGateTokenAudience),
	}
}

// hasEgressGateKnobs reports whether any egress-gate field is set (used to
// reject gate configuration on non-envoy backends).
func (c PodConfig) hasEgressGateKnobs() bool {
	return strings.TrimSpace(c.EgressGateAddress) != "" ||
		strings.TrimSpace(c.EgressGateCAConfigMap) != "" ||
		strings.TrimSpace(c.EgressGateTokenAudience) != "" ||
		len(c.EgressGateDNSServers) > 0
}

// envoySidecarOptions returns the shared pkg/egresswire sidecar options for
// this PodConfig (dynamic mode: no ExtProcTCP opt-out, no allow-hosts on the
// envoy container — the decision-point carries the allowlist).
func (c PodConfig) envoySidecarOptions() egresswire.SidecarOptions {
	c = c.WithDefaults()
	return egresswire.SidecarOptions{
		DecisionPointImage:         c.DecisionPointImage,
		EnvoyImage:                 c.EnvoyImage,
		ImagePullPolicy:            c.ImagePullPolicy,
		AllowHosts:                 decisionPointAllowlist(c),
		ProctorAddress:             c.EgressProctorAddress,
		BootstrapConfigMapName:     c.EnvoyBootstrapConfigMapName,
		ServerOptionsConfigMapName: c.DecisionPointServerOptionsConfigMapName,
		ProctorCAConfigMapName:     c.EgressProctorCAConfigMap,
		Gate:                       c.egressGateOptions(),
	}
}

// staticEnvoySidecarOptions returns the pkg/egresswire sidecar options for
// the static Envoy mode (issue #415): the envoy container only, in the
// no-UDS mount shape github-agent-runner's static buildEnvoySidecar uses
// (ExtProcTCP: true — no ext_proc UDS socket exists because there is no
// decision-point at all), and no allow-hosts (the allowlist lives inside the
// static bootstrap, not the envoy container).
func (c PodConfig) staticEnvoySidecarOptions() egresswire.SidecarOptions {
	c = c.WithDefaults()
	return egresswire.SidecarOptions{
		EnvoyImage:             c.EnvoyImage,
		ImagePullPolicy:        c.ImagePullPolicy,
		BootstrapConfigMapName: c.EnvoyBootstrapConfigMapName,
		Gate:                   c.egressGateOptions(),
		ExtProcTCP:             true,
	}
}

// PodName returns a deterministic DNS-1123 compliant Pod name for sessionID.
func PodName(sessionID string) string {
	clean := strings.ToLower(sessionID)
	var b strings.Builder
	for _, r := range clean {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		}
	}
	s := strings.Trim(b.String(), "-")
	if len(s) > 48 {
		s = s[:48]
	}
	if s == "" {
		s = "session"
	}
	return "pi-sess-" + s
}

// TokenSecretName returns the per-session Secret name storing the session
// bearer (token), the daemon-RPC bearer (rpc-token), — for analyst sessions —
// the read-only analyst bearer (analyst-token), and — for planner sessions
// (issue #683) — the derived read-only MCP bearer (mcp-token).
func TokenSecretName(sessionID string) string {
	return PodName(sessionID) + "-token"
}

// NormalizeToolchain maps canonical and ARC versioned toolchain names
// (e.g. "go-1.26", "python-3.13", "rust-1.99", "java-21") onto the
// thin sandbox image suffix.
func NormalizeToolchain(toolchain string) string {
	tc := strings.ToLower(strings.TrimSpace(toolchain))
	switch {
	case tc == "golang" || tc == "go" || strings.HasPrefix(tc, "go-") || strings.HasPrefix(tc, "golang-"):
		return "golang"
	case tc == "python" || tc == "py" || strings.HasPrefix(tc, "python-"):
		return "python"
	case tc == "rust" || strings.HasPrefix(tc, "rust-"):
		return "rust"
	case tc == "java17" || tc == "java-17" || tc == "java:17" || strings.HasPrefix(tc, "java-17."):
		return "java17"
	case tc == "java21" || tc == "java-21" || tc == "java:21" || tc == "java" || strings.HasPrefix(tc, "java-21."):
		return "java21"
	default:
		return "agent"
	}
}

// SandboxImage returns the thin sandbox image ref for the requested toolchain.
func (c PodConfig) SandboxImage(toolchain string) string {
	tc := NormalizeToolchain(toolchain)
	return fmt.Sprintf("%s/%s-%s:%s", strings.TrimRight(c.ImageRepository, "/"), c.ImagePrefix, tc, c.ImageTag)
}

// BuildTokenSecret constructs the per-session scoped bearer token Secret.
// rpcToken (when non-empty) is the separate daemon-RPC bearer (EGR-14a, issue
// #407): the archive-upload bearer rides the envoy credential proxy, so the
// daemon's RPC auth moves to its own token. For analyst sessions it also
// stores the separate read-only analyst-token key; for planner sessions
// (issue #683) the derived read-only mcp-token key.
func BuildTokenSecret(namespace, sessionID string, kind sessions.Kind, token, rpcToken, analystToken, mcpToken string) *corev1.Secret {
	labels := map[string]string{
		LabelApp:       "pi-sessiond",
		LabelComponent: "sandbox",
		LabelSessionID: sessionID,
	}
	data := map[string][]byte{
		"token": []byte(token),
	}
	if rpcToken != "" {
		data[rpcTokenSecretKey] = []byte(rpcToken)
	}
	if kind == sessions.KindAnalyst && analystToken != "" {
		labels[LabelKind] = string(sessions.KindAnalyst)
		data["analyst-token"] = []byte(analystToken)
	}
	if kind == sessions.KindPlanner && mcpToken != "" {
		data["mcp-token"] = []byte(mcpToken)
	}
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      TokenSecretName(sessionID),
			Namespace: namespace,
			Labels:    labels,
		},
		Type: corev1.SecretTypeOpaque,
		Data: data,
	}
}

// BuildEnvoyBootstrapConfigMap returns the ConfigMap carrying the envoy
// forward-proxy bootstrap rendered by pkg/egresswire — the single source of
// truth shared with github-agent-runner deployments (issue #393). The
// mode depends on cfg.DynamicGrants: dynamic mode renders the
// ext_proc/decision-point bootstrap (tls_inspect/sni_ext_proc SNI re-check
// hop); static mode (the default, issue #415) renders the
// RenderStaticBootstrap allowlist-enforced bootstrap with no ext_proc and
// no decision-point cluster. When the egress gate (EGR-01) is configured,
// the gate-aware bootstrap is rendered and the filesystem-SDS document
// (GateSDSDocument) is added under the EgressGateSDSFile key the
// egress-gate-token volume projects. When the gateway credential proxy
// (EGR-14a, issues #406 / #407) is active — the envoy backend with a
// gateway Secret and/or a hub-side endpoint — the bootstrap is additionally
// run through egresswire.InjectCredentialProxy (loopback :10001
// credential_proxy listener + one credential_injector hop per endpoint;
// the shared builder works on both the dynamic and static bootstraps) and
// one per-endpoint credential SDS DiscoveryResponse (sds-<slug>.yaml,
// egresswire v0.8.0) is stored under its own key for the egress-creds
// volume to project. With no credentialed endpoint the injection is a
// strict no-op and the payload stays byte-identical.
//
// The rendered content is spec-independent (issue #413): the analyst hop and
// its SDS document render for every envoy pod regardless of
// spec.SessionKind, and the hub-side endpoints carry stable per-deployment
// SDS secret names (hubCredentialSDSName) rather than the per-session Secret
// name, so only cfg (plus the hub's own constant HubURL) can change the
// payload — concurrent sessions never rewrite the shared ConfigMap, and the
// per-session bearer Secret is sourced per pod at projection time
// (credentialVolume).
func BuildEnvoyBootstrapConfigMap(cfg PodConfig, spec hub.SpawnSpec) (*corev1.ConfigMap, error) {
	cfg = cfg.WithDefaults()
	gate := cfg.egressGateOptions()
	var bootstrap string
	var err error
	if cfg.DynamicGrants {
		bootstrap, err = egresswire.RenderDynamicBootstrap(egresswire.DynamicOptions{Gate: gate})
	} else {
		// Static Envoy mode (issue #415, EGR-00): the allowlist is enforced
		// inside the bootstrap itself — one virtual_host per allowlisted host
		// plus the catch-all 403 — so the pod needs no decision-point, no
		// EgressGrant CRD, and no proctor. Domains derive from cfg only
		// (the issue-#413 spec-independent shared ConfigMap invariant);
		// gateway/hub hosts need no entries because the credential-proxy
		// upstreams are STRICT_DNS hop clusters independent of the allowlist.
		bootstrap, err = egresswire.RenderStaticBootstrap(egresswire.StaticOptions{
			Domains: cfg.EgressAllowlist,
			Gate:    gate,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("render sandbox envoy bootstrap: %w", err)
	}
	// EGR-14a (issues #406 / #407): with the credential proxy active, add the
	// loopback :10001 credential_proxy listener + one credential_injector hop
	// per endpoint after the gate-aware render (strict no-op — byte-identical
	// payload — when no endpoint is configured).
	credOpts, err := cfg.credentialProxyOptions(spec)
	if err != nil {
		return nil, fmt.Errorf("resolve credential proxy: %w", err)
	}
	if credOpts.Enabled() {
		bootstrap, err = egresswire.InjectCredentialProxy(bootstrap, credOpts)
		if err != nil {
			return nil, fmt.Errorf("inject credential proxy: %w", err)
		}
	}
	// Issue #447: with the opt-in ALS egress sink configured, append the
	// egress_sink h2c cluster and the gRPC ALS access_log entry alongside
	// the always-on stdout JSON entry on every HCM (after the credential
	// proxy pass, so the proxy hop listeners stream to the sink too).
	// Strict no-op — byte-identical payload — when EgressSinkAddress is
	// empty; fail-open, no volumes/secrets/CRDs are involved.
	if cfg.egressSinkEnabled() {
		sinkHost, sinkPort, serr := parseEgressSinkTarget(cfg.EgressSinkAddress)
		if serr != nil {
			return nil, fmt.Errorf("resolve egress-sink address: %w", serr)
		}
		if bootstrap, err = injectEgressSink(bootstrap, sinkHost, sinkPort); err != nil {
			return nil, fmt.Errorf("inject egress-sink access log: %w", err)
		}
	}
	data := map[string]string{
		"envoy.yaml": bootstrap,
	}
	if gate.Enabled() {
		data[egresswire.EgressGateSDSFile] = egresswire.GateSDSDocument()
	}
	if credOpts.Enabled() {
		sdsDocs, err := egresswire.CredentialSDSDocuments(credOpts)
		if err != nil {
			return nil, fmt.Errorf("render credential SDS documents: %w", err)
		}
		for filename, doc := range sdsDocs {
			data[filename] = doc
		}
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.EnvoyBootstrapConfigMapName,
			Namespace: cfg.Namespace,
			Labels: map[string]string{
				LabelApp:       "pi-sessiond",
				LabelComponent: "sandbox-egress",
			},
		},
		Data: data,
	}, nil
}

// BuildDecisionPointServerOptionsConfigMap returns the ConfigMap pinning the
// decision-point server options from the canonical pkg/egresswire payload.
// UDS ext_proc mode (v0.8.0) disables the TCP SDK path, so the file pins no
// extproc_port; the remaining values mirror the SDK defaults (ServerOptions
// replaces defaults wholesale, so every field must be spelled out).
func BuildDecisionPointServerOptionsConfigMap(cfg PodConfig) *corev1.ConfigMap {
	cfg = cfg.WithDefaults()
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cfg.DecisionPointServerOptionsConfigMapName,
			Namespace: cfg.Namespace,
			Labels: map[string]string{
				LabelApp:       "pi-sessiond",
				LabelComponent: "sandbox-egress",
			},
		},
		Data: map[string]string{
			"options.yaml": egresswire.DecisionPointServerOptions(),
		},
	}
}

// decisionPointAllowlist returns sorted, deduped allowlist patterns formatted
// for decision-point --allow flags. Leading-dot wildcards are no longer
// accepted anywhere (Validate rejects them), so this only lowercases and
// dedups. Upstream github-agent-runner addons/egress-proctor
// internal/policy.NewPolicy adds
// both the bare apex domain ("github.com") and subdomains for "*.github.com".
func decisionPointAllowlist(cfg PodConfig) []string {
	cfg = cfg.WithDefaults()
	seen := map[string]struct{}{}
	var out []string
	for _, raw := range cfg.EgressAllowlist {
		h := strings.ToLower(strings.TrimSpace(raw))
		if h == "" {
			continue
		}
		if _, ok := seen[h]; ok {
			continue
		}
		seen[h] = struct{}{}
		out = append(out, h)
	}
	sort.Strings(out)
	return out
}

// HubPortFromURL derives the TCP port sandbox pods should reach the session-hub
// service on, from the hub base URL (e.g. "http://session-hub:8788" -> 8788).
// When the URL carries no explicit port, the scheme default is used (http -> 80,
// https -> 443); otherwise fallback is returned when the URL cannot be parsed
// or carries an unknown scheme.
func HubPortFromURL(rawURL string, fallback int32) int32 {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return fallback
	}
	port := u.Port()
	if port == "" {
		switch strings.ToLower(u.Scheme) {
		case "http":
			return 80
		case "https":
			return 443
		}
		return fallback
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return fallback
	}
	return int32(p)
}

// BuildSandboxNetworkPolicy creates the GKE Dataplane V2 NetworkPolicy for
// interactive sandbox pods:
//   - Ingress ONLY from session-hub in session-system on the pod's own
//     SessiondPort (no lateral traffic).
//   - Egress ONLY to DNS (53), ai-gateway (8080), session-system on hubPort
//     (the session-hub listener sandbox pods are pointed at — derived from the
//     hub URL, not the pod's own SessiondPort, so split-listener mode works),
//     and external HTTPS (443) explicitly excluding 169.254.169.254/32 and
//     RFC1918 CIDRs.
func BuildSandboxNetworkPolicy(cfg PodConfig, hubPort int32) *networkingv1.NetworkPolicy {
	cfg = cfg.WithDefaults()
	if hubPort <= 0 {
		hubPort = cfg.SessiondPort
	}
	tcp := corev1.ProtocolTCP
	port443 := intstr.FromInt32(443)
	port8080 := intstr.FromInt32(8080)
	portHub := intstr.FromInt32(hubPort)
	portSessiond := intstr.FromInt32(cfg.SessiondPort)
	gate := cfg.egressGateOptions()

	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      NetworkPolicyName,
			Namespace: cfg.Namespace,
			Labels: map[string]string{
				LabelApp:       "pi-sessiond",
				LabelComponent: "sandbox",
			},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					LabelComponent: "sandbox",
				},
			},
			PolicyTypes: []networkingv1.PolicyType{
				networkingv1.PolicyTypeIngress,
				networkingv1.PolicyTypeEgress,
			},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{
					From: []networkingv1.NetworkPolicyPeer{
						{
							NamespaceSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									"kubernetes.io/metadata.name": cfg.SessionHubNamespace,
								},
							},
							PodSelector: &metav1.LabelSelector{
								MatchLabels: map[string]string{
									LabelApp: "session-hub",
								},
							},
						},
					},
					Ports: []networkingv1.NetworkPolicyPort{
						{Protocol: &tcp, Port: &portSessiond},
					},
				},
			},
			Egress: func() []networkingv1.NetworkPolicyEgressRule {
				// EGR-02: scope DNS to the cluster resolvers the scoped
				// rule polices (kube-dns / node-local-dns pods plus the
				// GKE NodeLocal DNSCache link-local address), plus any
				// gate DNS servers pinned in the pod dnsConfig — raw
				// :53 sockets must not reach external attacker-controlled
				// nameservers as an exfiltration/C2 channel.
				var dnsExtras []string
				for _, s := range cfg.EgressGateDNSServers {
					if ip := net.ParseIP(strings.TrimSpace(s)); ip != nil && ip.To4() != nil {
						dnsExtras = append(dnsExtras, ip.String()+"/32")
					}
				}
				dnsRule := egresswire.ScopedDNSRule(dnsExtras)
				rules := []networkingv1.NetworkPolicyEgressRule{
					dnsRule,
					{
						To: []networkingv1.NetworkPolicyPeer{
							{
								NamespaceSelector: &metav1.LabelSelector{
									MatchLabels: map[string]string{
										"kubernetes.io/metadata.name": cfg.AIGatewayNamespace,
									},
								},
							},
						},
						Ports: []networkingv1.NetworkPolicyPort{
							{Protocol: &tcp, Port: &port8080},
						},
					},
					{
						To: []networkingv1.NetworkPolicyPeer{
							{
								NamespaceSelector: &metav1.LabelSelector{
									MatchLabels: map[string]string{
										"kubernetes.io/metadata.name": cfg.SessionHubNamespace,
									},
								},
								PodSelector: &metav1.LabelSelector{
									MatchLabels: map[string]string{
										LabelApp: "session-hub",
									},
								},
							},
						},
						Ports: []networkingv1.NetworkPolicyPort{
							{Protocol: &tcp, Port: &portHub},
						},
					},
				}
				if gate.Enabled() {
					// EGR-01: with the egress gate configured, every
					// internet-facing dial rides the in-pod Envoy ->
					// egress-gate tunnel, so the internet-wide :443 rule is
					// REPLACED by the gate rule (not merely joined) and no
					// 0.0.0.0/0 remains anywhere in the pod policy.
					if r, ok := egresswire.EgressGateRule(gate); ok {
						rules = append(rules, r)
					}
				} else {
					rules = append(rules, networkingv1.NetworkPolicyEgressRule{
						To: []networkingv1.NetworkPolicyPeer{
							{
								IPBlock: &networkingv1.IPBlock{
									CIDR: "0.0.0.0/0",
									Except: []string{
										"169.254.169.254/32", // Block GKE metadata / Workload Identity endpoint
										"10.0.0.0/8",         // Block cluster/pod lateral RFC1918 traffic
										"172.16.0.0/12",
										"192.168.0.0/16",
									},
								},
							},
						},
						Ports: []networkingv1.NetworkPolicyPort{
							{Protocol: &tcp, Port: &port443},
						},
					})
				}
				// Dynamic-grants mode (issue #415 opt-in) runs the per-pod
				// decision-point sidecar that watches EgressGrant CRs in its
				// own namespace (Kubernetes API :443) and escalates denials to
				// the central proctor Service (:8443). Static mode has neither
				// a decision-point nor a proctor, so neither rule renders.
				// When KubernetesAPIEgressCIDRs is empty,
				// egresswire.KubernetesAPIEgressRule emits the unroutable
				// 192.0.2.1/32 placeholder so private/RFC1918 API endpoints
				// stay blocked until configured; note the egress gate removes
				// the 0.0.0.0/0:443 rule, so public-IP control-plane endpoints
				// require KubernetesAPIEgressCIDRs to be set explicitly.
				if cfg.DynamicGrants {
					rules = append(rules, egresswire.KubernetesAPIEgressRule(cfg.KubernetesAPIEgressCIDRs))
					// The proctor escalation rule carries the namespace
					// AND pod selectors for the proctor pods; the
					// authenticated decision-point -> proctor TLS dial
					// (--proctor-ca/--proctor-token) rides this same rule.
					if r, ok := egresswire.ProctorEgressRule(cfg.EgressProctorAddress); ok {
						rules = append(rules, r)
					}
				}
				// Issue #447: the ALS sink stream is a dial from the
				// in-pod Envoy, so the sink rule must exist in every mode
				// (gate on/off, static/dynamic); the namespace-scoped peer +
				// parsed TCP port only render when the sink is configured.
				if r, ok := egressSinkEgressRule(cfg); ok {
					rules = append(rules, r)
				}
				return rules
			}(),
		},
	}
}

// BuildSandboxPod constructs the interactive sandbox Pod:
//   - Native sidecar `envoy` (plus `decision-point` when DynamicGrants is true)
//   - Native sidecar `github-auth` (author write-branch App; omitted for analyst
//     and planner sessions — neither needs GitHub write access. Planner clones the
//     repo read-only over HTTPS via envoy (public repos only; private
//     repos fail without credentials) and issues are submitted via the
//     session-hub UI with the user's OAuth token.)
//   - Main container `agent` running `pi-sessiond` with zero GCS/GCP IAM and AutomountServiceAccountToken=false.
func BuildSandboxPod(cfg PodConfig, spec hub.SpawnSpec) *corev1.Pod {
	cfg = cfg.WithDefaults()
	kind := spec.SessionKind
	if kind == "" {
		kind = sessions.KindInteractive
	}
	tc := spec.Toolchain
	if tc == "" {
		tc = "agent"
	}

	// EGR-14a (issues #406 / #407): when the credential proxy is active, none
	// of the bearers ride this container — AGENT_GATEWAY_TOKEN, SESSION_HUB_TOKEN,
	// and SESSION_ANALYST_TOKEN are dropped and their URLs are rewritten to the
	// loopback :10001 proxy prefixes. Proxied hosts leave NO_PROXY only in that
	// proxied case (loopback is already in the proxy env's bypass set). The hub
	// host is the one exception: a planner carrying an MCP bearer dials it
	// directly (see the noProxyTargets construction below).
	credEps, _ := cfg.credentialProxyEndpointsOrLegacy(spec)
	gatewayEP, hasGatewayEP := credentialEndpointBySlug(credEps, gatewayCredentialSlug)
	sinkEP, hasSinkEP := credentialEndpointBySlug(credEps, sessionSinkCredentialSlug)
	analystEP, hasAnalystEP := credentialEndpointBySlug(credEps, analystCredentialSlug)
	gatewayURL := cfg.GatewayEndpoint
	if hasGatewayEP {
		gatewayURL = credentialProxyURL(gatewayEP)
	}
	sessionHubURL := spec.HubURL
	if hasSinkEP {
		sessionHubURL = credentialProxyURL(sinkEP)
	}
	sessionAnalystURL := spec.HubURL
	if hasAnalystEP {
		sessionAnalystURL = credentialProxyURL(analystEP)
	}
	proxyAddr := fmt.Sprintf("http://127.0.0.1:%d", DefaultEnvoyProxyPort)
	noProxyHosts := []string{"localhost", "127.0.0.1", "::1"}
	var noProxyTargets []string
	if !hasGatewayEP {
		noProxyTargets = append(noProxyTargets, cfg.GatewayEndpoint)
	}
	// The hub host leaves NO_PROXY only when nothing dials it directly. That is
	// the proxied case for ingest (SESSION_HUB_URL rides the loopback
	// /session-sink hop), but issue #683 adds a second direct client: the
	// planner's SESSION_HUB_MCP_URL points at spec.HubURL — /mcp is not one of
	// the proxied credential endpoints, and pi's proxy-aware fetch dispatcher
	// honors NO_PROXY per request, so in sink mode the hub host must stay in
	// the bypass set whenever an MCP bearer is issued, or MCP calls ride the
	// envoy allowlist (which has no hub route) and 403 EGRESS_HOST_NOT_ALLOWED.
	// The sandbox NetworkPolicy already permits direct pod->hub egress on the
	// hub port, so this stays inside the enforced egress boundary.
	if !hasSinkEP || spec.McpToken != "" {
		noProxyTargets = append(noProxyTargets, spec.HubURL)
	}
	for _, raw := range noProxyTargets {
		if h := urlHost(raw); h != "" {
			noProxyHosts = append(noProxyHosts, h)
		}
	}
	noProxy := strings.Join(noProxyHosts, ",")

	tokenSecret := TokenSecretName(spec.SessionID)
	// The proxy env block (HTTP(S)_PROXY in both casings plus
	// NO_PROXY/no_proxy, pointing in-pod clients at the loopback egress
	// listener) is owned by pkg/egresswire.
	agentEnv := append(egresswire.ProxyEnv(proxyAddr, noProxy),
		corev1.EnvVar{Name: "SESSION_ID", Value: spec.SessionID},
		corev1.EnvVar{Name: "SESSION_NAME", Value: spec.SessionName},
		corev1.EnvVar{Name: "SESSION_KIND", Value: string(kind)},
		corev1.EnvVar{Name: "TOOLCHAIN", Value: tc},
		corev1.EnvVar{Name: "GITHUB_REPO", Value: spec.Repo},
		corev1.EnvVar{Name: "GITHUB_BRANCH", Value: spec.Branch},
		corev1.EnvVar{Name: "SESSION_HUB_URL", Value: sessionHubURL},
		corev1.EnvVar{Name: "PI_SESSIOND_ADDR", Value: fmt.Sprintf("0.0.0.0:%d", cfg.SessiondPort)},
		corev1.EnvVar{Name: "PI_WORK_DIR", Value: "/work/repo"},
		corev1.EnvVar{Name: "AGENT_GATEWAY_URL", Value: gatewayURL},
		corev1.EnvVar{Name: "PI_IDLE_PAUSE_SECONDS", Value: fmt.Sprintf("%d", cfg.IdlePauseSeconds)},
		corev1.EnvVar{Name: "PI_FLUSH_INTERVAL_SECONDS", Value: fmt.Sprintf("%d", cfg.FlushIntervalSeconds)},
	)
	// Issue #923: hand the sandbox its hub-assigned pod generation so
	// pi-sessiond echoes it back on metadata flushes and ingest can ignore
	// flushes from a dead pod generation. Unset/legacy specs (0) inject
	// nothing and keep the pre-generation behavior (parity with
	// LocalSpawner).
	if spec.PodGeneration > 0 {
		agentEnv = append(agentEnv, corev1.EnvVar{
			Name:  "SESSION_POD_GENERATION",
			Value: fmt.Sprintf("%d", spec.PodGeneration),
		})
	}
	// EGR-14a (issue #407): SESSION_HUB_TOKEN rides the /session-sink hop's
	// SDS file, not this env. The daemon's RPC bearer becomes the separate
	// per-session rpc-token instead (the upload token never authenticates
	// daemon RPC on this backend); pi-sessiond still derives its RPC bearer
	// from SESSION_HUB_TOKEN when PI_SESSIOND_TOKEN is absent, so LocalSpawner
	// / pre-EGR-14a sessions keep the legacy fallback below.
	if hasSinkEP {
		agentEnv = append(agentEnv, corev1.EnvVar{
			Name: "PI_SESSIOND_TOKEN",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: tokenSecret},
					Key:                  rpcTokenSecretKey,
				},
			},
		})
	} else {
		agentEnv = append(agentEnv, corev1.EnvVar{
			Name: "SESSION_HUB_TOKEN",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: tokenSecret},
					Key:                  "token",
				},
			},
		})
	}
	if kind == sessions.KindPlanner {
		// Planner sessions run the issue-drafter instructions. They omit the
		// github-auth sidecar (no repo write access) and require no analyst
		// token. Issue #683: they also carry the derived per-session read-only
		// MCP bearer for the session-hub MCP tools on POST /mcp. Unlike
		// /internal/* ingest, which rides the loopback /session-sink hop in
		// EGR-14a sink mode, MCP is dialed directly at spec.HubURL, so the hub
		// host is kept in NO_PROXY whenever this token is issued (see
		// noProxyTargets above); the sandbox NetworkPolicy already allows
		// direct pod->hub egress. The bearer rides the per-session Secret via
		// SecretKeyRef (no new cloud creds).
		// Legacy mode (no SESSION_TOKEN_SIGNING_KEY) issues no MCP token and
		// BuildTokenSecret stores no "mcp-token" key: gate the pair on a
		// non-empty token (LocalSpawner and pi-sessiond parity), else the
		// SecretKeyRef to the missing key wedges the pod in CreateContainerConfigError.
		agentEnv = append(agentEnv,
			corev1.EnvVar{Name: "PI_AGENTS_MD", Value: "/opt/agents/planner.md"},
		)
		if spec.McpToken != "" {
			agentEnv = append(agentEnv,
				corev1.EnvVar{Name: "SESSION_HUB_MCP_URL", Value: spec.HubURL},
				corev1.EnvVar{
					Name: "SESSION_HUB_MCP_TOKEN",
					ValueFrom: &corev1.EnvVarSource{
						SecretKeyRef: &corev1.SecretKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: tokenSecret},
							Key:                  "mcp-token",
						},
					},
				},
			)
		}
	}
	if kind == sessions.KindAnalyst {
		agentEnv = append(agentEnv,
			corev1.EnvVar{Name: "PI_AGENTS_MD", Value: "/opt/agents/analyst.md"},
			corev1.EnvVar{Name: "SESSION_ANALYST_URL", Value: sessionAnalystURL},
		)
		if !hasAnalystEP {
			// EGR-14a (issue #407): with the /analyst hop active the bearer rides
			// its SDS file, not this env.
			agentEnv = append(agentEnv, corev1.EnvVar{
				Name: "SESSION_ANALYST_TOKEN",
				ValueFrom: &corev1.EnvVarSource{
					SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: tokenSecret},
						Key:                  "analyst-token",
					},
				},
			})
		}
	}
	if spec.Provider != "" {
		agentEnv = append(agentEnv, corev1.EnvVar{Name: "PI_PROVIDER", Value: spec.Provider})
	}
	if spec.Model != "" {
		agentEnv = append(agentEnv, corev1.EnvVar{Name: "PI_MODEL", Value: spec.Model})
	}
	if spec.ThinkingLevel != "" {
		agentEnv = append(agentEnv, corev1.EnvVar{Name: "PI_THINKING_LEVEL", Value: spec.ThinkingLevel})
	}
	if cfg.GatewaySecretName != "" && !hasGatewayEP {
		// EGR-14a: with the credential proxy active the bearer rides the
		// envoy sidecar's egress-creds volume instead of this env var.
		agentEnv = append(agentEnv, corev1.EnvVar{
			Name: "AGENT_GATEWAY_TOKEN",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: cfg.GatewaySecretName},
					Key:                  cfg.GatewaySecretKey,
				},
			},
		})
	}

	volumes := []corev1.Volume{
		{Name: "work", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "gh-token", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
	}
	// Dynamic mode: the decision-point + envoy native-sidecar volume set is
	// owned by pkg/egresswire: server-options, the pod-private ext_proc UDS
	// emptyDir (writable in decision-point, read-only in envoy, never in the
	// agent container), the envoy-bootstrap ConfigMap (envoy.yaml ->
	// bootstrap.yaml remap), the projected kube-api-token trio, and the
	// proctor CA + dedicated proctor token (token separation from
	// kube-api-token, issues #385/#386). When the egress gate (EGR-01) is
	// configured, the egress-gate-token (projected SA token +
	// filesystem-SDS document from the bootstrap ConfigMap) and
	// egress-gate-ca volumes are added and mounted ONLY in envoy.
	// Static mode (issue #415): no decision-point at all, so only the
	// envoy-shaped subset of that volume set exists — the envoy-bootstrap
	// ConfigMap plus the two gate volumes when gating.
	if cfg.DynamicGrants {
		volumes = append(volumes, envoySidecarVolumes(cfg)...)
	} else {
		volumes = append(volumes, staticEnvoySidecarVolumes(cfg)...)
	}
	// EGR-14a (issues #406 / #407): the credential proxy adds the
	// egress-creds projected volume (bearer Secret keys +
	// per-endpoint sds-<slug>.yaml, same-directory rotation invariant), also
	// mounted ONLY in envoy.
	if len(credEps) > 0 {
		volumes = append(volumes, credentialVolume(cfg, spec, credEps))
	}
	// Broker mode (issue #436): interactive sessions with a repo run all
	// GitHub traffic through the gh-broker listener in the github-auth
	// sidecar, so the agent container gets zero readable GitHub bearer —
	// the /tokens mount is dropped and the gh shim + git insteadOf rewrite
	// are pointed at the loopback broker. Zero-repo interactive sessions
	// render exactly as today (gh-broker cannot run without
	// GITHUB_REPO_NAME, and those sessions rely on the unrestricted token
	// file); planner/analyst never mount github-auth at all.
	brokerMode := cfg.GitHubBroker && cfg.GitHubAppSecretName != "" &&
		kind != sessions.KindAnalyst && kind != sessions.KindPlanner && spec.Repo != ""
	if brokerMode {
		agentEnv = append(agentEnv,
			corev1.EnvVar{Name: "AGENTRUNNER_GH_BROKER_URL", Value: githubBrokerBaseURL()},
			corev1.EnvVar{Name: "GITHUB_REPOSITORY", Value: spec.Repo},
		)
	}
	agentMounts := []corev1.VolumeMount{
		{Name: "work", MountPath: "/work/repo"},
	}
	if !brokerMode {
		agentMounts = append(agentMounts, corev1.VolumeMount{Name: "gh-token", MountPath: "/tokens", ReadOnly: true})
	}
	if cfg.ModelCatalogConfigMap != "" {
		volumes = append(volumes, corev1.Volume{
			Name: "model-catalog",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: cfg.ModelCatalogConfigMap},
				},
			},
		})
		agentMounts = append(agentMounts, corev1.VolumeMount{
			Name:      "model-catalog",
			MountPath: "/etc/pi-sessiond",
			ReadOnly:  true,
		})
		agentEnv = append(agentEnv, corev1.EnvVar{Name: "PI_MODEL_CATALOG", Value: "/etc/pi-sessiond/models.json"})
	}

	always := corev1.ContainerRestartPolicyAlways
	initContainers := buildEnvoySidecars(cfg, len(credEps) > 0)

	// Include github-auth sidecar for interactive sessions when configured;
	// analyst and planner sessions omit it (zero GitHub write access — planner
	// clones the repo read-only over HTTPS via envoy, public repos only;
	// private repos fail without credentials — and issues are submitted via the
	// session-hub UI).
	if kind != sessions.KindAnalyst && kind != sessions.KindPlanner && cfg.GitHubAppSecretName != "" {
		volumes = append(volumes, corev1.Volume{
			Name: "gh-app-key",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: cfg.GitHubAppSecretName},
			},
		})
		ghEnv := []corev1.EnvVar{
			{Name: "GITHUB_APP_PRIVATE_KEY_PATH", Value: "/run/secrets/gh-app/private-key.pem"},
		}
		if cfg.GitHubAppConfigMapName != "" {
			ghEnv = append(ghEnv,
				corev1.EnvVar{
					Name: "GITHUB_APP_ID",
					ValueFrom: &corev1.EnvVarSource{
						ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: cfg.GitHubAppConfigMapName},
							Key:                  "github_app_id",
						},
					},
				},
				corev1.EnvVar{
					Name: "GITHUB_APP_INSTALLATION_ID",
					ValueFrom: &corev1.EnvVarSource{
						ConfigMapKeyRef: &corev1.ConfigMapKeySelector{
							LocalObjectReference: corev1.LocalObjectReference{Name: cfg.GitHubAppConfigMapName},
							Key:                  "github_app_installation_id",
						},
					},
				},
			)
		}
		if spec.Repo != "" {
			ghEnv = append(ghEnv, corev1.EnvVar{Name: "GITHUB_REPO_NAME", Value: spec.Repo})
		}
		// Broker mode (issue #436): refresh.sh auto-launches gh-broker in
		// write mode (interactive sessions push working branches / open PRs)
		// once /tokens/token exists; GITHUB_REPO_NAME above pins it to the
		// single allowed owner/repo (the broker exits without it).
		if brokerMode {
			ghEnv = append(ghEnv,
				corev1.EnvVar{Name: "GH_BROKER_MODE", Value: "write"},
				corev1.EnvVar{Name: "GH_BROKER_ADDR", Value: DefaultGitHubBrokerAddr},
			)
		}
		// Route github-auth's GitHub API traffic through the in-pod envoy
		// listener (issue #425): with the EGR-01 gate enabled the NetworkPolicy
		// drops direct api.github.com:443, so without proxy env the token can
		// never be minted and the StartupProbe wedges the pod. Loopback stays
		// in NO_PROXY for in-pod health checks; github-auth has no gateway/hub
		// dependency, so the agent's extended noProxy list is not needed.
		ghEnv = append(ghEnv, egresswire.ProxyEnv(proxyAddr, "localhost,127.0.0.1,::1")...)
		// Probes: beyond the minted token, broker mode must also prove the
		// gh-broker listener is up (refresh.sh binds it AFTER the first
		// mint), so agent's gh calls cannot race the bind. The bash TCP dial
		// covers both; bash is in the Alpine sidecar image.
		probeCmd := []string{"test", "-s", "/tokens/token"}
		if brokerMode {
			brokerHost, brokerPort, _ := net.SplitHostPort(DefaultGitHubBrokerAddr)
			probeCmd = []string{"bash", "-c", "test -s /tokens/token && exec 3<>/dev/tcp/" + brokerHost + "/" + brokerPort}
		}
		initContainers = append(initContainers, corev1.Container{
			Name:            "github-auth",
			Image:           cfg.GitHubAuthImage,
			ImagePullPolicy: cfg.ImagePullPolicy,
			RestartPolicy:   &always,
			Env:             ghEnv,
			// PSS "restricted" (issue #432): github-auth never writes to its
			// rootfs; the minted token goes to the /tokens volume and the probes
			// are read-only `test -s` checks. It runs as the pod-level numeric
			// RunAsUser (1000), so runAsNonRoot is kubelet-verifiable.
			SecurityContext: &corev1.SecurityContext{
				AllowPrivilegeEscalation: boolPtr(false),
				Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
				ReadOnlyRootFilesystem:   boolPtr(true),
			},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "gh-token", MountPath: "/tokens"},
				{Name: "gh-app-key", MountPath: "/run/secrets/gh-app", ReadOnly: true},
			},
			StartupProbe: &corev1.Probe{
				ProbeHandler: corev1.ProbeHandler{
					Exec: &corev1.ExecAction{Command: probeCmd},
				},
				InitialDelaySeconds: 1,
				PeriodSeconds:       1,
				FailureThreshold:    30,
			},
			ReadinessProbe: &corev1.Probe{
				ProbeHandler: corev1.ProbeHandler{
					Exec: &corev1.ExecAction{Command: probeCmd},
				},
				InitialDelaySeconds: 1,
				PeriodSeconds:       2,
			},
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("50m"),
					corev1.ResourceMemory: resource.MustParse("64Mi"),
				},
			},
		})
	}

	serviceAccountName := cfg.ServiceAccountName
	if cfg.DynamicGrants && strings.TrimSpace(serviceAccountName) == "" {
		// Static mode (issue #415) has no decision-point ServiceAccount: the
		// pod runs under no ServiceAccount at all (the empty "default" SA is
		// never bound; automountServiceAccountToken stays false either way).
		serviceAccountName = cfg.DecisionPointServiceAccountName
	}

	automount := false
	enableServiceLinks := false
	runAsNonRoot := true
	// RunAsUser must be numeric: the kubelet rejects runAsNonRoot=true for
	// containers whose effective user cannot be verified as non-root (e.g. an
	// image ending in a non-numeric `USER node`). 1000 is the uid of the
	// `node` user in the sandbox image and matches FSGroup; the envoy /
	// decision-point sidecars set their own container-level RunAsUser, which
	// overrides this pod-level default. github-auth also runs as UID 1000.
	runAsUser := int64(1000)
	fsGroup := int64(1000)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      PodName(spec.SessionID),
			Namespace: cfg.Namespace,
			Labels: map[string]string{
				LabelApp:       "pi-sessiond",
				LabelComponent: "sandbox",
				LabelSessionID: spec.SessionID,
				LabelKind:      string(kind),
				LabelToolchain: tc,
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyNever,
			AutomountServiceAccountToken: &automount,
			EnableServiceLinks:           &enableServiceLinks,
			ServiceAccountName:           serviceAccountName,
			SecurityContext: &corev1.PodSecurityContext{
				// PSS "restricted" baseline (issue #432): RunAsUser pins a numeric,
				// kubelet-verifiable non-root UID (a non-root UID alone is not
				// sufficient when the image's USER is a non-numeric name like
				// `node`). envoy/decision-point override with their sidecar UIDs.
				FSGroup:        &fsGroup,
				RunAsNonRoot:   &runAsNonRoot,
				RunAsUser:      &runAsUser,
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
			},
			InitContainers: initContainers,
			Containers: []corev1.Container{
				{
					Name:            "agent",
					Image:           cfg.SandboxImage(tc),
					ImagePullPolicy: cfg.ImagePullPolicy,
					Ports: []corev1.ContainerPort{
						{Name: "http", ContainerPort: cfg.SessiondPort, Protocol: corev1.ProtocolTCP},
					},
					Env: agentEnv,
					// PSS "restricted" (issue #432): drop all capabilities and block
					// privilege escalation. Deliberately NOT ReadOnlyRootFilesystem:
					// toolchain images need a writable rootfs until /tmp and $HOME
					// become emptyDirs (separate future work).
					SecurityContext: &corev1.SecurityContext{
						AllowPrivilegeEscalation: boolPtr(false),
						Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
					},
					VolumeMounts: agentMounts,
					ReadinessProbe: &corev1.Probe{
						ProbeHandler: corev1.ProbeHandler{
							HTTPGet: &corev1.HTTPGetAction{
								Path: "/api/health",
								Port: intstr.FromInt32(cfg.SessiondPort),
							},
						},
						InitialDelaySeconds: 1,
						PeriodSeconds:       2,
					},
					Resources: sandboxResources(kind, tc, spec.Size),
				},
			},
			Volumes: volumes,
		},
	}
	// EGR-03: with egress gating enabled, pin the pod resolver to the
	// operator-supplied cluster DNS servers (dnsPolicy None never falls
	// back to the node resolver; Validate requires a non-empty IP list).
	if cfg.egressGateOptions().Enabled() {
		dnsPolicy, dnsConfig := egresswire.EgressGateDNSLockdown(cfg.Namespace, cfg.EgressGateDNSServers)
		pod.Spec.DNSPolicy = corev1.DNSPolicy(dnsPolicy)
		pod.Spec.DNSConfig = &dnsConfig
	}

	// Issue #434: pod-level activeDeadlineSeconds backstop for wedged
	// sandboxes. With RestartPolicy: Never, deadline expiry (reason
	// DeadlineExceeded) leaves the pod Failed, so the hub surfaces the session
	// as failed/closed instead of Running forever. 0 leaves the field unset.
	if cfg.ActiveDeadlineSeconds > 0 {
		activeDeadline := int64(cfg.ActiveDeadlineSeconds)
		pod.Spec.ActiveDeadlineSeconds = &activeDeadline
	}

	return pod
}

// SumPodRequests totals the Requests (cpu / memory / ephemeral-storage) across
// every container of a sandbox pod: the agent container plus restartable-init
// sidecars (envoy, decision-point, github-auth per buildEnvoySidecars and the
// github-auth sidecar), which cgroup telemetry never sees. The hub stamps the
// result on sessions.Metadata.PodRequests for reservation-based compute
// costing (issue #913).
func SumPodRequests(pod *corev1.Pod) sessions.PodRequests {
	var total sessions.PodRequests
	add := func(reqs corev1.ResourceList) {
		if q, ok := reqs[corev1.ResourceCPU]; ok {
			total.CPUMillis += q.MilliValue()
		}
		if q, ok := reqs[corev1.ResourceMemory]; ok {
			total.MemBytes += q.Value()
		}
		if q, ok := reqs[corev1.ResourceEphemeralStorage]; ok {
			total.EphemeralBytes += q.Value()
		}
	}
	for _, c := range pod.Spec.Containers {
		add(c.Resources.Requests)
	}
	for _, c := range pod.Spec.InitContainers {
		add(c.Resources.Requests)
	}
	return total
}

func boolPtr(b bool) *bool { return &b }

func sandboxResources(kind sessions.Kind, toolchain, size string) corev1.ResourceRequirements {
	s := strings.ToLower(strings.TrimSpace(size))
	if s == "" {
		if kind == sessions.KindAnalyst || kind == sessions.KindPlanner {
			s = sessions.SizeSmall
		} else {
			switch NormalizeToolchain(toolchain) {
			case "golang", "rust", "java17", "java21":
				s = sessions.SizeMedium
			default:
				s = sessions.SizeSmall
			}
		}
	}
	var cpu, mem, disk string
	switch s {
	case sessions.SizeLarge:
		// 8Gi + 1Gi envoy + 1Gi github-auth = 10Gi, within GKE Autopilot's
		// 10Gi pod ephemeral-storage maximum.
		cpu, mem, disk = "4000m", "8Gi", "8Gi"
	case sessions.SizeMedium:
		cpu, mem, disk = "2000m", "4Gi", "8Gi"
	default:
		cpu, mem, disk = "1000m", "2Gi", "4Gi"
	}
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:              resource.MustParse(cpu),
			corev1.ResourceMemory:           resource.MustParse(mem),
			corev1.ResourceEphemeralStorage: resource.MustParse(disk),
		},
	}
}

func urlHost(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(u.Hostname()))
}

// buildEnvoySidecars renders the envoy-backend native sidecars from the
// shared pkg/egresswire builders (issue #393). Dynamic mode renders the
// decision-point-first pair (decision-point, then envoy): both are init
// Containers with restartPolicy: Always, the decision-point's startupProbe
// gates envoy's start, and the mount-discipline invariants (proctor
// credentials only in decision-point, gate volumes only in envoy, ext_proc
// UDS dir writable in decision-point / read-only in envoy) are enforced
// there; the --proctor-ca/--proctor-token pair and the
// EGRESS_NAMESPACE/EGRESS_SERVICE_ACCOUNT/EGRESS_INSTANCE_ID downward-API env
// come from the shared contract unchanged. Static mode (issue #415) renders
// ONLY the envoy sidecar: no ext_proc, no decision-point container, no
// UDS socket mount (the ExtProcTCP-shaped no-UDS mount shape
// github-agent-runner's static buildEnvoySidecar uses).
func buildEnvoySidecars(cfg PodConfig, credProxyActive bool) []corev1.Container {
	var containers []corev1.Container
	if cfg.DynamicGrants {
		opts := cfg.envoySidecarOptions()
		containers = []corev1.Container{
			egresswire.DecisionPointContainer(opts),
			egresswire.EnvoyContainer(opts),
		}
	} else {
		containers = []corev1.Container{
			egresswire.EnvoyContainer(cfg.staticEnvoySidecarOptions()),
		}
	}
	// EGR-14a (issues #406 / #407): the egress-creds volume mounts read-only in
	// envoy ONLY (never into decision-point, github-auth, or agent).
	if credProxyActive {
		for i := range containers {
			if containers[i].Name == "envoy" {
				containers[i].VolumeMounts = append(containers[i].VolumeMounts, credentialVolumeMount())
			}
		}
	}
	return containers
}

// staticEnvoySidecarVolumes returns the static-mode envoy volume set
// (issue #415): the envoy-shaped subset of pkg/egresswire.SidecarVolumes —
// the envoy-bootstrap ConfigMap plus the egress-gate-token / egress-gate-ca
// volumes when gating (mirroring github-agent-runner's
// sidecarVolumesForRender). No server-options, no ext_proc UDS emptyDir,
// no kube-api-token / proctor-ca / proctor-token: static mode has no
// decision-point and no proctor.
func staticEnvoySidecarVolumes(cfg PodConfig) []corev1.Volume {
	cfg = cfg.WithDefaults()
	keep := map[string]struct{}{egresswire.VolumeNameEnvoyBootstrap: {}}
	if cfg.egressGateOptions().Enabled() {
		keep[egresswire.VolumeNameEgressGateToken] = struct{}{}
		keep[egresswire.VolumeNameEgressGateCA] = struct{}{}
	}
	var out []corev1.Volume
	for _, v := range egresswire.SidecarVolumes(cfg.staticEnvoySidecarOptions()) {
		if _, ok := keep[v.Name]; ok {
			out = append(out, v)
		}
	}
	return out
}

// envoySidecarVolumes returns the decision-point + envoy shared volume set
// (pkg/egresswire.SidecarVolumes) with the repo-specific proctor token
// audience applied: the shared builder projects the default audience, so a
// non-default EgressProctorTokenAudience (issue #368 release-prefixing)
// overrides it on the proctor-token volume's projected source.
func envoySidecarVolumes(cfg PodConfig) []corev1.Volume {
	cfg = cfg.WithDefaults()
	volumes := egresswire.SidecarVolumes(cfg.envoySidecarOptions())
	audience := cfg.EgressProctorTokenAudience
	if audience == egresswire.DefaultProctorTokenAudience {
		return volumes
	}
	for i := range volumes {
		v := &volumes[i]
		if v.Name != egresswire.VolumeNameProctorToken || v.Projected == nil {
			continue
		}
		for j := range v.Projected.Sources {
			if sat := v.Projected.Sources[j].ServiceAccountToken; sat != nil {
				sat.Audience = audience
			}
		}
	}
	return volumes
}
