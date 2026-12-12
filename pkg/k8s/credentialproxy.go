// EGR-14a (issue #406): the gateway bearer token (sandbox.gatewaySecretName)
// never rides the `agent` container on the envoy backend. Instead the render
// routes the gateway through the in-pod Envoy credential-injection reverse
// proxy (pkg/egresswire v0.5.1): a loopback 127.0.0.1:10001 credential_proxy
// listener with a per-endpoint envoy.filters.http.credential_injector hop
// over filesystem SDS, a projected `egress-creds` volume mounted ONLY in
// envoy (same-directory token + per-endpoint sds-<slug>.yaml rotation
// invariant, EGR-01), and
// AGENT_GATEWAY_URL rewritten to the loopback proxy while AGENT_GATEWAY_TOKEN
// is dropped from the agent env. With no gateway secret the injection is a
// strict no-op: the bootstrap stays byte-identical and the token keeps its
// legacy env projection (the squid backend never injects at all).
package k8s

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
)

const (
	// credentialVolumeName is the projected volume carrying the gateway
	// bearer token file + the per-endpoint credential-SDS DiscoveryResponse
	// (sds-<slug>.yaml), mounted
	// read-only in the envoy container ONLY (never into agent, decision-point,
	// or github-auth).
	credentialVolumeName = "egress-creds"
	// gatewayCredentialSlug / gatewayCredentialPrefix name the gateway
	// endpoint for the Envoy listener/cluster/hop names and the loopback
	// route prefix (same spelling as the github-agent-runner render policy).
	gatewayCredentialSlug   = "gateway"
	gatewayCredentialPrefix = "/gateway"
)

// gatewayCredentialEndpoint parses cfg.GatewayEndpoint into the egresswire
// credential-proxy endpoint descriptor for the gateway bearer:
//
//   - BasePath is the URL path with a bare "/" normalized to "" (the proxy
//     prefix is inserted BEFORE it and it must be preserved byte-exactly:
//     no dropped /v1, no double-slash);
//   - HostRewrite is the original u.Host spelling (restored as the upstream
//     :authority after the proxy prefix is stripped);
//   - Address/Port/UseTLS are the parsed upstream dial target (scheme-default
//     port when unspecified);
//   - TokenFile is cfg.GatewaySecretKey sanitized into a safe projected
//     filename (the SDS DiscoveryResponse references it by the same name in
//     the same directory).
func gatewayCredentialEndpoint(cfg PodConfig) (egresswire.CredentialProxyEndpoint, error) {
	raw := strings.TrimSpace(cfg.GatewayEndpoint)
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return egresswire.CredentialProxyEndpoint{}, fmt.Errorf("gateway endpoint %q is empty or unparseable (credential proxy needs a usable http(s):// endpoint)", raw)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return egresswire.CredentialProxyEndpoint{}, fmt.Errorf("gateway endpoint %q has unsupported scheme %q (want http or https)", raw, u.Scheme)
	}
	if u.User != nil {
		return egresswire.CredentialProxyEndpoint{}, fmt.Errorf("gateway endpoint %q carries userinfo (the credential proxy injects the Secret bearer; any user:password would be silently dropped)", raw)
	}
	port := 80
	if u.Scheme == "https" {
		port = 443
	}
	if p := u.Port(); p != "" {
		n, cerr := strconv.Atoi(p)
		if cerr != nil || n < 1 || n > 65535 {
			return egresswire.CredentialProxyEndpoint{}, fmt.Errorf("gateway endpoint %q has invalid port %q", raw, p)
		}
		port = n
	}
	base := u.Path
	if base == "/" {
		base = ""
	}
	return egresswire.CredentialProxyEndpoint{
		Slug:        gatewayCredentialSlug,
		Prefix:      gatewayCredentialPrefix,
		BasePath:    base,
		HostRewrite: u.Host,
		TokenFile:   credentialTokenFile(cfg.GatewaySecretKey),
		SecretName:  strings.TrimSpace(cfg.GatewaySecretName),
		Address:     u.Hostname(),
		Port:        port,
		UseTLS:      u.Scheme == "https",
	}, nil
}

// credentialTokenFile sanitizes the gateway Secret key into a projected
// filename: lowercase, non [a-z0-9._-] characters folded to '-', leading dots
// (kubelet-reserved ".." prefixes) trimmed, empty result falling back to
// "token".
func credentialTokenFile(key string) string {
	k := strings.ToLower(strings.TrimSpace(key))
	if k == "" {
		k = "token"
	}
	var b strings.Builder
	for _, r := range k {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteRune('-')
		}
	}
	out := strings.TrimLeft(b.String(), ".")
	if out == "" {
		return "token"
	}
	return out
}

// credentialProxyOptions returns the egresswire credential-proxy options for
// this PodConfig: exactly one gateway endpoint when the envoy backend carries
// a gateway Secret (EGR-14a active); the zero value (strict no-op:
// InjectCredentialProxy returns the payload byte-identical) otherwise. The
// squid backend never injects — its bearer-token posture is unchanged.
func (c PodConfig) credentialProxyOptions() (egresswire.CredentialProxyOptions, error) {
	c = c.WithDefaults()
	if c.EgressBackend != EgressBackendEnvoy || strings.TrimSpace(c.GatewaySecretName) == "" {
		return egresswire.CredentialProxyOptions{}, nil
	}
	ep, err := gatewayCredentialEndpoint(c)
	if err != nil {
		return egresswire.CredentialProxyOptions{}, err
	}
	return egresswire.CredentialProxyOptions{
		Endpoints: []egresswire.CredentialProxyEndpoint{ep},
	}, nil
}

// credentialProxyActive reports the gateway credential-proxy endpoint for
// this (already defaulted) PodConfig, mirroring credentialProxyOptions for
// the non-erroring BuildSandboxPod path. Validate rejects unparseable gateway
// endpoints when the Secret is set, so a parse failure here only degrades to
// the legacy env-token behavior rather than rendering a broken pod.
func (c PodConfig) credentialProxyActive() (egresswire.CredentialProxyEndpoint, bool) {
	if c.EgressBackend != EgressBackendEnvoy || strings.TrimSpace(c.GatewaySecretName) == "" {
		return egresswire.CredentialProxyEndpoint{}, false
	}
	ep, err := gatewayCredentialEndpoint(c)
	if err != nil {
		return egresswire.CredentialProxyEndpoint{}, false
	}
	return ep, true
}

// gatewayCredentialURL rewrites a credentialed gateway URL to its loopback
// credential-proxy URL: http://127.0.0.1:10001/gateway<basePath> — the
// original base path preserved verbatim (e.g. the default
// http://agent-router.ai-gateway.svc.cluster.local:8080/v1 becomes
// http://127.0.0.1:10001/gateway/v1), so client-suffixed paths like
// /chat/completions keep the /v1 segment and never double-slash.
func gatewayCredentialURL(ep egresswire.CredentialProxyEndpoint) string {
	return egresswire.CredentialProxyBaseURL + ep.Prefix + ep.BasePath
}

// gatewayCredentialVolume renders the one projected volume the gateway bearer
// rides into envoy (uid 101, never into agent/decision-point/github-auth):
// the gateway Secret key as a file source plus the credential-SDS
// DiscoveryResponse from the bootstrap ConfigMap, all in one directory
// (egresswire.DefaultCredentialSDSDir) so kubelet's symlink swap and Envoy's
// watched_directory SDS reload stay in lockstep — the same-directory rotation
// invariant of the EGR-01 egress-gate-token volume.
func gatewayCredentialVolume(cfg PodConfig) corev1.Volume {
	// v0.5.1 (upstream #347): one one-resource DiscoveryResponse per endpoint
	// keyed by sds-<slug>.yaml instead of the shared multi-resource sds.yaml.
	sdsFile := egresswire.CredentialSDSFileForSlug(gatewayCredentialSlug)
	// Files land world-readable (kubelet's default Secret-projection mode):
	// envoy runs as uid 101, which is neither the projected file owner's UID
	// nor the pod fsGroup, so read must not depend on owner/group bits.
	return corev1.Volume{
		Name: credentialVolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{
					{
						Secret: &corev1.SecretProjection{
							LocalObjectReference: corev1.LocalObjectReference{Name: strings.TrimSpace(cfg.GatewaySecretName)},
							Items:                []corev1.KeyToPath{{Key: cfg.GatewaySecretKey, Path: credentialTokenFile(cfg.GatewaySecretKey)}},
						},
					},
					{
						ConfigMap: &corev1.ConfigMapProjection{
							LocalObjectReference: corev1.LocalObjectReference{Name: cfg.EnvoyBootstrapConfigMapName},
							Items: []corev1.KeyToPath{{
								Key:  sdsFile,
								Path: sdsFile,
							}},
						},
					},
				},
			},
		},
	}
}

// gatewayCredentialVolumeMount is the read-only envoy-only mount of the
// projected egress-creds volume.
func gatewayCredentialVolumeMount() corev1.VolumeMount {
	return corev1.VolumeMount{
		Name:      credentialVolumeName,
		MountPath: egresswire.DefaultCredentialSDSDir,
		ReadOnly:  true,
	}
}

// gatewayPolicyEgressPort is the only non-loopback in-cluster egress port
// the rendered sandbox NetworkPolicy carries (the AIGatewayNamespace rule),
// and is what a gateway endpoint must target to survive EGR-01 gating.
const gatewayPolicyEgressPort = 8080

// credentialProxyGatedReachable reports whether the credential-proxy upstream
// dial to gatewayHost:gatewayPort has a NetworkPolicy egress path when EGR-01
// gating is enabled. The rendered sandbox policy (BuildSandboxNetworkPolicy)
// carries exactly two in-cluster egress paths besides loopback: tcp/8080 to
// services in gatewayNamespace, so the guard accepts only what the policy
// permits:
//
//   - loopback IP literals — traffic never leaves the pod netns, so the
//     NetworkPolicy never applies to it;
//   - <svc>.<gatewayNamespace>.svc[.cluster.local] on tcp/8080 — the only
//     namespace/port rule the policy carries for gateway traffic.
//
// Gated egress carries only raw CONNECT tunnels: it cannot carry the
// credential proxy's per-request Authorization injection, so anything else
// (external DNS name, other namespace, other port, private/RFC1918 VIP,
// single-label name) must fail closed at Validate rather than render a dial
// that blackholes until the upstream connect timeout.
func credentialProxyGatedReachable(gatewayHost string, gatewayPort int, gatewayNamespace string) bool {
	if ip := net.ParseIP(gatewayHost); ip != nil {
		return ip.IsLoopback()
	}
	if gatewayPort != gatewayPolicyEgressPort {
		return false
	}
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(gatewayHost), "."))
	parts := strings.Split(h, ".")
	if len(parts) < 3 || len(parts) > 5 || parts[2] != "svc" || parts[1] != strings.ToLower(strings.TrimSpace(gatewayNamespace)) {
		return false
	}
	if len(parts) > 3 && strings.Join(parts[3:], ".") != "cluster.local" {
		return false
	}
	for _, p := range parts {
		if p == "" {
			return false
		}
	}
	return true
}

// validateGatewayEgress applies the EGR-14a fail-closed guards to the envoy
// backend: a configured gateway Secret needs a parseable http(s) gateway
// endpoint (the bearer would otherwise be silently dropped from both the
// env and the proxy), and with EGR-01 gating enabled the gateway target must
// match what the rendered NetworkPolicy actually permits: loopback, or a
// service in the gateway namespace on tcp/8080.
func validateGatewayEgress(cfg PodConfig) error {
	// Check the effective config: an unset GatewayEndpoint is the shared
	// cluster-service default (a raw PodConfig reaching Validate without
	// WithDefaults must not fail the gating guard on the empty string).
	cfg = cfg.WithDefaults()
	gate := cfg.egressGateOptions()
	if strings.TrimSpace(cfg.GatewaySecretName) != "" {
		if _, err := gatewayCredentialEndpoint(cfg); err != nil {
			return fmt.Errorf("invalid gateway configuration: %w", err)
		}
	}
	if gate.Enabled() {
		// Resolve the effective upstream target (host + scheme-default
		// port) so the port is checked, not just the hostname shape.
		ep, err := gatewayCredentialEndpoint(cfg)
		if err != nil {
			return fmt.Errorf("invalid gateway endpoint %q: cannot verify gateway reachability with egress gating enabled", cfg.GatewayEndpoint)
		}
		if !credentialProxyGatedReachable(ep.Address, ep.Port, cfg.AIGatewayNamespace) {
			return fmt.Errorf("egress gate (EGR-01) is enabled but gateway endpoint %q is not reachable through the sandbox NetworkPolicy: the policy permits only loopback or <svc>.%s.svc[.cluster.local]:%d (gated egress carries only raw CONNECT tunnels and cannot carry the credential proxy's per-request Authorization injection); point the gateway at that namespace on port %d, a loopback address, or disable gating", cfg.GatewayEndpoint, cfg.AIGatewayNamespace, gatewayPolicyEgressPort, gatewayPolicyEgressPort)
		}
	}
	return nil
}
