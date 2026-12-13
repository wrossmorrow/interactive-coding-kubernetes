// EGR-14a (issues #406 / #407): none of the bearers a sandbox needs ride the
// `agent` container on the envoy backend. The render routes every credentialed
// endpoint — the AI gateway, the session-hub session-sink (archive ingest),
// and the analyst archive endpoint — through the in-pod Envoy
// credential-injection reverse proxy (pkg/egresswire v0.5.1): a loopback
// 127.0.0.1:10001 credential_proxy listener with one per-endpoint
// envoy.filters.http.credential_injector hop over filesystem SDS, a projected
// `egress-creds` volume mounted ONLY in envoy (same-directory token +
// per-endpoint sds-<slug>.yaml rotation invariant, EGR-01), and the consumer
// env URL rewritten to the loopback prefix while the bearer env is dropped
// from the agent env. Endpoints render only when their source is configured
// (gateway Secret / non-empty spec.HubURL); with no
// endpoint at all the injection is a strict no-op: the bootstrap stays
// byte-identical and the tokens keep their legacy env projection (the squid
// backend never injects at all).
//
// Issue #413: the resolved endpoint set — and therefore the shared
// sandbox-envoy-bootstrap ConfigMap rendered from it — is spec-independent:
// the analyst hop/SDS render for EVERY envoy pod (never session-kind
// gated), and the hub-side endpoints carry stable per-deployment SDS secret
// names (hubCredentialSDSName) instead of the per-session Secret name, so
// concurrent analyst + interactive sessions never rewrite the shared CM.
// The per-session bearer Secret is sourced at projection time in
// credentialVolume (per-pod), never inside the shared CM content.
package k8s

import (
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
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
	// sessionSinkCredentialSlug / sessionSinkCredentialPrefix name the
	// session-hub archive-ingest endpoint (issue #407): pi-sessiond's
	// SESSION_HUB_URL uploads hop through here so SESSION_HUB_TOKEN never
	// rides the agent container.
	sessionSinkCredentialSlug   = "session-sink"
	sessionSinkCredentialPrefix = "/session-sink"
	// analystCredentialSlug / analystCredentialPrefix name the analyst
	// archive-read endpoint (issue #407). Since issue #413 the endpoint
	// renders for EVERY envoy pod (not just analyst sessions) so the shared
	// bootstrap ConfigMap never changes shape with the session kind; the
	// hop is simply unused by sessions that never dial /analyst.
	analystCredentialSlug   = "analyst"
	analystCredentialPrefix = "/analyst"

	// Per-session Secret keys of the token Secret (render.go BuildTokenSecret):
	// the hub-scoped session token injected on the /session-sink hop, the
	// separate daemon-RPC bearer (PI_SESSIOND_TOKEN), and the read-only
	// analyst token injected on the /analyst hop.
	sessionTokenSecretKey = "token"
	rpcTokenSecretKey     = "rpc-token"
	analystTokenSecretKey = "analyst-token"
)

// parseCredentialEndpoint parses raw into the egresswire credential-proxy
// endpoint descriptor for one bearer:
//
//   - BasePath is the URL path with a bare "/" normalized to "" (the proxy
//     prefix is inserted BEFORE it and it must be preserved byte-exactly:
//     no dropped /v1, no double-slash);
//   - HostRewrite is the original u.Host spelling (restored as the upstream
//     :authority after the proxy prefix is stripped);
//   - Address/Port/UseTLS are the parsed upstream dial target (scheme-default
//     port when unspecified);
//   - TokenFile is slug + "-" + secretKey sanitized into a safe projected
//     filename: every endpoint shares the one egress-creds projected volume,
//     and the apiserver rejects projected volumes with duplicate paths
//     (validateProjectionSources), so the slug namespacing keeps the default
//     gateway key ("token") distinct from the session-sink key ("token")
//     (gateway-token / session-sink-token / analyst-analyst-token). The SDS
//     DiscoveryResponse references it by the same name in the same directory.
func parseCredentialEndpoint(slug, prefix, raw, secretName, secretKey, label string) (egresswire.CredentialProxyEndpoint, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Hostname() == "" {
		return egresswire.CredentialProxyEndpoint{}, fmt.Errorf("%s endpoint %q is empty or unparseable (credential proxy needs a usable http(s):// endpoint)", label, raw)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return egresswire.CredentialProxyEndpoint{}, fmt.Errorf("%s endpoint %q has unsupported scheme %q (want http or https)", label, raw, u.Scheme)
	}
	if u.User != nil {
		return egresswire.CredentialProxyEndpoint{}, fmt.Errorf("%s endpoint %q carries userinfo (the credential proxy injects the Secret bearer; any user:password would be silently dropped)", label, raw)
	}
	port := 80
	if u.Scheme == "https" {
		port = 443
	}
	if p := u.Port(); p != "" {
		n, cerr := strconv.Atoi(p)
		if cerr != nil || n < 1 || n > 65535 {
			return egresswire.CredentialProxyEndpoint{}, fmt.Errorf("%s endpoint %q has invalid port %q", label, raw, p)
		}
		port = n
	}
	base := u.Path
	if base == "/" {
		base = ""
	}
	return egresswire.CredentialProxyEndpoint{
		Slug:        slug,
		Prefix:      prefix,
		BasePath:    base,
		HostRewrite: u.Host,
		TokenFile:   credentialTokenFile(slug + "-" + secretKey),
		SecretName:  strings.TrimSpace(secretName),
		Address:     u.Hostname(),
		Port:        port,
		UseTLS:      u.Scheme == "https",
	}, nil
}

// gatewayCredentialEndpoint parses cfg.GatewayEndpoint into the egresswire
// credential-proxy endpoint descriptor for the gateway bearer.
func gatewayCredentialEndpoint(cfg PodConfig) (egresswire.CredentialProxyEndpoint, error) {
	return parseCredentialEndpoint(gatewayCredentialSlug, gatewayCredentialPrefix, cfg.GatewayEndpoint, cfg.GatewaySecretName, cfg.GatewaySecretKey, "gateway")
}

// hubCredentialSDSName returns the Envoy-side SDS secret name for a hub-side
// credential endpoint (issue #413): a stable, per-deployment label derived
// from the endpoint slug, deliberately NOT the per-session Kubernetes Secret
// name. The SDS DiscoveryResponse name only has to match the credential_injector
// lookup in the bootstrap — the actual bearer bytes ride the projected token
// file (gateway-... / session-sink-token / analyst-analyst-token), whose
// contents come from the per-session Secret at volume-projection time
// (credentialProjectionSecretName). Keeping this spec-independent is what lets
// the shared sandbox-envoy-bootstrap ConfigMap survive concurrent sessions
// of different kinds and session IDs without a per-spawn rewrite.
func hubCredentialSDSName(slug string) string {
	return "sandbox-" + slug + "-token"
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

// credentialProxyEndpoints resolves the full credentialed endpoint set for
// this pod (EGR-14a, issues #406 / #407):
//
//   - the gateway endpoint when the envoy backend carries a gateway Secret;
//   - the session-sink endpoint (archive ingest) whenever the sandbox has a
//     usable spec.HubURL — pi-sessiond uploads hop through the proxy and
//     SESSION_HUB_TOKEN stays out of the agent container;
//   - the analyst endpoint, sourced from the same per-session Secret's
//     analyst-token key.
//
// The resolved set is spec-independent apart from spec.HubURL (the hub's own
// advertised URL, constant across a deployment's sessions): the analyst
// endpoint renders for every session kind and the hub endpoints carry stable
// SDS secret names, so the shared bootstrap ConfigMap never mutates between
// spawns (issue #413). The squid backend never resolves any endpoint (legacy
// token-env behavior), and an empty spec.HubURL renders no hub-side endpoint
// (there is no store to upload to anyway).
func (c PodConfig) credentialProxyEndpoints(spec hub.SpawnSpec) ([]egresswire.CredentialProxyEndpoint, error) {
	c = c.WithDefaults()
	if c.EgressBackend != EgressBackendEnvoy {
		return nil, nil
	}
	var eps []egresswire.CredentialProxyEndpoint
	if strings.TrimSpace(c.GatewaySecretName) != "" {
		ep, err := gatewayCredentialEndpoint(c)
		if err != nil {
			return nil, err
		}
		eps = append(eps, ep)
	}
	hubURL := strings.TrimSpace(spec.HubURL)
	if hubURL == "" {
		return eps, nil
	}
	sink, err := parseCredentialEndpoint(sessionSinkCredentialSlug, sessionSinkCredentialPrefix, hubURL, hubCredentialSDSName(sessionSinkCredentialSlug), sessionTokenSecretKey, "session-hub")
	if err != nil {
		return nil, err
	}
	if err := c.validateHubEndpointReachable(sink, spec.HubURL); err != nil {
		return nil, err
	}
	eps = append(eps, sink)
	// The analyst endpoint renders for EVERY envoy pod (issue #413): a
	// session-kind gate here would flip the shared bootstrap ConfigMap back
	// and forth between shapes on every interactive spawn, deleting
	// sds-analyst.yaml from running analyst pods' projection. An
	// interactive pod's /analyst hop is harmless: its Secret carries no
	// analyst-token, the hop is never dialed, and an unauthenticated /analyst
	// request is rejected by the hub's authz anyway.
	analyst, err := parseCredentialEndpoint(analystCredentialSlug, analystCredentialPrefix, hubURL, hubCredentialSDSName(analystCredentialSlug), analystTokenSecretKey, "session-hub analyst")
	if err != nil {
		return nil, err
	}
	eps = append(eps, analyst)
	return eps, nil
}

// credentialProxyOptions returns the egresswire credential-proxy options for
// this PodConfig + spawn spec: the resolved endpoint set (strict no-op —
// InjectCredentialProxy returns the payload byte-identical — when empty).
func (c PodConfig) credentialProxyOptions(spec hub.SpawnSpec) (egresswire.CredentialProxyOptions, error) {
	eps, err := c.credentialProxyEndpoints(spec)
	if err != nil {
		return egresswire.CredentialProxyOptions{}, err
	}
	return egresswire.CredentialProxyOptions{Endpoints: eps}, nil
}

// credentialProxyEndpointsOrLegacy mirrors credentialProxyEndpoints for the
// non-erroring BuildSandboxPod path. Validate rejects unparseable gateway
// endpoints when the Secret is set and Spawn fails closed on an unreachable
// hub URL (BuildEnvoyBootstrapConfigMap surfaces the error before any pod is
// created), so a parse failure here only degrades to the legacy env-token
// behavior rather than rendering a broken pod.
func (c PodConfig) credentialProxyEndpointsOrLegacy(spec hub.SpawnSpec) ([]egresswire.CredentialProxyEndpoint, bool) {
	eps, err := c.credentialProxyEndpoints(spec)
	if err != nil {
		return nil, false
	}
	return eps, len(eps) > 0
}

// credentialProxyURL rewrites a credentialed endpoint URL to its loopback
// credential-proxy URL: http://127.0.0.1:10001<prefix><basePath> — the
// original base path preserved verbatim (e.g. the default
// http://agent-router.ai-gateway.svc.cluster.local:8080/v1 becomes
// http://127.0.0.1:10001/gateway/v1), so client-suffixed paths like
// /chat/completions keep the /v1 segment and never double-slash.
func credentialProxyURL(ep egresswire.CredentialProxyEndpoint) string {
	return egresswire.CredentialProxyBaseURL + ep.Prefix + ep.BasePath
}

// credentialEndpointBySlug returns the endpoint with the given slug.
func credentialEndpointBySlug(eps []egresswire.CredentialProxyEndpoint, slug string) (egresswire.CredentialProxyEndpoint, bool) {
	for _, ep := range eps {
		if ep.Slug == slug {
			return ep, true
		}
	}
	return egresswire.CredentialProxyEndpoint{}, false
}

// credentialSecretKeyForSlug maps an endpoint slug to the Secret key its
// bearer rides from: the gateway Secret key for the gateway, the per-session
// Secret's token / analyst-token keys for the hub endpoints.
func credentialSecretKeyForSlug(cfg PodConfig, slug string) string {
	switch slug {
	case gatewayCredentialSlug:
		return cfg.GatewaySecretKey
	case sessionSinkCredentialSlug:
		return sessionTokenSecretKey
	case analystCredentialSlug:
		return analystTokenSecretKey
	}
	return ""
}

// credentialProjectionSecretName returns the Kubernetes Secret a credentialed
// endpoint's bearer is projected from: the gateway Secret for the gateway
// endpoint, the per-session token Secret for the hub-side endpoints (issue
// #413: the endpoint's SDS secret name is a stable per-deployment label —
// hubCredentialSDSName — while the per-session Secret name stays out of the
// shared ConfigMap and is resolved here, per pod).
func credentialProjectionSecretName(spec hub.SpawnSpec, ep egresswire.CredentialProxyEndpoint) string {
	switch ep.Slug {
	case sessionSinkCredentialSlug, analystCredentialSlug:
		return TokenSecretName(spec.SessionID)
	}
	return ep.SecretName
}

// credentialVolume renders the one projected volume the credentialed bearers
// ride into envoy (uid 101, never into agent/decision-point/github-auth):
// one Secret projection per distinct bearer Secret (each endpoint's key as a
// file source) plus the per-endpoint credential-SDS DiscoveryResponses from
// the bootstrap ConfigMap, all in one directory
// (egresswire.DefaultCredentialSDSDir) so kubelet's symlink swap and Envoy's
// watched_directory SDS reload stay in lockstep — the same-directory rotation
// invariant of the EGR-01 egress-gate-token volume.
//
// The Secret projection resolves each endpoint's bearer Secret per session
// (credentialProjectionSecretName); the analyst token item is projected only
// for analyst sessions because BuildTokenSecret stores the analyst-token key
// only there — the projection stays non-optional (fail-closed on a missing
// bearer key) instead of wedging interactive pods on a key their Secret never
// carries. The shared sds-analyst.yaml document still projects for every pod
// (it lives in the spec-independent shared ConfigMap); an unresolved analyst
// credential is harmless for sessions that never dial /analyst.
func credentialVolume(cfg PodConfig, spec hub.SpawnSpec, eps []egresswire.CredentialProxyEndpoint) corev1.Volume {
	// v0.5.1 (upstream #347): one one-resource DiscoveryResponse per endpoint
	// keyed by sds-<slug>.yaml instead of the shared multi-resource sds.yaml.
	// Files land world-readable (kubelet's default Secret-projection mode):
	// envoy runs as uid 101, which is neither the projected file owner's UID
	// nor the pod fsGroup, so read must not depend on owner/group bits.
	sources := make([]corev1.VolumeProjection, 0, len(eps)+1)
	// Group the token file sources per Secret (session-sink + analyst share
	// the per-session token Secret; the gateway Secret stands alone).
	var secretNames []string
	byName := map[string]*corev1.SecretProjection{}
	var sdsItems []corev1.KeyToPath
	for _, ep := range eps {
		key := credentialSecretKeyForSlug(cfg, ep.Slug)
		if key == "" {
			continue
		}
		sdsFile := egresswire.CredentialSDSFileForSlug(ep.Slug)
		sdsItems = append(sdsItems, corev1.KeyToPath{Key: sdsFile, Path: sdsFile})
		if ep.Slug == analystCredentialSlug && spec.SessionKind != sessions.KindAnalyst {
			// Interactive/planner sessions' Secrets carry no analyst-token
			// key (issue #413): project the shared SDS document but skip the
			// bearer file so the non-optional projection never fails.
			continue
		}
		secretName := credentialProjectionSecretName(spec, ep)
		sp, ok := byName[secretName]
		if !ok {
			sp = &corev1.SecretProjection{LocalObjectReference: corev1.LocalObjectReference{Name: secretName}}
			byName[secretName] = sp
			secretNames = append(secretNames, secretName)
		}
		sp.Items = append(sp.Items, corev1.KeyToPath{Key: key, Path: ep.TokenFile})
	}
	for _, name := range secretNames {
		sources = append(sources, corev1.VolumeProjection{Secret: byName[name]})
	}
	if len(sdsItems) > 0 {
		sources = append(sources, corev1.VolumeProjection{
			ConfigMap: &corev1.ConfigMapProjection{
				LocalObjectReference: corev1.LocalObjectReference{Name: cfg.EnvoyBootstrapConfigMapName},
				Items:                sdsItems,
			},
		})
	}
	return corev1.Volume{
		Name: credentialVolumeName,
		VolumeSource: corev1.VolumeSource{
			Projected: &corev1.ProjectedVolumeSource{Sources: sources},
		},
	}
}

// credentialVolumeMount is the read-only envoy-only mount of the projected
// egress-creds volume.
func credentialVolumeMount() corev1.VolumeMount {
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

// hubEndpointGatedReachable reports whether the credential-proxy upstream
// dial to a hub-side endpoint host has a NetworkPolicy egress path when EGR-01
// gating is enabled. The rendered sandbox policy (BuildSandboxNetworkPolicy)
// carries a dedicated hub egress rule to session-hub pods on the hub URL's
// port (plus the EGR-01 gate tunnel), so the guard accepts:
//
//   - loopback IP literals — traffic never leaves the pod netns;
//   - cluster-service DNS names (<svc>.<ns>.svc[.cluster.local]) — resolvable
//     through the cluster resolver the policy's DNS rules admit, and the hub
//     pod-selector rule (not a namespace/port restriction) covers any
//     in-cluster service on the hub URL's port.
//
// Gated egress carries only raw CONNECT tunnels: it cannot carry the
// credential proxy's per-request Authorization injection, so anything else
// (external DNS name, raw non-loopback IP) must fail closed at endpoint
// resolution rather than render a dial that blackholes.
func hubEndpointGatedReachable(host string) bool {
	host = strings.TrimSpace(host)
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	h := strings.ToLower(strings.TrimSuffix(host, "."))
	parts := strings.Split(h, ".")
	if len(parts) < 3 || len(parts) > 5 || parts[2] != "svc" {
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

// validateHubEndpointReachable applies the EGR-01 fail-closed guard to a
// hub-side credentialed endpoint: with the egress gate enabled, the hub URL
// host must be loopback or cluster-service DNS (the shapes the rendered
// NetworkPolicy's DNS + hub rules actually route). Ungated renders impose no
// host constraint.
func (c PodConfig) validateHubEndpointReachable(ep egresswire.CredentialProxyEndpoint, rawURL string) error {
	if !c.egressGateOptions().Enabled() {
		return nil
	}
	if hubEndpointGatedReachable(ep.Address) {
		return nil
	}
	return fmt.Errorf("egress gate (EGR-01) is enabled but session-hub URL %q is not reachable through the sandbox NetworkPolicy: the credential proxy injects a per-request Authorization header that gated CONNECT tunnels cannot carry, so the hub URL must be a loopback address or cluster-service DNS (<svc>.<namespace>.svc[.cluster.local]); disable gating or point --hub-url at a cluster-internal address", rawURL)
}
