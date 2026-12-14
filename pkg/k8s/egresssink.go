package k8s

// Opt-in Envoy ALS (AccessLogService) egress-sink streaming (issue #447).
//
// Upstream github-agent-runner wires this in pkg/render (its
// --egress-sink-address / --egress-sink-namespace flags); the pinned
// pkg/egresswire module (any published version through v0.7.0) ships no
// exported sink helpers — the upstream cluster/ALS-entry render and its
// unexported injection pass live in the CRD render pipeline, which this repo
// does not consume — so the bootstrap-side shapes below mirror upstream
// byte-for-byte (egress_sink STRICT_DNS h2c cluster + HttpGrpcAccessLogConfig
// entry appended ALONGSIDE the always-on stdout JSON access log) rather than
// inventing new Envoy config.
//
// Fail-open invariant: the sink is a pure telemetry stream. No volumes,
// secrets, or CRDs are involved, and the ALS cluster carries no transport
// security requirements — Envoy simply drops logs when the sink is
// unreachable and sandbox egress is never blocked by sink health.

import (
	"fmt"
	"net"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/yaml"

	"github.com/wrossmorrow/github-agent-runner/pkg/egresswire"
)

const (
	// DefaultEgressSinkNamespace is the fallback namespace hosting the
	// egress-sink ALS receiver, applied when EgressSinkNamespace is empty
	// and the sink address host is not a <svc>.<ns>.svc... cluster name
	// (mirrors upstream render.DefaultEgressSinkNamespace).
	DefaultEgressSinkNamespace = "egress-sink"

	// egressSinkClusterName is the Envoy cluster the ALS access_log entry
	// dials; egressSinkLogName is the ALS log_name the sink records carry
	// (both mirror the upstream pkg/render constants).
	egressSinkClusterName = "egress_sink"
	egressSinkLogName     = "agentrunner-egress-sink"
)

// egressSinkEnabled reports whether the opt-in ALS egress sink is configured
// (empty EgressSinkAddress = sink off; renders stay byte-identical).
func (c PodConfig) egressSinkEnabled() bool {
	return strings.TrimSpace(c.EgressSinkAddress) != ""
}

// parseEgressSinkTarget validates and splits the sink address into host and
// port, with the same fail-closed host:port shape upstream's
// parseEgressSinkTarget enforces (no default-port convention — the ALS port
// is required, exactly like the egress-gate address).
func parseEgressSinkTarget(address string) (host string, port int, err error) {
	addr := strings.TrimSpace(address)
	h, pStr, splitErr := net.SplitHostPort(addr)
	if splitErr != nil || strings.TrimSpace(h) == "" {
		return "", 0, fmt.Errorf("egress-sink address %q must be host:port", address)
	}
	p, convErr := strconv.Atoi(pStr)
	if convErr != nil || p <= 0 || p > 65535 {
		return "", 0, fmt.Errorf("egress-sink address %q has invalid port %q", address, pStr)
	}
	return strings.TrimSpace(h), p, nil
}

// egressSinkSelectorNamespace returns the namespace the NetworkPolicy sink
// rule selects: when the sink address host is a cluster service DNS name
// (<svc>.<ns>.svc...), its namespace component wins (so an address pointing
// at a sink deployed outside EgressSinkNamespace is still reachable),
// otherwise the configured EgressSinkNamespace applies, defaulted to
// DefaultEgressSinkNamespace. The derivation mirrors upstream's
// egressSinkSelectorNamespace, so the rule can never disagree with the
// rendered bootstrap about where the sink lives.
//
// PodConfig.Validate rejects non-cluster-scoped sink hosts at startup (a
// NetworkPolicy peer cannot select an external host by DNS, so such a sink
// would be a silently dead rule); the fallbacks below are defense-in-depth
// for direct calls and can never be reached by a validated config.
func (c PodConfig) egressSinkSelectorNamespace() string {
	if host, _, err := parseEgressSinkTarget(c.EgressSinkAddress); err == nil {
		if ns := egresswire.ClusterServiceNamespace(host); ns != "" {
			return ns
		}
	}
	if ns := strings.TrimSpace(c.EgressSinkNamespace); ns != "" {
		return ns
	}
	return DefaultEgressSinkNamespace
}

// egressSinkCluster returns the STRICT_DNS egress_sink cluster: h2c
// (explicit_http_config.http2_protocol_options, NO transport_socket) per the
// gRPC ALS contract, load-balanced to the sink address — the same shape
// upstream renders.
func egressSinkCluster(host string, port int) map[string]any {
	return map[string]any{
		"name":              egressSinkClusterName,
		"type":              "STRICT_DNS",
		"dns_lookup_family": "V4_ONLY",
		"connect_timeout":   "5s",
		"typed_extension_protocol_options": map[string]any{
			"envoy.extensions.upstreams.http.v3.HttpProtocolOptions": map[string]any{
				"@type": "type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions",
				"explicit_http_config": map[string]any{
					"http2_protocol_options": map[string]any{},
				},
			},
		},
		"load_assignment": map[string]any{
			"cluster_name": egressSinkClusterName,
			"endpoints": []any{
				map[string]any{
					"lb_endpoints": []any{
						map[string]any{
							"endpoint": map[string]any{
								"address": map[string]any{
									"socket_address": map[string]any{
										"address":    host,
										"port_value": port,
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

// egressSinkAccessLogEntry returns the gRPC ALS access_log entry appended
// alongside the stdout JSON entry on every HCM. HttpGrpcAccessLogConfig takes
// no json_format/log_format: Envoy streams structured HTTPAccessLogEntry
// protobufs natively (identical to upstream's entry).
func egressSinkAccessLogEntry() map[string]any {
	return map[string]any{
		"name": "envoy.access_loggers.http_grpc",
		"typed_config": map[string]any{
			"@type": "type.googleapis.com/envoy.extensions.access_loggers.grpc.v3.HttpGrpcAccessLogConfig",
			"common_config": map[string]any{
				"log_name": egressSinkLogName,
				"grpc_service": map[string]any{
					"envoy_grpc": map[string]any{
						"cluster_name": egressSinkClusterName,
					},
				},
			},
		},
	}
}

// injectEgressSink mutates the RENDERED Envoy bootstrap payload (the static
// or dynamic render, after the credential-proxy injection) to wire the ALS
// egress sink: it appends the egress_sink h2c cluster and appends the gRPC
// ALS access_log entry ALONGSIDE any existing stdout entry (never replacing
// it) on every HttpConnectionManager — the outer egress listener plus the
// credential-proxy hop listeners when the gateway credential proxy is active.
//
// Mirrors upstream's injectEgressSink; the payload is only touched when the
// sink is configured, so sink-off renders stay byte-identical. Fail-open:
// Envoy drops ALS logs when the sink is unreachable — egress is never blocked
// by sink health.
//
// Deliberate divergence from upstream: this does NOT enrich the bootstrap
// node block (node.id = <ns>.<deployment>, node.cluster, node.metadata).
// Upstream's sink attributes every StreamAccessLogs record to a specific
// deployment's bootstrap; here ALS records carry whatever node block the
// base egresswire render already sets (its GenericSecretSdsApi id/cluster),
// and per-pod attribution is intentionally deferred to the egress-gate's
// per-sandbox telemetry — the sink here is a hub-wide audit stream, not a
// per-pod attribution channel. Touching the node block would also risk
// breaking Envoy's GenericSecretSdsApi contract that the base render
// satisfies for credential_injector's filesystem SDS.
func injectEgressSink(payload string, host string, port int) (string, error) {
	var bootstrap map[string]any
	if err := yaml.Unmarshal([]byte(payload), &bootstrap); err != nil {
		return "", fmt.Errorf("unmarshal envoy bootstrap for egress-sink injection: %w", err)
	}
	statics, ok := bootstrap["static_resources"].(map[string]any)
	if !ok {
		return "", fmt.Errorf("envoy bootstrap: static_resources missing or not a mapping")
	}
	clusters, ok := statics["clusters"].([]any)
	if !ok {
		return "", fmt.Errorf("envoy bootstrap: clusters missing or not a list")
	}
	statics["clusters"] = append(clusters, egressSinkCluster(host, port))

	listeners, ok := statics["listeners"].([]any)
	if !ok {
		return "", fmt.Errorf("envoy bootstrap: listeners missing or not a list")
	}
	hcmCount := 0
	for _, raw := range listeners {
		l, ok := raw.(map[string]any)
		if !ok {
			return "", fmt.Errorf("envoy bootstrap: listener entry is not a mapping")
		}
		name, _ := l["name"].(string)
		chains, ok := l["filter_chains"].([]any)
		if !ok {
			continue
		}
		for _, rawChain := range chains {
			chain, ok := rawChain.(map[string]any)
			if !ok {
				return "", fmt.Errorf("envoy bootstrap: %s listener: filter_chain is not a mapping", name)
			}
			filters, ok := chain["filters"].([]any)
			if !ok {
				continue
			}
			for _, rawFilter := range filters {
				f, ok := rawFilter.(map[string]any)
				if !ok {
					return "", fmt.Errorf("envoy bootstrap: %s listener: network filter is not a mapping", name)
				}
				if fn, _ := f["name"].(string); fn != "envoy.filters.network.http_connection_manager" {
					continue
				}
				if err := appendEgressSinkAccessLog(f, name); err != nil {
					return "", err
				}
				hcmCount++
			}
		}
	}
	if hcmCount == 0 {
		return "", fmt.Errorf("envoy bootstrap: no HttpConnectionManager found for egress-sink injection")
	}
	out, err := yaml.Marshal(bootstrap)
	if err != nil {
		return "", fmt.Errorf("re-marshal envoy bootstrap after egress-sink injection: %w", err)
	}
	return string(out), nil
}

// appendEgressSinkAccessLog appends the gRPC ALS entry to one HCM filter's
// access_log list (creating it when absent), keeping whatever stdout entry
// is already there — the sink entry is appended alongside, never replacing
// the always-on stdout JSON access log.
func appendEgressSinkAccessLog(hcm map[string]any, listenerName string) error {
	typedConfig, ok := hcm["typed_config"].(map[string]any)
	if !ok {
		return fmt.Errorf("envoy bootstrap: %s listener: HttpConnectionManager typed_config is not a mapping", listenerName)
	}
	entries, exists := typedConfig["access_log"]
	if !exists {
		typedConfig["access_log"] = []any{egressSinkAccessLogEntry()}
		return nil
	}
	list, ok := entries.([]any)
	if !ok {
		return fmt.Errorf("envoy bootstrap: %s listener: access_log is not a list; refusing to overwrite it", listenerName)
	}
	typedConfig["access_log"] = append(list, egressSinkAccessLogEntry())
	return nil
}

// egressSinkEgressRule returns the sandbox NetworkPolicy egress rule that
// admits the in-pod Envoy's h2c ALS dial to the sink: a peer scoped by
// kubernetes.io/metadata.name: <egressSinkSelectorNamespace> plus the TCP
// port parsed from EgressSinkAddress (NetworkPolicy peers cannot select by
// DNS name). ok is false when the sink is unconfigured or its address is
// unparseable — the rule count and content stay unchanged when unset.
func egressSinkEgressRule(cfg PodConfig) (rule networkingv1.NetworkPolicyEgressRule, ok bool) {
	if !cfg.egressSinkEnabled() {
		return networkingv1.NetworkPolicyEgressRule{}, false
	}
	_, port, err := parseEgressSinkTarget(cfg.EgressSinkAddress)
	if err != nil {
		return networkingv1.NetworkPolicyEgressRule{}, false
	}
	tcp := corev1.ProtocolTCP
	portSink := intstr.FromInt32(int32(port))
	return networkingv1.NetworkPolicyEgressRule{
		To: []networkingv1.NetworkPolicyPeer{
			{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						"kubernetes.io/metadata.name": cfg.egressSinkSelectorNamespace(),
					},
				},
			},
		},
		Ports: []networkingv1.NetworkPolicyPort{
			{Protocol: &tcp, Port: &portSink},
		},
	}, true
}
