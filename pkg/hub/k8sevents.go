package hub

import (
	"net/http"
	"slices"
	"strings"
)

// K8sEvent is the compact hub-facing DTO for one core/v1 Kubernetes Event
// (issue #426). The hub never leaks raw corev1.Event objects across the
// package boundary: only the fields the UI needs to explain a slow or failed
// sandbox provisioning are carried.
type K8sEvent struct {
	Time       string `json:"time"` // last-observed timestamp, RFC3339 (UTC)
	Namespace  string `json:"namespace"`
	ObjectName string `json:"objectName"` // involvedObject name
	ObjectKind string `json:"objectKind"` // involvedObject kind (Pod, Node, …)
	Type       string `json:"type"`       // Warning | Normal
	Reason     string `json:"reason"`
	Message    string `json:"message"`
	Count      int32  `json:"count"` // repeated-event count from the apiserver
}

// K8sEventSource is the read-only Kubernetes event surface behind
// GET /api/k8s-events (issue #426). Implementations hold per-replica
// in-memory state (pkg/k8s.K8sEventWatcher runs bounded per-namespace
// informers); the hub is the only consumer and never writes to the
// apiserver. The interface mirrors the hub.Spawner inversion: pkg/k8s
// imports pkg/hub, so pkg/hub must not import pkg/k8s.
//
// Empty filters mean "all": namespace == "" searches every configured
// namespace, objectName == "" matches every involved object, and eventType
// == "" matches both Warning and Normal. The objectName filter is
// family-aware: it matches the exact name plus "<name>-<suffix>" objects
// (Pods/ReplicaSets named "<workload>-<hash>" carry the interesting rollout
// failure events for a workload).
type K8sEventSource interface {
	Events(namespace, objectName, eventType string) []K8sEvent
	Namespaces() []string
}

// handleListK8sEvents answers GET /api/k8s-events?namespace=…&object=…&type=…
// with the in-memory event surface (issue #426). Without a configured
// source (local spawner, or --k8s-event-namespaces empty under
// --spawner=k8s) the surface is disabled: the endpoint answers 200 with
// enabled=false — never 502 — so the UI (issue #427) cleanly latches the
// provisioning-banner detail closed instead of retrying against a
// persistent failure. The route rides the public (auth-gated) mux exactly
// like /api/egress-grants.
func (s *Server) handleListK8sEvents(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		// Cluster-wide surface: admin-only under repo-scope enforcement (issue #583).
		return
	}
	if s.k8sEvents == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "namespaces": []string{}, "events": []K8sEvent{}})
		return
	}
	q := r.URL.Query()
	ns := strings.TrimSpace(q.Get("namespace"))
	object := strings.TrimSpace(q.Get("object"))
	eventType := strings.TrimSpace(q.Get("type"))
	names := s.k8sEvents.Namespaces()
	slices.Sort(names)
	var events []K8sEvent
	// Pin the surface to the configured namespaces: an unknown namespace
	// answers 200 with an empty event list rather than whatever the source
	// happens to hold — no cross-namespace leak, even if the source is
	// ever widened beyond the configured list.
	if ns == "" || slices.Contains(names, ns) {
		events = s.k8sEvents.Events(ns, object, eventType)
	}
	if events == nil {
		events = []K8sEvent{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "namespaces": names, "events": events})
}
