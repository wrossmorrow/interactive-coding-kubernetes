package hub_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ── issue #426: GET /api/k8s-events read-only event surface ──

// stubK8sEventSource is a fixed hub.K8sEventSource standing in for the
// pkg/k8s informer watcher.
type stubK8sEventSource struct {
	namespaces []string
	events     []hub.K8sEvent
	lastCall   struct{ namespace, object, eventType string }
}

func (s *stubK8sEventSource) Events(namespace, objectName, eventType string) []hub.K8sEvent {
	s.lastCall.namespace = namespace
	s.lastCall.object = objectName
	s.lastCall.eventType = eventType
	return s.events
}

func (s *stubK8sEventSource) Namespaces() []string { return s.namespaces }

func newK8sEventsTestServer(t *testing.T, src hub.K8sEventSource) http.Handler {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{Store: store, K8sEvents: src})
	return srv.Routes()
}

func k8sEventsGet(t *testing.T, h http.Handler, target string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode %s body %q: %v", target, rec.Body.String(), err)
	}
	return rec, body
}

// TestK8sEventsNilSourceSoftDisables proves the endpoint answers 200 with
// enabled=false (never 502) when no event source is configured — the local
// spawner default and the --k8s-event-namespaces-empty k8s default.
func TestK8sEventsNilSourceSoftDisables(t *testing.T) {
	t.Parallel()
	h := newK8sEventsTestServer(t, nil)
	rec, body := k8sEventsGet(t, h, "/api/k8s-events")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 soft-disable, got %d: %v", rec.Code, body)
	}
	if body["enabled"] != false {
		t.Errorf("expected enabled=false, got %v", body["enabled"])
	}
	if ns, ok := body["namespaces"].([]any); !ok || len(ns) != 0 {
		t.Errorf("expected empty namespaces list, got %v", body["namespaces"])
	}
	if ev, ok := body["events"].([]any); !ok || len(ev) != 0 {
		t.Errorf("expected empty events list, got %v", body["events"])
	}
}

// TestK8sEventsListAndFilters proves the enabled shape (sorted configured
// namespaces + events) and that namespace/object/type query params pass
// through to the source verbatim.
func TestK8sEventsListAndFilters(t *testing.T) {
	t.Parallel()
	src := &stubK8sEventSource{
		namespaces: []string{"runners", "agents"},
		events: []hub.K8sEvent{
			{Time: "2026-12-09T10:00:00Z", Namespace: "agents", ObjectName: "sess-1", ObjectKind: "Pod", Type: "Warning", Reason: "FailedScheduling", Message: "0/3 nodes available", Count: 4},
		},
	}
	h := newK8sEventsTestServer(t, src)
	rec, body := k8sEventsGet(t, h, "/api/k8s-events?namespace=agents&type=Warning&object=sess-1")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %v", rec.Code, body)
	}
	if body["enabled"] != true {
		t.Errorf("expected enabled=true, got %v", body["enabled"])
	}
	ns, ok := body["namespaces"].([]any)
	if !ok || len(ns) != 2 || ns[0] != "agents" || ns[1] != "runners" {
		t.Errorf("expected sorted configured namespaces [agents runners], got %v", body["namespaces"])
	}
	events, ok := body["events"].([]any)
	if !ok || len(events) != 1 {
		t.Fatalf("expected 1 event, got %v", body["events"])
	}
	ev := events[0].(map[string]any)
	if ev["reason"] != "FailedScheduling" || ev["count"] != float64(4) || ev["objectName"] != "sess-1" {
		t.Errorf("unexpected event shape: %v", ev)
	}
	if src.lastCall.namespace != "agents" || src.lastCall.object != "sess-1" || src.lastCall.eventType != "Warning" {
		t.Errorf("filters not passed through: %+v", src.lastCall)
	}
	// Empty params mean "all configured".
	_, _ = k8sEventsGet(t, h, "/api/k8s-events")
	if src.lastCall.namespace != "" || src.lastCall.object != "" || src.lastCall.eventType != "" {
		t.Errorf("expected empty filters for unqualified query, got %+v", src.lastCall)
	}
}

// TestK8sEventsUnknownNamespaceEmpty proves an unconfigured namespace
// answers 200 with an empty event list (and never reaches the source), so
// the surface cannot leak cross-namespace state.
func TestK8sEventsUnknownNamespaceEmpty(t *testing.T) {
	t.Parallel()
	src := &stubK8sEventSource{
		namespaces: []string{"agents"},
		events:     []hub.K8sEvent{{Namespace: "kube-system", ObjectName: "secret-pod", Type: "Warning"}},
	}
	h := newK8sEventsTestServer(t, src)
	rec, body := k8sEventsGet(t, h, "/api/k8s-events?namespace=kube-system")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %v", rec.Code, body)
	}
	if ev, ok := body["events"].([]any); !ok || len(ev) != 0 {
		t.Errorf("expected empty events for unknown namespace, got %v", body["events"])
	}
	if src.lastCall.namespace != "" {
		t.Errorf("unknown namespace must not reach the source, got %q", src.lastCall.namespace)
	}
}
