package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ── issue #363: EgressGrant escalation surface ──
//
// The fake discovery-backed dynamic client stands in for the cluster's
// agentrunner.wrossmorrow.org/v1alpha1 EgressGrant CRs.

var egressGrantGVRForTest = schema.GroupVersionResource{
	Group:    "agentrunner.wrossmorrow.org",
	Version:  "v1alpha1",
	Resource: "egressgrants",
}

// grantObj builds one unstructured EgressGrant CR object.
func grantObj(ns, name string, specMutate func(spec map[string]any), metaMutate func(meta map[string]any)) *unstructured.Unstructured {
	meta := map[string]any{
		"namespace":         ns,
		"name":              name,
		"creationTimestamp": "2026-12-09T10:00:00Z",
	}
	if metaMutate != nil {
		metaMutate(meta)
	}
	spec := map[string]any{
		"ttl":         "48h",
		"requestedBy": "sandbox-ci",
		"reason":      "npm install needs registry access",
		"hosts": map[string]any{
			"agentJustifiable": []any{"registry.npmjs.org"},
		},
	}
	if specMutate != nil {
		specMutate(spec)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "agentrunner.wrossmorrow.org/v1alpha1",
		"kind":       "EgressGrant",
		"metadata":   meta,
		"spec":       spec,
	}}
}

func newGrantFakeClient(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{egressGrantGVRForTest: "EgressGrantList"},
		objs...,
	)
}

func newGrantTestServer(t *testing.T, dyn dynamic.Interface, auth hub.AuthConfig) (*hub.Server, sessions.Store) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Auth:                  auth,
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun"},
	})
	return srv, store
}

func grantGet(t *testing.T, h http.Handler, target string, headers map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Host = "localhost"
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var body map[string]any
	if rec.Code == http.StatusOK || rec.Code == http.StatusBadGateway {
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode %s body %q: %v", target, rec.Body.String(), err)
		}
	}
	return rec, body
}

func grantPost(t *testing.T, h http.Handler, target string, headers map[string]string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader("{}"))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec, body
}

// TestEgressGrantListSurfacesPending proves the list endpoint surfaces
// pending grants with host, requester, reason, expiry (creationTimestamp +
// ttl), scope, and admin-only hosts.
func TestEgressGrantListSurfacesPending(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(
		grantObj("agentrun", "escalation-1", func(spec map[string]any) {
			spec["scope"] = map[string]any{"serviceAccount": "sandbox-sess-1"}
		}, nil),
		grantObj("agentrun", "escalation-2", func(spec map[string]any) {
			spec["hosts"] = map[string]any{
				"agentJustifiable": []any{"pypi.org"},
				"adminOnly":        []any{"gcr.io"},
			}
		}, nil),
	)
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{})
	h := srv.Routes()

	rec, body := grantGet(t, h, "/api/egress-grants", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/egress-grants status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	if body["enabled"] != true {
		t.Fatalf("enabled = %v, want true", body["enabled"])
	}
	grants, _ := body["grants"].([]any)
	if len(grants) != 2 {
		t.Fatalf("grants = %d, want 2 (%v)", len(grants), body["grants"])
	}
	first := grants[0].(map[string]any)
	if first["name"] != "escalation-1" || first["state"] != "pending" {
		t.Fatalf("first grant = %v", first)
	}
	hosts, _ := first["hosts"].([]any)
	if len(hosts) != 1 || hosts[0] != "registry.npmjs.org" {
		t.Fatalf("hosts = %v", first["hosts"])
	}
	if first["requestedBy"] != "sandbox-ci" || first["reason"] != "npm install needs registry access" {
		t.Fatalf("requester/reason = %v / %v", first["requestedBy"], first["reason"])
	}
	// Derived expiry: creationTimestamp 2026-12-09T10:00:00Z + 48h ttl.
	if first["expiresAt"] != "2026-12-11T10:00:00Z" {
		t.Fatalf("expiresAt = %v, want 2026-12-11T10:00:00Z", first["expiresAt"])
	}
	// Scope field surfaced.
	if first["scopeServiceAccount"] != "sandbox-sess-1" {
		t.Fatalf("scopeServiceAccount = %v", first["scopeServiceAccount"])
	}
	// Admin-only hosts split out of the host list.
	second := grants[1].(map[string]any)
	adminOnly, _ := second["adminOnlyHosts"].([]any)
	if len(adminOnly) != 1 || adminOnly[0] != "gcr.io" {
		t.Fatalf("adminOnlyHosts = %v", second["adminOnlyHosts"])
	}
}

// TestEgressGrantApproveAttribution proves the approve action patches
// spec.approvedBy/state/approvedAt (never creates or extends the grant) and
// records the authenticated user as the approver.
func TestEgressGrantApproveAttribution(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", func(spec map[string]any) {
		spec["state"] = "pending" // stored default on real clusters
	}, nil))
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{Mode: "proxy-headers"})
	h := srv.Routes()

	rec, body := grantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", map[string]string{
		"X-Forwarded-User": "alice",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("approve status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != true {
		t.Fatalf("approve body = %v", body)
	}
	grant, _ := body["grant"].(map[string]any)
	if grant["state"] != "approved" || grant["approvedBy"] != "alice" {
		t.Fatalf("approved grant = %v", grant)
	}
	if _, ok := grant["approvedAt"].(string); !ok || grant["approvedAt"] == "" {
		t.Fatalf("approved grant missing approvedAt: %v", grant)
	}

	// The hub is not the grant writer: the only mutations issued against the
	// API are RFC 6902 JSON patches; never create/update of a grant. The
	// patch must open with a test precondition on /spec/state == "pending"
	// so a concurrent decision fails atomically instead of overwriting.
	var sawPatch bool
	for _, a := range dyn.Actions() {
		switch a.GetVerb() {
		case "create", "update", "delete":
			t.Fatalf("hub issued forbidden %s on egressgrants: %+v", a.GetVerb(), a)
		case "patch":
			pa, ok := a.(k8stesting.PatchAction)
			if !ok {
				continue
			}
			if pa.GetPatchType() != types.JSONPatchType {
				t.Fatalf("patch type = %q, want application/json-patch+json", pa.GetPatchType())
			}
			sawPatch = true
			var ops []struct {
				Op    string `json:"op"`
				Path  string `json:"path"`
				Value any    `json:"value"`
			}
			if err := json.Unmarshal(pa.GetPatch(), &ops); err != nil {
				t.Fatalf("patch body %q: %v", pa.GetPatch(), err)
			}
			if len(ops) == 0 || ops[0].Op != "test" || ops[0].Path != "/spec/state" || ops[0].Value != "pending" {
				t.Fatalf("patch must open with a pending test precondition: %s", pa.GetPatch())
			}
			vals := map[string]any{}
			for _, op := range ops {
				if op.Path == "/spec/state" {
					vals["state"] = op.Value
				} else if op.Path == "/spec/approvedBy" {
					vals["approvedBy"] = op.Value
				} else if op.Path == "/spec/approvedAt" {
					vals["approvedAt"] = op.Value
				}
			}
			if vals["state"] != "approved" || vals["approvedBy"] != "alice" || vals["approvedAt"] == nil {
				t.Fatalf("patch spec = %v, want approvedBy=alice + state=approved + approvedAt", vals)
			}
		}
	}
	if !sawPatch {
		t.Fatal("no patch action recorded")
	}
}

// TestEgressGrantDenyPatchesStateOnly proves deny transitions the grant to
// denied without touching approvedBy (CEL-forbidden on denied grants).
func TestEgressGrantDenyPatchesStateOnly(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{Mode: "proxy-headers"})
	h := srv.Routes()

	rec, body := grantPost(t, h, "/api/egress-grants/agentrun/escalation-1/deny", map[string]string{
		"X-Forwarded-User": "alice",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("deny status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	grant, _ := body["grant"].(map[string]any)
	if grant["state"] != "denied" {
		t.Fatalf("denied grant = %v", grant)
	}
	for _, a := range dyn.Actions() {
		pa, ok := a.(k8stesting.PatchAction)
		if !ok {
			continue
		}
		if bytes.Contains(pa.GetPatch(), []byte("approvedBy")) || bytes.Contains(pa.GetPatch(), []byte("approvedAt")) {
			t.Fatalf("deny patch must not carry approval fields: %s", pa.GetPatch())
		}
	}
}

// TestEgressGrantDecisionRequiresPending proves a terminal (approved or
// denied) grant refuses further decisions with 409 — the upstream state
// machine only transitions from pending.
func TestEgressGrantDecisionRequiresPending(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(
		grantObj("agentrun", "approved-one", func(spec map[string]any) {
			spec["state"] = "approved"
			spec["approvedBy"] = "bob"
			spec["approvedAt"] = "2026-12-09T09:00:00Z"
		}, nil),
		grantObj("agentrun", "denied-one", func(spec map[string]any) {
			spec["state"] = "denied"
		}, nil),
	)
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{Mode: "proxy-headers"})
	h := srv.Routes()

	for _, target := range []string{
		"/api/egress-grants/agentrun/approved-one/approve",
		"/api/egress-grants/agentrun/denied-one/approve",
	} {
		rec, body := grantPost(t, h, target, map[string]string{"X-Forwarded-User": "alice"})
		if rec.Code != http.StatusConflict {
			t.Fatalf("POST %s status = %d, want 409 (body=%s)", target, rec.Code, rec.Body.String())
		}
		if body["success"] != false {
			t.Fatalf("POST %s body = %v, want success:false", target, body)
		}
	}
}

// TestEgressGrantActionsRequireIdentity proves approval attribution: without
// a resolved Identity (auth none mode / missing headers) the decision is
// refused with 403 rather than recorded anonymously.
func TestEgressGrantActionsRequireIdentity(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{}) // auth none: no identity
	h := srv.Routes()

	for _, target := range []string{
		"/api/egress-grants/agentrun/escalation-1/approve",
		"/api/egress-grants/agentrun/escalation-1/deny",
	} {
		rec, body := grantPost(t, h, target, nil)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("POST %s status = %d, want 403 (body=%s)", target, rec.Code, rec.Body.String())
		}
		if body["success"] != false {
			t.Fatalf("POST %s body = %v", target, body)
		}
	}
	// proxy-headers with a missing identity header is rejected by the auth
	// middleware before the handler (401).
	srv2, _ := newGrantTestServer(t, dyn, hub.AuthConfig{Mode: "proxy-headers"})
	rec, _ := grantPost(t, srv2.Routes(), "/api/egress-grants/agentrun/escalation-1/approve", nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated approve status = %d, want 401", rec.Code)
	}
}

// TestEgressGrantSurfaceDisabledWithoutClient proves the endpoints degrade
// cleanly on hubs without the envoy egress stack wired: list answers
// enabled=false, decisions answer 404.
func TestEgressGrantSurfaceDisabledWithoutClient(t *testing.T) {
	t.Parallel()
	srv, _ := newGrantTestServer(t, nil, hub.AuthConfig{})
	h := srv.Routes()

	rec, body := grantGet(t, h, "/api/egress-grants", nil)
	if rec.Code != http.StatusOK || body["enabled"] != false {
		t.Fatalf("disabled list status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec, _ = grantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", map[string]string{"X-Forwarded-User": "alice"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled approve status = %d, want 404", rec.Code)
	}
}

// TestEgressGrantApproveNotFound proves an unknown grant answers 404 and the
// hub never creates it (no create action reaches the API).
func TestEgressGrantApproveNotFound(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient()
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{Mode: "proxy-headers"})
	h := srv.Routes()

	rec, _ := grantPost(t, h, "/api/egress-grants/agentrun/ghost/approve", map[string]string{"X-Forwarded-User": "alice"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("approve ghost status = %d, want 404", rec.Code)
	}
	for _, a := range dyn.Actions() {
		if a.GetVerb() == "create" || a.GetVerb() == "update" {
			t.Fatalf("hub must never create or update grants, got %+v", a)
		}
	}
}

// TestParseEgressGrantApprovedExpiry anchors the derived expiry on
// approvedAt (not creationTimestamp) for approved grants, matching the
// upstream enforcement rule (approvedAt + spec.ttl) — asserted through the
// list endpoint.
func TestParseEgressGrantApprovedExpiry(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-9", func(spec map[string]any) {
		spec["state"] = "approved"
		spec["approvedBy"] = "alice"
		spec["approvedAt"] = "2026-12-09T12:00:00Z"
		spec["ttl"] = "1h"
	}, nil))
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{})

	rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	grants, _ := body["grants"].([]any)
	if len(grants) != 1 {
		t.Fatalf("grants = %v", body["grants"])
	}
	g := grants[0].(map[string]any)
	if g["state"] != "approved" || g["approvedBy"] != "alice" {
		t.Fatalf("grant = %v", g)
	}
	if g["expiresAt"] != "2026-12-09T13:00:00Z" {
		t.Fatalf("expiresAt = %v, want 2026-12-09T13:00:00Z (approvedAt + ttl)", g["expiresAt"])
	}
}

// TestEgressGrantDecisionNamespacePinned proves the decision endpoint
// refuses grants outside the hub's configured EgressGrantNamespaces, so the
// decision surface matches what the list endpoint exposes even if the
// hub's Role is ever widened, while a grant in a managed namespace still
// succeeds (issue #369: multiple managed namespaces).
func TestEgressGrantDecisionNamespacePinned(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(
		grantObj("agentrun", "escalation-1", nil, nil),
		grantObj("actions-runners", "escalation-2", nil, nil),
	)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Auth:                  hub.AuthConfig{Mode: "proxy-headers"},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun", "actions-runners"},
	})
	h := srv.Routes()

	// Unmanaged namespace: refused with 400 before any API traffic.
	rec, body := grantPost(t, h, "/api/egress-grants/elsewhere/escalation-1/approve", map[string]string{
		"X-Forwarded-User": "alice",
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("foreign-namespace approve status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != false {
		t.Fatalf("foreign-namespace approve body = %v, want success:false", body)
	}
	for _, a := range dyn.Actions() {
		if a.GetNamespace() == "elsewhere" {
			t.Fatalf("hub issued %+v against a foreign namespace", a)
		}
	}

	// A second managed namespace: decision succeeds with attribution.
	rec, body = grantPost(t, h, "/api/egress-grants/actions-runners/escalation-2/approve", map[string]string{
		"X-Forwarded-User": "bob",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("managed-namespace approve status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	grant, _ := body["grant"].(map[string]any)
	if grant["state"] != "approved" || grant["approvedBy"] != "bob" || grant["namespace"] != "actions-runners" {
		t.Fatalf("approved grant = %v", grant)
	}
}

// TestEgressGrantListSpansNamespaces proves ListEgressGrants merges grants
// across every configured namespace (issue #369), sorted by createdAt then
// namespace, and that each namespace is listed independently.
func TestEgressGrantListSpansNamespaces(t *testing.T) {
	t.Parallel()
	older := func(meta map[string]any) {
		meta["creationTimestamp"] = "2026-12-09T09:00:00Z"
	}
	dyn := newGrantFakeClient(
		// Same timestamp in both namespaces: sort must tie-break on namespace.
		grantObj("actions-runners", "runner-grant", nil, older),
		grantObj("agentrun", "sandbox-grant", nil, older),
		grantObj("actions-runners", "older-runner-grant", nil, func(meta map[string]any) {
			meta["creationTimestamp"] = "2026-12-09T08:00:00Z"
		}),
	)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Auth:                  hub.AuthConfig{},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun", "actions-runners"},
	})

	rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	grants, _ := body["grants"].([]any)
	if len(grants) != 3 {
		t.Fatalf("grants = %d, want 3 (%v)", len(grants), body["grants"])
	}
	type ref struct{ ns, name string }
	got := make([]ref, 0, len(grants))
	for _, g := range grants {
		m := g.(map[string]any)
		got = append(got, ref{m["namespace"].(string), m["name"].(string)})
	}
	// createdAt 08:00 wins first, then the 09:00 pair sorted by namespace.
	if got[0] != (ref{"actions-runners", "older-runner-grant"}) {
		t.Fatalf("first grant = %+v, want actions-runners/older-runner-grant", got[0])
	}
	if got[1] != (ref{"actions-runners", "runner-grant"}) || got[2] != (ref{"agentrun", "sandbox-grant"}) {
		t.Fatalf("same-timestamp grants not sorted by namespace: %+v", got[1:])
	}
	// One independent List call per configured namespace.
	listed := map[string]int{}
	for _, a := range dyn.Actions() {
		if a.GetVerb() == "list" {
			listed[a.GetNamespace()]++
		}
	}
	if listed["agentrun"] != 1 || listed["actions-runners"] != 1 {
		t.Fatalf("list actions per namespace = %v, want 1 each", listed)
	}
}

// TestEgressGrantListToleratesFailedNamespace proves the multi-namespace
// fan-out is partial-tolerant (issue #369 review): one failing namespace
// (unreachable/Forbidden/transient API error) surfaces as a per-namespace
// error indicator while grants from the healthy namespace still render,
// instead of 502-ing the whole panel. Only when every configured namespace
// fails does the list answer 502.
func TestEgressGrantListToleratesFailedNamespace(t *testing.T) {
	t.Parallel()
	brokenNs := "actions-runners"
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	dyn.PrependReactor("list", "egressgrants", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() == brokenNs {
			return true, nil, errors.New("namespaces \"actions-runners\" is forbidden")
		}
		return false, nil, nil
	})
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Auth:                  hub.AuthConfig{},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun", brokenNs},
	})

	rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200 with partial results (body=%s)", rec.Code, rec.Body.String())
	}
	grants, _ := body["grants"].([]any)
	if len(grants) != 1 {
		t.Fatalf("grants = %d, want the healthy namespace's grant (%v)", len(grants), body["grants"])
	}
	if g := grants[0].(map[string]any); g["namespace"] != "agentrun" || g["name"] != "escalation-1" {
		t.Fatalf("grant = %v, want agentrun/escalation-1", g)
	}
	nsErrs, _ := body["namespaceErrors"].([]any)
	if len(nsErrs) != 1 || !strings.Contains(nsErrs[0].(string), brokenNs) {
		t.Fatalf("namespaceErrors = %v, want one entry naming %s", body["namespaceErrors"], brokenNs)
	}
}

// TestEgressGrantListMissingCRDDisablesSurface proves the missing-CRD
// soft-disable (issue #381): when every configured namespace lists with the
// API server's NotFound shape for an uninstalled CRD, GET /api/egress-grants
// answers 200 enabled=false with empty grants — exactly like the nil-client
// disabled path — so the UI latches the panel closed instead of retrying
// against persistent 502s.
func TestEgressGrantListMissingCRDDisablesSurface(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	dyn.PrependReactor("list", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(
			schema.GroupResource{Group: "agentrunner.wrossmorrow.org", Resource: "egressgrants"}, "egressgrants")
	})
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{})

	rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200 when the CRD is missing (body=%s)", rec.Code, rec.Body.String())
	}
	if body["enabled"] != false {
		t.Fatalf("enabled = %v, want false (body=%s)", body["enabled"], rec.Body.String())
	}
	if grants, _ := body["grants"].([]any); grants == nil || len(grants) != 0 {
		t.Fatalf("grants = %v, want []", body["grants"])
	}
}

// TestEgressGrantListNoMatchErrorDisablesSurface covers the sibling shape of
// the missing-CRD detection: a NoMatch error (RESTMapper reports the resource
// as unknown) also soft-disables instead of 502-ing.
func TestEgressGrantListNoMatchErrorDisablesSurface(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	dyn.PrependReactor("list", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, &meta.NoResourceMatchError{PartialResource: schema.GroupVersionResource{
			Group: "agentrunner.wrossmorrow.org", Version: "v1alpha1", Resource: "egressgrants",
		}}
	})
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{})

	rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
	if rec.Code != http.StatusOK || body["enabled"] != false {
		t.Fatalf("list status=%d body=%s, want 200 enabled=false", rec.Code, rec.Body.String())
	}
}

// TestEgressGrantListAllNamespacesForbiddenIsBadGateway proves the
// missing-CRD soft-disable does not swallow real RBAC failures: if every
// namespace fails with Forbidden (or a Forbidden/NotFound mix), the list stays
// fail-closed with 502 so transient RBAC/apiserver errors are not latched as
// "disabled" in the UI.
func TestEgressGrantListAllNamespacesForbiddenIsBadGateway(t *testing.T) {
	t.Parallel()
	for name, reactor := range map[string]func() *dynamicfake.FakeDynamicClient{
		"all-forbidden": func() *dynamicfake.FakeDynamicClient {
			dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
			dyn.PrependReactor("list", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, apierrors.NewForbidden(
					schema.GroupResource{Group: "agentrunner.wrossmorrow.org", Resource: "egressgrants"},
					"", errors.New("forbidden by RBAC"))
			})
			return dyn
		},
		"forbidden-plus-notfound-mix": func() *dynamicfake.FakeDynamicClient {
			dyn := newGrantFakeClient(
				grantObj("agentrun", "escalation-1", nil, nil),
				grantObj("actions-runners", "escalation-2", nil, nil),
			)
			dyn.PrependReactor("list", "egressgrants", func(a k8stesting.Action) (bool, runtime.Object, error) {
				if a.GetNamespace() == "agentrun" {
					return true, nil, apierrors.NewForbidden(
						schema.GroupResource{Group: "agentrunner.wrossmorrow.org", Resource: "egressgrants"},
						"", errors.New("forbidden by RBAC"))
				}
				return true, nil, apierrors.NewNotFound(
					schema.GroupResource{Group: "agentrunner.wrossmorrow.org", Resource: "egressgrants"}, "egressgrants")
			})
			return dyn
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dyn := reactor()
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			srv := hub.NewServer(hub.Config{
				Store:                 store,
				Auth:                  hub.AuthConfig{},
				EgressGrantClient:     dyn,
				EgressGrantNamespaces: []string{"agentrun", "actions-runners"},
			})
			rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
			if rec.Code != http.StatusBadGateway {
				t.Fatalf("list status = %d, want 502 (body=%s)", rec.Code, rec.Body.String())
			}
			if body["success"] != false {
				t.Fatalf("list body = %v, want success:false", body)
			}
		})
	}
}

// TestEgressGrantListNotFoundNamespacePartialSuccess proves a NotFound on one
// namespace (e.g. a deleted-but-still-configured namespace) is still a
// partial failure — unlike the all-NotFound missing-CRD case: the healthy
// namespace's grants render with enabled=true and the failing namespace is
// reported via namespaceErrors instead of disabling the whole surface.
func TestEgressGrantListNotFoundNamespacePartialSuccess(t *testing.T) {
	t.Parallel()
	brokenNs := "actions-runners"
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	dyn.PrependReactor("list", "egressgrants", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() == brokenNs {
			return true, nil, apierrors.NewNotFound(
				schema.GroupResource{Group: "agentrunner.wrossmorrow.org", Resource: "egressgrants"}, "egressgrants")
		}
		return false, nil, nil
	})
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Auth:                  hub.AuthConfig{},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun", brokenNs},
	})

	rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200 with partial results (body=%s)", rec.Code, rec.Body.String())
	}
	if body["enabled"] != true {
		t.Fatalf("enabled = %v, want true", body["enabled"])
	}
	grants, _ := body["grants"].([]any)
	if len(grants) != 1 {
		t.Fatalf("grants = %d, want the healthy namespace's grant (%v)", len(grants), body["grants"])
	}
	if g := grants[0].(map[string]any); g["namespace"] != "agentrun" || g["name"] != "escalation-1" {
		t.Fatalf("grant = %v, want agentrun/escalation-1", g)
	}
	nsErrs, _ := body["namespaceErrors"].([]any)
	if len(nsErrs) != 1 || !strings.Contains(nsErrs[0].(string), brokenNs) {
		t.Fatalf("namespaceErrors = %v, want one entry naming %s", body["namespaceErrors"], brokenNs)
	}
}

// TestEgressGrantListAllNamespacesFailedIsBadGateway proves the list stays
// fail-closed at the whole-panel granularity when no configured namespace
// can be listed: there is nothing to show, so a clean 502 is the honest
// answer (and namespaceErrors is never emitted on the error path).
func TestEgressGrantListAllNamespacesFailedIsBadGateway(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	dyn.PrependReactor("list", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("transient api error")
	})
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{})

	rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("list status = %d, want 502 when all namespaces fail (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != false {
		t.Fatalf("list body = %v, want success:false", body)
	}
}

// TestEgressGrantSurfaceDisabledWithEmptyNamespaces proves an empty
// EgressGrantNamespaces list disables the surface even when a dynamic client
// is wired (issue #369: parity with a nil client).
func TestEgressGrantSurfaceDisabledWithEmptyNamespaces(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Auth:                  hub.AuthConfig{},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"  ", ""}, // all-empty after trim: disabled
	})

	rec, body := grantGet(t, srv.Routes(), "/api/egress-grants", nil)
	if rec.Code != http.StatusOK || body["enabled"] != false {
		t.Fatalf("disabled list status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec, _ = grantPost(t, srv.Routes(), "/api/egress-grants/agentrun/escalation-1/approve", map[string]string{"X-Forwarded-User": "alice"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled approve status = %d, want 404", rec.Code)
	}
}

// TestEgressGrantDecisionConcurrentLoserGetsConflict proves the
// optimistic-concurrency patch: when a concurrent decision flips the grant
// between the hub's Get and its patch, the pending test precondition fails
// atomically and the loser gets a clean 409 (not a raw CEL/validation 502),
// while the winner's decision survives untouched.
func TestEgressGrantDecisionConcurrentLoserGetsConflict(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", func(spec map[string]any) {
		spec["state"] = "pending"
	}, nil))
	// Simulate the race: a concurrent decision flips the grant between the
	// hub's Get and its patch, so the loser's pending-precondition patch is
	// atomically rejected by the API server. The hub's re-read afterwards
	// must observe the winner's terminal state.
	var decided bool
	dyn.PrependReactor("patch", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		decided = true
		return true, nil, errors.New(`EgressGrant.agentrunner.wrossmorrow.org "escalation-1" is invalid: spec.state: concurrent decision; patch test precondition failed`)
	})
	dyn.PrependReactor("get", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		if !decided {
			return false, nil, nil // the hub's first read: still pending
		}
		// The hub's post-failure re-read: the winner decided the grant.
		return true, grantObj("agentrun", "escalation-1", func(spec map[string]any) {
			spec["state"] = "approved"
			spec["approvedBy"] = "bob"
			spec["approvedAt"] = "2026-12-09T10:00:00Z"
		}, nil), nil
	})
	srv, _ := newGrantTestServer(t, dyn, hub.AuthConfig{Mode: "proxy-headers"})
	h := srv.Routes()

	rec, body := grantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", map[string]string{
		"X-Forwarded-User": "alice",
	})
	if rec.Code != http.StatusConflict {
		t.Fatalf("losing concurrent approve status = %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != false {
		t.Fatalf("losing concurrent approve body = %v, want success:false", body)
	}
}

// TestEgressGrantDecisionClearsSessionEscalationRef proves the sticky
// egress_escalation_ref cross-link is retired once the grant is decided, so
// the session card never asserts a stale pending state, while the decided
// ref is retained in last_egress_escalation_ref so the read-only
// list_egress_grants MCP tool can still surface the outcome (PR #467
// review). Refs pointing at other grants are untouched.
func TestEgressGrantDecisionClearsSessionEscalationRef(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	srv, store := newGrantTestServer(t, dyn, hub.AuthConfig{Mode: "proxy-headers"})

	seed := func(id, ref string) {
		b, err := json.Marshal(sessions.Metadata{
			SessionID:           id,
			Status:              sessions.StatusActive,
			EgressEscalationRef: ref,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(context.Background(), sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
			t.Fatal(err)
		}
	}
	seed("sess-decided", "agentrun/escalation-1")
	seed("sess-other", "agentrun/other-grant")

	rec, _ := grantPost(t, srv.Routes(), "/api/egress-grants/agentrun/escalation-1/approve", map[string]string{
		"X-Forwarded-User": "alice",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("approve status = %d (body=%s)", rec.Code, rec.Body.String())
	}

	refOf := func(id string) string {
		b, err := store.Get(context.Background(), sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var m sessions.Metadata
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		return m.EgressEscalationRef
	}
	lastOf := func(id string) string {
		b, err := store.Get(context.Background(), sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var m sessions.Metadata
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		return m.LastEgressEscalationRef
	}
	if got := refOf("sess-decided"); got != "" {
		t.Fatalf("decided session keeps egress_escalation_ref = %q, want cleared", got)
	}
	if got := lastOf("sess-decided"); got != "agentrun/escalation-1" {
		t.Fatalf("decided session last_egress_escalation_ref = %q, want agentrun/escalation-1", got)
	}
	if got := refOf("sess-other"); got != "agentrun/other-grant" {
		t.Fatalf("unrelated session ref = %q, want untouched", got)
	}
	if got := lastOf("sess-other"); got != "" {
		t.Fatalf("unrelated session last_egress_escalation_ref = %q, want untouched", got)
	}
}

// racingStateStore simulates the TOCTOU window in clearEgressEscalationRef
// (PR #467 review): between the state List and the per-session Update, a
// concurrent recordEgressDenials pass moves one session off the decided ref
// onto a NEW pending ref. The wrapper intercepts that session's Update and
// re-seeds it with the new pending ref first, exactly as a committed
// recordEgressDenials write would present by the time the Update closure
// runs.
type racingStateStore struct {
	state.SessionStateStore
	id, newRef string
	raced      bool
}

func (r *racingStateStore) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	if id == r.id && !r.raced {
		r.raced = true
		// Write-through Save: the inner state store's Update then loads the
		// session with the NEW pending ref, as a concurrent denial would.
		if err := r.Save(ctx, &sessions.Metadata{
			SessionID:           id,
			Status:              sessions.StatusActive,
			EgressEscalationRef: r.newRef,
		}); err != nil {
			return nil, err
		}
	}
	return r.SessionStateStore.Update(ctx, id, fn)
}

// TestEgressGrantDecisionDoesNotClobberNewPendingRef proves the decision
// path's clearEgressEscalationRef re-checks the session's ref against the
// exact decided ref instead of merely testing it non-empty: a session that
// moved from the decided grant onto a NEW pending ref between the List and
// the Update keeps its fresh pending ref, and no stale decided ref is
// stamped into last_egress_escalation_ref (PR #467 review TOCTOU finding).
func TestEgressGrantDecisionDoesNotClobberNewPendingRef(t *testing.T) {
	t.Parallel()
	dyn := newGrantFakeClient(grantObj("agentrun", "escalation-1", nil, nil))
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seed := sessions.Metadata{
		SessionID:           "sess-race",
		Status:              sessions.StatusActive,
		EgressEscalationRef: "agentrun/escalation-1",
	}
	b, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey("sess-race"), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Auth:                  hub.AuthConfig{Mode: "proxy-headers"},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun"},
		StateStore: &racingStateStore{
			SessionStateStore: state.NewBlobStateStore(store),
			id:                "sess-race",
			newRef:            "agentrun/escalation-2",
		},
	})

	rec, _ := grantPost(t, srv.Routes(), "/api/egress-grants/agentrun/escalation-1/approve", map[string]string{
		"X-Forwarded-User": "alice",
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("approve status = %d (body=%s)", rec.Code, rec.Body.String())
	}

	data, err := store.Get(context.Background(), sessions.MetadataKey("sess-race"))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatal(err)
	}
	if m.EgressEscalationRef != "agentrun/escalation-2" {
		t.Fatalf("concurrent new pending ref = %q, want agentrun/escalation-2 (decision must not clobber it)", m.EgressEscalationRef)
	}
	if m.LastEgressEscalationRef != "" {
		t.Fatalf("last_egress_escalation_ref = %q, want empty (stale decided ref must not be stamped over a live pending ref)", m.LastEgressEscalationRef)
	}
}
