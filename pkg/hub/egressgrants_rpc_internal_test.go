package hub

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"

	egressv1 "github.com/wrossmorrow/github-agent-runner/addons/egress-proctor/gen/egress/v1"
	"github.com/wrossmorrow/github-agent-runner/addons/egress-proctor/pkg/proctorclient"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ── issue #389: EgressGrant decision seam + proctorclient RPC adapter ──
//
// These tests stub the pkg/proctorclient surface (no live proctor, no TLS
// channel): the adapter's dial is swapped for a fake client, and decisions
// run through the real HTTP handler so the status-code contract is asserted
// end to end.

// fakeProctorClient is a stubbed proctorclient.Client: it records the params
// of each RPC and answers with programmed results/errors.
type fakeProctorClient struct {
	approveResp *egressv1.ApproveResponse
	approveErr  error
	denyErr     error

	approves []proctorclient.ApproveParams
	denies   []proctorclient.DenyParams
	dials    int // number of clientFor() dials performed by the adapter
}

func (f *fakeProctorClient) Approve(_ context.Context, p proctorclient.ApproveParams) (*egressv1.ApproveResponse, error) {
	f.approves = append(f.approves, p)
	if f.approveErr != nil {
		return nil, f.approveErr
	}
	return f.approveResp, nil
}

func (f *fakeProctorClient) Deny(_ context.Context, p proctorclient.DenyParams) (*egressv1.DenyResponse, error) {
	f.denies = append(f.denies, p)
	if f.denyErr != nil {
		return nil, f.denyErr
	}
	return &egressv1.DenyResponse{}, nil
}

var rpcGrantGVR = schema.GroupVersionResource{
	Group:    "agentrunner.wrossmorrow.org",
	Version:  "v1alpha1",
	Resource: "egressgrants",
}

func rpcGrantObj(ns, name, state string) *unstructured.Unstructured {
	meta := map[string]any{"namespace": ns, "name": name, "creationTimestamp": "2026-12-09T10:00:00Z"}
	spec := map[string]any{"ttl": "48h", "requestedBy": "sandbox-ci"}
	if state != "" {
		spec["state"] = state
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "agentrunner.wrossmorrow.org/v1alpha1",
		"kind":       "EgressGrant",
		"metadata":   meta,
		"spec":       spec,
	}}
}

// newRPCTestServer builds a Server with the EgressGrant surface backed by a
// fake dynamic client and the decision seam swapped to an rpcEgressDecider
// whose dial returns the stubbed proctor client (issue #389).
func newRPCTestServer(t *testing.T, fc *fakeProctorClient, ttl time.Duration, objs ...runtime.Object) *Server {
	t.Helper()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{rpcGrantGVR: "EgressGrantList"},
		objs...,
	)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{
		Store:                 store,
		Auth:                  AuthConfig{Mode: "proxy-headers"},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun"},
	})
	st := srv.egressGrants
	if st == nil {
		t.Fatal("egress grant store not wired")
	}
	d := newRPCProctorDecider("proctor.invalid:8443", "/ca.crt", "/token", ttl, func(ctx context.Context, ns, name string) (EgressGrant, error) {
		return st.getEgressGrant(ctx, ns, name)
	})
	d.dial = func(context.Context) (proctorClient, error) {
		fc.dials++
		return fc, nil
	}
	st.decider = d
	return srv
}

func rpcGrantPost(t *testing.T, h http.Handler, target, user string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader("{}"))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	if user != "" {
		req.Header.Set("X-Forwarded-User", user)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var body map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec, body
}

// TestEgressGrantRPCApproveSucceeds proves the rpc decision path routes the
// approval through proctorclient with the authenticated identity as
// ApprovedBy, Source "hub:"+actor, and the configured TTL, then answers 200
// with the post-decision grant view. The dial is lazy: it happens on the
// first decision and is reused after that.
func TestEgressGrantRPCApproveSucceeds(t *testing.T) {
	t.Parallel()
	fc := &fakeProctorClient{approveResp: &egressv1.ApproveResponse{}}
	srv := newRPCTestServer(t, fc, 24*time.Hour, rpcGrantObj("agentrun", "escalation-1", "pending"))
	h := srv.Routes()

	rec, body := rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", "alice")
	if rec.Code != http.StatusOK {
		t.Fatalf("approve status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != true {
		t.Fatalf("approve body = %v", body)
	}
	if len(fc.approves) != 1 {
		t.Fatalf("Approve calls = %d, want 1", len(fc.approves))
	}
	p := fc.approves[0]
	if p.EscalationRef != "agentrun/escalation-1" || p.ApprovedBy != "alice" || p.Source != "hub:alice" {
		t.Fatalf("Approve params = %+v, want ref/actor/hub-scoped source", p)
	}
	if p.TTL != 24*time.Hour {
		t.Fatalf("Approve TTL = %s, want the configured 24h", p.TTL)
	}

	// Second decision reuses the cached channel: no second dial.
	fc2 := fc
	rec, _ = rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", "bob")
	if rec.Code != http.StatusOK {
		t.Fatalf("second approve status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	if fc2.dials != 1 {
		t.Fatalf("dials = %d, want 1 (client must be reused)", fc2.dials)
	}
	if fc2.approves[1].ApprovedBy != "bob" || fc2.approves[1].Source != "hub:bob" {
		t.Fatalf("second Approve params = %+v, want bob attribution", fc2.approves[1])
	}
}

// TestEgressGrantRPCRepeatApproveIsOK proves the idempotent repeat approve
// (proctor answers AlreadyApproved) maps onto 200, never an error.
func TestEgressGrantRPCRepeatApproveIsOK(t *testing.T) {
	t.Parallel()
	fc := &fakeProctorClient{approveResp: &egressv1.ApproveResponse{AlreadyApproved: true}}
	srv := newRPCTestServer(t, fc, 4*time.Hour, rpcGrantObj("agentrun", "escalation-1", "approved"))
	h := srv.Routes()

	rec, body := rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", "alice")
	if rec.Code != http.StatusOK {
		t.Fatalf("repeat approve status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != true {
		t.Fatalf("repeat approve body = %v, want success:true", body)
	}
}

// TestEgressGrantRPCRepeatDenyIsOK proves repeat denies (idempotent OK per
// the proctor contract) answer 200 and route through Deny with the actor.
func TestEgressGrantRPCRepeatDenyIsOK(t *testing.T) {
	t.Parallel()
	fc := &fakeProctorClient{}
	srv := newRPCTestServer(t, fc, 24*time.Hour, rpcGrantObj("agentrun", "escalation-1", "denied"))
	h := srv.Routes()

	rec, body := rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/deny", "alice")
	if rec.Code != http.StatusOK {
		t.Fatalf("repeat deny status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != true {
		t.Fatalf("repeat deny body = %v", body)
	}
	if len(fc.denies) != 1 || fc.denies[0].DeniedBy != "alice" || fc.denies[0].EscalationRef != "agentrun/escalation-1" {
		t.Fatalf("Deny params = %+v, want actor attribution", fc.denies)
	}
}

// TestEgressGrantRPCPermissionDeniedIs403 proves the proctor's per-RPC
// SubjectAccessReview refusal maps onto 403 naming the missing verb
// (approve for approve, deny for deny).
func TestEgressGrantRPCPermissionDeniedIs403(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ decision, verb string }{
		{"approve", "approve"},
		{"deny", "deny"},
	} {
		t.Run(tc.decision, func(t *testing.T) {
			t.Parallel()
			fc := &fakeProctorClient{
				approveErr: status.Error(codes.PermissionDenied, "egressgrants is forbidden: SubjectAccessReview denied"),
				denyErr:    status.Error(codes.PermissionDenied, "egressgrants is forbidden: SubjectAccessReview denied"),
			}
			srv := newRPCTestServer(t, fc, 24*time.Hour, rpcGrantObj("agentrun", "escalation-1", "pending"))
			h := srv.Routes()

			rec, body := rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/"+tc.decision, "alice")
			if rec.Code != http.StatusForbidden {
				t.Fatalf("%s status = %d, want 403 (body=%s)", tc.decision, rec.Code, rec.Body.String())
			}
			if body["success"] != false {
				t.Fatalf("%s body = %v, want success:false", tc.decision, body)
			}
			msg, _ := body["error"].(string)
			if !strings.Contains(msg, tc.verb) {
				t.Fatalf("%s error %q must name the %q verb", tc.decision, msg, tc.verb)
			}
		})
	}
}

// TestEgressGrantRPCFailedPreconditionOnDecidedIs409 proves a
// FailedPrecondition on an already-decided target re-reads the CR and
// answers the clean terminal 409 — the same shape the patch path uses —
// while a FailedPrecondition on a still-pending target (e.g. a covering
// denial) stays a 502.
func TestEgressGrantRPCFailedPreconditionOnDecidedIs409(t *testing.T) {
	t.Parallel()
	fc := &fakeProctorClient{
		approveErr: status.Error(codes.FailedPrecondition, "escalation agentrun/escalation-1 is approved; approvals are terminal"),
	}
	srv := newRPCTestServer(t, fc, 24*time.Hour, rpcGrantObj("agentrun", "escalation-1", "approved"))
	// Simulate the CR flipping to approved between the list and this RPC:
	// the pre-stored object is pending, the re-read must observe approved.
	dyn := srv.egressGrants.dyn.(*dynamicfake.FakeDynamicClient)
	dyn.PrependReactor("get", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, rpcGrantObj("agentrun", "escalation-1", "approved"), nil
	})
	h := srv.Routes()

	rec, body := rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", "alice")
	if rec.Code != http.StatusConflict {
		t.Fatalf("decided-target approve status = %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != false {
		t.Fatalf("decided-target approve body = %v, want success:false", body)
	}

	// A covering denial (target still pending): FailedPrecondition stays a
	// 502 — nothing terminal to report.
	dyn.PrependReactor("get", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, rpcGrantObj("agentrun", "escalation-1", "pending"), nil
	})
	rec, body = rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", "alice")
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("pending-target FailedPrecondition status = %d, want 502 (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != false {
		t.Fatalf("pending-target FailedPrecondition body = %v, want success:false", body)
	}
}

// TestEgressGrantRPCUnauthenticatedIs502WithRetryHint proves an expired /
// rejected projected token answers 502 (never a phantom success) and the
// error carries the token-retry hint.
func TestEgressGrantRPCUnauthenticatedIs502WithRetryHint(t *testing.T) {
	t.Parallel()
	fc := &fakeProctorClient{approveErr: status.Error(codes.Unauthenticated, "TokenReview rejected the bearer token")}
	srv := newRPCTestServer(t, fc, 24*time.Hour, rpcGrantObj("agentrun", "escalation-1", "pending"))
	h := srv.Routes()

	rec, body := rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", "alice")
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("Unauthenticated approve status = %d, want 502 (body=%s)", rec.Code, rec.Body.String())
	}
	if body["success"] != false {
		t.Fatalf("Unauthenticated approve body = %v, want success:false", body)
	}
	msg, _ := body["error"].(string)
	if !strings.Contains(strings.ToLower(msg), "token") || !strings.Contains(strings.ToLower(msg), "retry") {
		t.Fatalf("Unauthenticated error %q must carry a token-retry hint", msg)
	}
}

// TestEgressGrantRPCDialFailureIsNotDecided proves the lazy dial failing
// (no reachable proctor / missing CA+token files) answers a clean 502 with
// "not decided" semantics — never a panic and never a phantom success — and
// the failed dial is not cached (the next decision retries).
func TestEgressGrantRPCDialFailureIsNotDecided(t *testing.T) {
	t.Parallel()
	srv := newRPCTestServer(t, nil, 24*time.Hour, rpcGrantObj("agentrun", "escalation-1", "pending"))
	d := srv.egressGrants.decider.(*rpcEgressDecider)
	d.dial = func(context.Context) (proctorClient, error) {
		return nil, errors.New("proctorclient: read bearer token file \"/token\": no such file")
	}
	h := srv.Routes()

	for i := 0; i < 2; i++ {
		rec, body := rpcGrantPost(t, h, "/api/egress-grants/agentrun/escalation-1/approve", "alice")
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("dial-failure approve status = %d, want 502 (body=%s)", rec.Code, rec.Body.String())
		}
		if body["success"] != false {
			t.Fatalf("dial-failure approve body = %v, want success:false", body)
		}
		msg, _ := body["error"].(string)
		if !strings.Contains(msg, "not decided") {
			t.Fatalf("dial-failure error %q must state the grant was not decided", msg)
		}
	}

	// The default dial (a real proctorclient.Dial) against missing CA/token
	// files must fail the same way — clean error, no panic (the manual
	// sanity shape from issue #389: rpc mode with no reachable proctor).
	fc := &fakeProctorClient{}
	srv2 := newRPCTestServer(t, fc, 24*time.Hour, rpcGrantObj("agentrun", "escalation-2", "pending"))
	d2 := srv2.egressGrants.decider.(*rpcEgressDecider)
	d2.caFile = "/nonexistent/proctor-ca.crt"
	d2.tokenFile = "/nonexistent/proctor-token"
	d2.dial = func(ctx context.Context) (proctorClient, error) {
		c, err := proctorclient.Dial(ctx, "127.0.0.1:1", d2.caFile, d2.tokenFile)
		if err != nil {
			return nil, err
		}
		return c, nil
	}
	rec2, body2 := rpcGrantPost(t, srv2.Routes(), "/api/egress-grants/agentrun/escalation-2/approve", "alice")
	if rec2.Code != http.StatusBadGateway {
		t.Fatalf("real-dial failure status = %d, want 502 (body=%s)", rec2.Code, rec2.Body.String())
	}
	if body2["success"] != false {
		t.Fatalf("real-dial failure body = %v, want success:false", body2)
	}
}

// TestEgressGrantRPCTTLBounds proves the adapter validates the TTL up front
// (1s and 168h accepted; sub-second and over-MaxTTL rejected before any RPC
// is issued — a rejected TTL never reaches the proctor).
func TestEgressGrantRPCTTLBounds(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		ttl     time.Duration
		wantErr bool
	}{
		{"one-second", time.Second, false},
		{"max-168h", proctorclient.MaxTTL, false},
		{"sub-second", 500 * time.Millisecond, true},
		{"zero", 0, true},
		{"over-max", proctorclient.MaxTTL + time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fc := &fakeProctorClient{approveResp: &egressv1.ApproveResponse{}}
			d := newRPCProctorDecider("proctor.invalid:8443", "/ca.crt", "/token", tc.ttl, nil)
			d.dial = func(context.Context) (proctorClient, error) { return fc, nil }
			_, err := d.DecideEgressGrant(ctx, "agentrun", "escalation-1", "approve", "alice")
			if tc.wantErr {
				if err == nil {
					t.Fatalf("TTL %s: want up-front rejection, got nil error", tc.ttl)
				}
				if len(fc.approves) != 0 {
					t.Fatalf("TTL %s: rejected TTL must never reach the proctor (Approve calls = %d)", tc.ttl, len(fc.approves))
				}
				return
			}
			if err != nil {
				t.Fatalf("TTL %s: unexpected error %v", tc.ttl, err)
			}
			if len(fc.approves) != 1 || fc.approves[0].TTL != tc.ttl {
				t.Fatalf("TTL %s: Approve params = %+v", tc.ttl, fc.approves)
			}
		})
	}
}

// TestEgressGrantRPCDecisionContextBounded proves every proctor RPC runs on
// a context carrying a deadline (issue #389 review): the hub's request
// context has no timeout, so a wedged proctor must not be able to hang a
// decision goroutine until TCP retransmit gives up.
func TestEgressGrantRPCDecisionContextBounded(t *testing.T) {
	t.Parallel()
	fc := &fakeProctorClient{approveResp: &egressv1.ApproveResponse{}}
	d := newRPCProctorDecider("proctor.invalid:8443", "/ca.crt", "/token", 24*time.Hour, nil)
	var gotRemaining time.Duration
	var sawDeadline bool
	d.dial = func(context.Context) (proctorClient, error) {
		return deadlineCapturingProctorClient{proctorClient: fc,
			sawDeadline: &sawDeadline, remaining: &gotRemaining}, nil
	}
	if _, err := d.DecideEgressGrant(context.Background(), "agentrun", "escalation-1", "approve", "alice"); err != nil {
		t.Fatalf("approve: unexpected error %v", err)
	}
	if !sawDeadline {
		t.Fatal("proctor RPC must run on a context with a deadline")
	}
	if gotRemaining <= 0 || gotRemaining > egressRPCDecisionTimeout {
		t.Fatalf("RPC deadline remaining = %s, want within (0, %s]", gotRemaining, egressRPCDecisionTimeout)
	}
}

// deadlineCapturingProctorClient records the deadline of the context its
// RPCs are invoked with.
type deadlineCapturingProctorClient struct {
	proctorClient
	sawDeadline *bool
	remaining   *time.Duration
}

func (c deadlineCapturingProctorClient) Approve(ctx context.Context, p proctorclient.ApproveParams) (*egressv1.ApproveResponse, error) {
	if dl, ok := ctx.Deadline(); ok {
		*c.sawDeadline = true
		*c.remaining = time.Until(dl)
	}
	return c.proctorClient.Approve(ctx, p)
}

// TestEgressGrantRPCWedgedDialIsBounded proves a blackholed proctor (the
// blocking dial never completes) fails the decision as a fast, clean 502 —
// "not decided", DeadlineExceeded underneath — instead of wedging the
// handler and every concurrent decision queued behind the dial mutex.
func TestEgressGrantRPCWedgedDialIsBounded(t *testing.T) {
	t.Parallel()
	srv := newRPCTestServer(t, &fakeProctorClient{}, 24*time.Hour, rpcGrantObj("agentrun", "escalation-1", "pending"))
	d := srv.egressGrants.decider.(*rpcEgressDecider)
	d.rpcTimeout = 50 * time.Millisecond // shorten the default 15s bound for the test
	d.dial = func(ctx context.Context) (proctorClient, error) {
		<-ctx.Done() // simulate a blackholed proctor: dial blocks past any liveness
		return nil, ctx.Err()
	}
	start := time.Now()
	_, err := d.DecideEgressGrant(context.Background(), "agentrun", "escalation-1", "approve", "alice")
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("wedged dial took %s; decision must fail fast on the bounded context", elapsed)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wedged dial error = %v, want context.DeadlineExceeded underneath", err)
	}
	if !strings.Contains(err.Error(), "not decided") {
		t.Fatalf("wedged dial error %q must state the grant was not decided", err)
	}
}

// TestEgressGrantRPCUnknownDecisionRejected proves the adapter refuses
// decisions other than approve/deny without dialing the proctor.
func TestEgressGrantRPCUnknownDecisionRejected(t *testing.T) {
	t.Parallel()
	d := newRPCProctorDecider("proctor.invalid:8443", "/ca.crt", "/token", 24*time.Hour, nil)
	d.dial = func(context.Context) (proctorClient, error) {
		t.Fatal("unknown decision must not dial the proctor")
		return nil, nil
	}
	if _, err := d.DecideEgressGrant(context.Background(), "agentrun", "escalation-1", "maybe", "alice"); err == nil {
		t.Fatal("unknown decision must be rejected")
	}
}

// TestEgressGrantRPCFailedReReadStillSucceeds proves a committed decision
// never fails because of a broken post-decision re-read: the response
// degrades to the committed state instead of reporting the approval as
// failed (fail-closed applies to errors, not view rendering).
func TestEgressGrantRPCFailedReReadStillSucceeds(t *testing.T) {
	t.Parallel()
	fc := &fakeProctorClient{approveResp: &egressv1.ApproveResponse{}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{rpcGrantGVR: "EgressGrantList"},
		rpcGrantObj("agentrun", "escalation-1", "pending"),
	)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{
		Store:                 store,
		Auth:                  AuthConfig{Mode: "proxy-headers"},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun"},
	})
	st := srv.egressGrants
	d := newRPCProctorDecider("proctor.invalid:8443", "/ca.crt", "/token", 24*time.Hour, st.getEgressGrant)
	d.dial = func(context.Context) (proctorClient, error) { return fc, nil }
	st.decider = d
	dyn.PrependReactor("get", "egressgrants", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("transient api read failure")
	})

	rec, body := rpcGrantPost(t, srv.Routes(), "/api/egress-grants/agentrun/escalation-1/approve", "alice")
	if rec.Code != http.StatusOK {
		t.Fatalf("approve with broken re-read status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	grant, _ := body["grant"].(map[string]any)
	if grant["state"] != "approved" || grant["approvedBy"] != "alice" {
		t.Fatalf("degraded grant view = %v, want the committed approved/alice state", grant)
	}
}

// TestEgressGrantPatchPathUnchangedBySeam proves the decision seam defaults
// to the store's JSON-patch path: with no rpc decider wired, decisions still
// patch the CR (test-precondition on /spec/state) and never talk to a
// proctor — byte-identical behavior to the pre-#389 path.
func TestEgressGrantPatchPathUnchangedBySeam(t *testing.T) {
	t.Parallel()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{rpcGrantGVR: "EgressGrantList"},
		rpcGrantObj("agentrun", "escalation-1", "pending"),
	)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{
		Store:                 store,
		Auth:                  AuthConfig{Mode: "proxy-headers"},
		EgressGrantClient:     dyn,
		EgressGrantNamespaces: []string{"agentrun"},
	})
	if srv.egressGrants.decider != nil {
		t.Fatal("default mode must not wire an rpc decider")
	}

	rec, body := rpcGrantPost(t, srv.Routes(), "/api/egress-grants/agentrun/escalation-1/approve", "alice")
	if rec.Code != http.StatusOK {
		t.Fatalf("default-approve status = %d (body=%s)", rec.Code, rec.Body.String())
	}
	grant, _ := body["grant"].(map[string]any)
	if grant["state"] != "approved" || grant["approvedBy"] != "alice" {
		t.Fatalf("patched grant = %v", grant)
	}
	var sawPatch bool
	for _, a := range dyn.Actions() {
		pa, ok := a.(k8stesting.PatchAction)
		if !ok {
			continue
		}
		if pa.GetPatchType() != types.JSONPatchType {
			t.Fatalf("patch type = %q", pa.GetPatchType())
		}
		sawPatch = true
		var ops []struct {
			Op    string `json:"op"`
			Path  string `json:"path"`
			Value any    `json:"value"`
		}
		if err := json.Unmarshal(pa.GetPatch(), &ops); err != nil {
			t.Fatal(err)
		}
		if len(ops) == 0 || ops[0].Op != "test" || ops[0].Path != "/spec/state" || ops[0].Value != "pending" {
			t.Fatalf("patch must open with a pending test precondition: %s", pa.GetPatch())
		}
	}
	if !sawPatch {
		t.Fatal("no patch action recorded on the default path")
	}
}
