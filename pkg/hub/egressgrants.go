package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	egressv1 "github.com/wrossmorrow/github-agent-runner/addons/egress-proctor/gen/egress/v1"
	"github.com/wrossmorrow/github-agent-runner/addons/egress-proctor/pkg/proctorclient"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// EgressGrant CR coordinates (wrossmorrow/github-agent-runner
// agentrunner.wrossmorrow.org/v1alpha1). The hub decodes these objects as
// unstructured — it never imports upstream Go types and never writes the
// grant lifecycle: the hub is not the grant writer. A denied sandbox host
// records a pending EgressGrant (spec.state=pending with empty
// spec.approvedBy, never enforced); the hub's job is the read/approve
// surface only.
const (
	EgressGrantAPIGroup   = "agentrunner.wrossmorrow.org"
	EgressGrantAPIVersion = "v1alpha1"
	EgressGrantResource   = "egressgrants"
)

var egressGrantGVR = schema.GroupVersionResource{
	Group:    EgressGrantAPIGroup,
	Version:  EgressGrantAPIVersion,
	Resource: EgressGrantResource,
}

// errEgressGrantTerminal reports an approve/deny attempt against a grant
// whose spec.state is already approved or denied: terminal states are only
// exited by delete (upstream CEL state machine), so the hub refuses with 409.
var errEgressGrantTerminal = errors.New("egress grant is no longer pending")

// errEgressGrantCRDNotFound reports that every configured namespace failed
// to list EgressGrant CRs with a NotFound/NoMatch error — the shape the
// API server returns when the EgressGrant CRD is not installed at all
// (clusters without the CRD — e.g. static Envoy mode). The handler soft-disables the surface (200 with
// enabled=false) instead of 502-ing, so the UI cleanly latches the panel
// closed rather than retrying every event against a persistent 502.
var errEgressGrantCRDNotFound = errors.New("egressgrant CRD is not installed on this cluster")

// errEgressGrantRBAC reports that the proctor's per-RPC
// SubjectAccessReview refused the hub's ServiceAccount for the approve/deny
// verb: the handler answers 403 naming the missing verb (issue #389).
var errEgressGrantRBAC = errors.New("egress grant decision not permitted")

// errEgressGrantProctorAuth reports that the proctor rejected the hub's
// projected ServiceAccount token (gRPC Unauthenticated). The token file is
// re-read on every RPC, so kubelet's rotation heals this on retry; the
// handler surfaces it as 502 with a retry hint (issue #389).
var errEgressGrantProctorAuth = errors.New("proctor rejected the hub's credentials")

// egressGrantDecider is the decision seam (issue #389) behind
// handleEgressGrantDecision: today's RFC 6902 JSON-patch path
// (*egressGrantStore.DecideEgressGrant) implements it, and the proctor RPC
// adapter (rpcEgressDecider) is the alternative wired by
// --k8s-egress-proctor-approvals=rpc. Every implementation must treat
// failures as "not decided": never return a success alongside an error.
type egressGrantDecider interface {
	DecideEgressGrant(ctx context.Context, namespace, name, decision, actor string) (EgressGrant, error)
}

var _ egressGrantDecider = (*egressGrantStore)(nil)

// EgressGrant is the hub-facing view of one EgressGrant CR. Spec fields are
// the committed grant state (status is observation only per the CRD).
// ExpiresAt is derived, not stored: spec.approvedAt anchors the TTL
// (approvedAt + spec.ttl), falling back to creationTimestamp for approved
// CRs predating the approvedAt field — matching enforcement.
type EgressGrant struct {
	Namespace           string   `json:"namespace"`
	Name                string   `json:"name"`
	Hosts               []string `json:"hosts,omitempty"`
	AdminOnlyHosts      []string `json:"adminOnlyHosts,omitempty"`
	RequestedBy         string   `json:"requestedBy,omitempty"`
	Reason              string   `json:"reason,omitempty"`
	Source              string   `json:"source,omitempty"`
	State               string   `json:"state"`
	ApprovedBy          string   `json:"approvedBy,omitempty"`
	ApprovedAt          string   `json:"approvedAt,omitempty"`
	ScopeServiceAccount string   `json:"scopeServiceAccount,omitempty"`
	TTL                 string   `json:"ttl,omitempty"`
	ExpiresAt           string   `json:"expiresAt,omitempty"`
	CreatedAt           string   `json:"createdAt,omitempty"`
}

// parseEgressGrant decodes an unstructured EgressGrant CR into the hub view.
// Tolerant of missing/odd fields (a malformed TTL simply leaves ExpiresAt
// empty rather than dropping the grant from the list).
func parseEgressGrant(u unstructured.Unstructured) (EgressGrant, error) {
	g := EgressGrant{
		Namespace: u.GetNamespace(),
		Name:      u.GetName(),
		State:     "pending", // CRD default; absent state on a stored object means pending
		CreatedAt: u.GetCreationTimestamp().Format(time.RFC3339),
	}
	spec, ok := u.Object["spec"].(map[string]any)
	if !ok {
		return g, fmt.Errorf("egressgrant %s/%s has no spec", g.Namespace, g.Name)
	}
	str := func(key string) string {
		// Dotted keys address nested fields (scope.serviceAccount).
		parts := strings.Split(key, ".")
		v, _, _ := unstructured.NestedString(spec, parts...)
		return strings.TrimSpace(v)
	}
	hosts, _, _ := unstructured.NestedStringSlice(spec, "hosts", "agentJustifiable")
	adminOnly, _, _ := unstructured.NestedStringSlice(spec, "hosts", "adminOnly")
	g.Hosts = hosts
	g.AdminOnlyHosts = adminOnly
	g.RequestedBy = str("requestedBy")
	g.Reason = str("reason")
	g.Source = str("source")
	g.ApprovedBy = str("approvedBy")
	g.ApprovedAt = str("approvedAt")
	g.TTL = str("ttl")
	g.ScopeServiceAccount = str("scope.serviceAccount")
	if s := str("state"); s != "" {
		g.State = s
	}
	if g.State == "" {
		g.State = "pending"
	}
	// Derived expiry: approvedAt (creationTimestamp fallback for approved CRs
	// predating the field) + ttl.
	var anchor time.Time
	if t, err := time.Parse(time.RFC3339, g.ApprovedAt); err == nil {
		anchor = t
	} else if t, err := time.Parse(time.RFC3339, g.CreatedAt); err == nil {
		anchor = t
	}
	if ttl, err := time.ParseDuration(g.TTL); err == nil && !anchor.IsZero() {
		g.ExpiresAt = anchor.Add(ttl).UTC().Format(time.RFC3339)
	}
	return g, nil
}

// egressGrantStore is the hub's read/approve surface over EgressGrant CRs:
// it lists them through the dynamic client (same credentials/REST config as
// the typed clientset k8s.PodSpawner uses) and applies decisions with a
// merge patch. It never creates, extends, or deletes grants — upstream owns
// the grant lifecycle; the hub only transitions pending -> approved/denied.
type egressGrantStore struct {
	dyn        dynamic.Interface
	namespaces []string // namespaces listed by ListEgressGrants (issue #369: multiple, trimmed + deduped)

	// decider is the decision seam (issue #389): nil means the store's own
	// DecideEgressGrant JSON-patch path; --k8s-egress-proctor-approvals=rpc
	// replaces it with the proctorclient adapter.
	decider egressGrantDecider

	crdMissingOnce sync.Once // logs the missing-CRD diagnostic at most once per store
}

// decideEgressGrant routes one decision through the configured decider
// (issue #389), defaulting to the store's JSON-patch path.
func (st *egressGrantStore) decideEgressGrant(ctx context.Context, namespace, name, decision, actor string) (EgressGrant, error) {
	if st.decider != nil {
		return st.decider.DecideEgressGrant(ctx, namespace, name, decision, actor)
	}
	return st.DecideEgressGrant(ctx, namespace, name, decision, actor)
}

// getEgressGrant re-reads one grant CR (issue #389: the RPC path uses it to
// turn a FailedPrecondition on a decided/lapsed target into the terminal
// 409 view and to render the post-decision grant).
func (st *egressGrantStore) getEgressGrant(ctx context.Context, namespace, name string) (EgressGrant, error) {
	cur, err := st.dyn.Resource(egressGrantGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return EgressGrant{}, err
	}
	return parseEgressGrant(*cur.DeepCopy())
}

// normalizeEgressGrantNamespaces trims each entry, drops empties, and
// dedupes while preserving order.
func normalizeEgressGrantNamespaces(list []string) []string {
	var out []string
	seen := make(map[string]bool, len(list))
	for _, ns := range list {
		ns = strings.TrimSpace(ns)
		if ns == "" || seen[ns] {
			continue
		}
		seen[ns] = true
		out = append(out, ns)
	}
	return out
}

func newEgressGrantStore(dyn dynamic.Interface, namespaces []string) *egressGrantStore {
	return &egressGrantStore{dyn: dyn, namespaces: normalizeEgressGrantNamespaces(namespaces)}
}

// ListEgressGrants lists the EgressGrant CRs across every configured
// namespace (one List call per namespace, merged), oldest first. Called live
// per request (no informer cache): the hub is the control plane and the
// panel refreshes on demand, so a stale per-replica cache would only add
// failure modes.
//
// Fan-out is partial-tolerant (issue #369 review): a single unreachable or
// Forbidden namespace (RBAC not yet propagated, a deleted-but-still-
// configured namespace, a transient API error) must not hide pending
// escalations in the healthy namespaces — that failure is collected into
// errs ("ns: message") for the caller to surface, and the remaining
// namespaces are still listed. The decision endpoint's namespace pinning is
// unaffected: it pins to the configured set, not to listability.
//
// An error is returned only when every configured namespace fails, since
// then there is nothing to show and a clean 502 is the honest answer —
// unless every failure is a NotFound/NoMatch, in which case the EgressGrant
// CRD itself is absent (issue #381) and the error wraps
// errEgressGrantCRDNotFound so the handler soft-disables the surface.
func (st *egressGrantStore) ListEgressGrants(ctx context.Context) (grants []EgressGrant, errs []string, err error) {
	var out []EgressGrant
	failed := 0
	missingCRD := 0
	var firstNotFound error
	for _, ns := range st.namespaces {
		list, lerr := st.dyn.Resource(egressGrantGVR).Namespace(ns).List(ctx, metav1.ListOptions{})
		if lerr != nil {
			failed++
			if apierrors.IsNotFound(lerr) || meta.IsNoMatchError(lerr) {
				// Missing-CRD shape: hold the log line until we know this is
				// an all-namespaces case (or a partial one) so a cluster without
				// the CRD does not log the error on every poll (issue #381).
				missingCRD++
				if firstNotFound == nil {
					firstNotFound = lerr
				}
			} else {
				log.Printf("egressgrants: listing namespace %s: %v", ns, lerr)
			}
			errs = append(errs, fmt.Sprintf("%s: %v", ns, lerr))
			continue
		}
		for _, item := range list.Items {
			g, perr := parseEgressGrant(*item.DeepCopy())
			if perr != nil {
				log.Printf("egressgrants: skipping malformed grant %s/%s: %v", g.Namespace, g.Name, perr)
				continue
			}
			out = append(out, g)
		}
	}
	if failed == len(st.namespaces) {
		if missingCRD == failed {
			// All namespaces report NotFound/NoMatch: the CRD is not installed.
			// Log the diagnostic at most once per store, then signal the
			// sentinel so the handler answers 200 enabled=false.
			st.crdMissingOnce.Do(func() {
				log.Printf("egressgrants: %s.%s/%s not found on the cluster (CRD not installed); egress grants disabled: %v", EgressGrantAPIGroup, EgressGrantAPIVersion, EgressGrantResource, firstNotFound)
			})
			return nil, errs, fmt.Errorf("%w (%s): %w", errEgressGrantCRDNotFound, strings.Join(errs, "; "), firstNotFound)
		}
		return nil, errs, fmt.Errorf("list egressgrants: all %d configured namespaces failed (%s)", len(st.namespaces), strings.Join(errs, "; "))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt < out[j].CreatedAt
		}
		if out[i].Namespace != out[j].Namespace {
			return out[i].Namespace < out[j].Namespace
		}
		return out[i].Name < out[j].Name
	})
	return out, errs, nil
}

// jsonPatchOp is one RFC 6902 JSON Patch operation (the optimistic-
// concurrency primitive for decisions: a `test` op on /spec/state makes the
// pending check atomic with the transition instead of a Get→Patch TOCTOU).
type jsonPatchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

// DecideEgressGrant transitions one pending grant to approved/denied with an
// RFC 6902 JSON Patch and returns the updated grant view. Approved patches
// set spec.state=approved + spec.approvedBy + spec.approvedAt (all three are
// required together by the CRD's CEL rules when approved); denied patches
// set spec.state=denied only (approvedBy is CEL-forbidden on denied grants,
// so the actor is recorded in the hub log instead). Only ever patches —
// the hub must never create a grant.
//
// Concurrency: when the stored object carries spec.state (real clusters
// default it to "pending"), the patch opens with
// {"op":"test","path":"/spec/state","value":"pending"} so two concurrent
// reviewers can neither both transition the grant nor silently overwrite
// each other — the loser's patch fails atomically and is reported as a
// clean terminal-state (409) error. When spec.state is absent the `add` is
// itself the first pending→decided transition, so no precondition applies.
func (st *egressGrantStore) DecideEgressGrant(ctx context.Context, namespace, name, decision, actor string) (EgressGrant, error) {
	cur, err := st.dyn.Resource(egressGrantGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return EgressGrant{}, err
	}
	grant, perr := parseEgressGrant(*cur.DeepCopy())
	if perr != nil {
		return EgressGrant{}, perr
	}
	if grant.State != "pending" {
		return grant, fmt.Errorf("%w: %s/%s state is %q", errEgressGrantTerminal, namespace, name, grant.State)
	}
	rawState, hasState, _ := unstructured.NestedString(cur.Object, "spec", "state")
	ops := make([]jsonPatchOp, 0, 4)
	stateOp := "add" // absent state: the add is the first transition
	if hasState && strings.TrimSpace(rawState) == "pending" {
		ops = append(ops, jsonPatchOp{Op: "test", Path: "/spec/state", Value: "pending"})
		stateOp = "replace"
	}
	switch decision {
	case "approve":
		ops = append(ops,
			jsonPatchOp{Op: stateOp, Path: "/spec/state", Value: "approved"},
			jsonPatchOp{Op: "add", Path: "/spec/approvedBy", Value: actor},
			jsonPatchOp{Op: "add", Path: "/spec/approvedAt", Value: time.Now().UTC().Format(time.RFC3339)},
		)
	case "deny":
		ops = append(ops, jsonPatchOp{Op: stateOp, Path: "/spec/state", Value: "denied"})
	default:
		return EgressGrant{}, fmt.Errorf("unknown egress grant decision %q", decision)
	}
	body, merr := json.Marshal(ops)
	if merr != nil {
		return EgressGrant{}, merr
	}
	patched, err := st.dyn.Resource(egressGrantGVR).Namespace(namespace).Patch(ctx, name, types.JSONPatchType, body, metav1.PatchOptions{})
	if err != nil {
		// Lost the race (or the upstream rejected the transition): re-read so a
		// grant that left pending between the Get and this patch reports a
		// clean terminal-state error (409) instead of a raw validation/CEL
		// failure surfaced as 502.
		if latest, gerr := st.dyn.Resource(egressGrantGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{}); gerr == nil {
			if lg, perr := parseEgressGrant(*latest.DeepCopy()); perr == nil && lg.State != "pending" {
				return lg, fmt.Errorf("%w: %s/%s state is %q", errEgressGrantTerminal, namespace, name, lg.State)
			}
		}
		return EgressGrant{}, err
	}
	out, perr := parseEgressGrant(*patched.DeepCopy())
	if perr != nil {
		return EgressGrant{}, perr
	}
	log.Printf("egress grant %s/%s %s by %q", namespace, name, decision, actor)
	return out, nil
}

// listEgressGrantsResult is the shared listing outcome used by both the UI
// panel (GET /api/egress-grants) and the read-only list_egress_grants MCP
// tool (issue #460), so the two surfaces cannot drift.
type listEgressGrantsResult struct {
	Enabled bool          // false when the surface is unconfigured or the CRD is missing
	Grants  []EgressGrant // oldest first (may be empty)
	Errors  []string      // partial per-namespace listing failures (healthy namespaces still listed)
}

// listEgressGrantsSnapshot lists the EgressGrant CRs, soft-disabling
// (Enabled=false, no error) exactly like the nil-client path when the
// egress-grant surface is unconfigured (local spawner / no envoy egress
// stack) or the CRD is not installed (errEgressGrantCRDNotFound, issue
// #381), so callers hide their panel / answer an empty result instead of
// retrying against a persistent failure.
func (s *Server) listEgressGrantsSnapshot(ctx context.Context) (listEgressGrantsResult, error) {
	if s.egressGrants == nil {
		return listEgressGrantsResult{}, nil
	}
	grants, nsErrs, err := s.egressGrants.ListEgressGrants(ctx)
	if errors.Is(err, errEgressGrantCRDNotFound) {
		// CRD not installed (issue #381): soft-disable exactly like the
		// nil-client path so the UI hides the panel and stops polling.
		return listEgressGrantsResult{}, nil
	}
	if err != nil {
		return listEgressGrantsResult{}, err
	}
	if grants == nil {
		grants = []EgressGrant{}
	}
	return listEgressGrantsResult{Enabled: true, Grants: grants, Errors: nsErrs}, nil
}

// handleListEgressGrants answers GET /api/egress-grants via the shared
// listEgressGrantsSnapshot listing (same helper backs the MCP
// list_egress_grants tool, issue #460). The decision actions stay on
// POST /api/egress-grants/{ns}/{name}/approve|deny and answer 404 when the
// surface is disabled.
func (s *Server) handleListEgressGrants(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		// Unmapped cluster-wide listing: admin-only under repo-scope
		// enforcement (issue #583); decisions keep their per-grant repo gate.
		return
	}
	res, err := s.listEgressGrantsSnapshot(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if !res.Enabled {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "grants": []EgressGrant{}})
		return
	}
	resp := map[string]any{"enabled": true, "grants": res.Grants}
	// Partial failure indicator: which configured namespaces could not be
	// listed this round. The UI surfaces it so operators know the panel may
	// be missing escalations even though healthy namespaces rendered.
	if len(res.Errors) > 0 {
		resp["namespaceErrors"] = res.Errors
	}
	writeJSON(w, http.StatusOK, resp)
}

// proctorClient is the pkg/proctorclient surface the RPC decider needs
// (*proctorclient.Client satisfies it); the seam lets unit tests stub the
// proctor without a live server (issue #389).
type proctorClient interface {
	Approve(ctx context.Context, p proctorclient.ApproveParams) (*egressv1.ApproveResponse, error)
	Deny(ctx context.Context, p proctorclient.DenyParams) (*egressv1.DenyResponse, error)
}

// rpcEgressDecider applies decisions through the central proctor's
// EgressService Approve/Deny RPCs (github-agent-runner
// addons/egress-proctor v0.8.0 pkg/proctorclient) instead of JSON-patching the CR directly
// (--k8s-egress-proctor-approvals=rpc, issue #389). The TLS channel is
// dialed lazily on the first decision and reused after that; a failed dial
// is never cached, so a proctor that comes up later heals on retry.
//
// Fail-closed: every client error is reported as "not decided" and mapped
// onto the existing HTTP contract —
//
//   - repeat Approve (ApproveResponse.AlreadyApproved) / repeat Deny
//     (idempotent OK) → success;
//   - FailedPrecondition on a decided/lapsed target → re-read; a terminal
//     state becomes errEgressGrantTerminal (409);
//   - PermissionDenied → errEgressGrantRBAC (403, naming the verb);
//   - Unauthenticated → errEgressGrantProctorAuth (502, token-retry hint).
//
// Successes re-read the grant so the HTTP contract still answers with the
// grant view; a failed re-read only degrades the view (the decision is
// already committed), never the outcome.
type rpcEgressDecider struct {
	addr       string
	caFile     string
	tokenFile  string
	ttl        time.Duration
	rpcTimeout time.Duration
	read       func(ctx context.Context, namespace, name string) (EgressGrant, error)
	dial       func(ctx context.Context) (proctorClient, error)

	mu     sync.Mutex
	client proctorClient
}

// egressRPCDecisionTimeout bounds one proctor decision round trip (dial +
// RPC + re-read). The HTTP handler's request context has no deadline (no
// server timeouts are configured), and clientFor holds the dial mutex
// across the blocking dial: a blackholed proctor (NetworkPolicy drops
// instead of rejects) would otherwise wedge every decision goroutine for
// TCP-retransmit minutes and serialize all concurrent decisions behind the
// mutex. Bounding the context makes that failure mode a clean, fast 502.
const egressRPCDecisionTimeout = 15 * time.Second

var _ egressGrantDecider = (*rpcEgressDecider)(nil)

// newRPCProctorDecider builds the adapter; dial defaults to a real
// proctorclient.Dial against (addr, caFile, tokenFile).
func newRPCProctorDecider(addr, caFile, tokenFile string, ttl time.Duration, read func(ctx context.Context, namespace, name string) (EgressGrant, error)) *rpcEgressDecider {
	return &rpcEgressDecider{
		addr:       addr,
		caFile:     caFile,
		tokenFile:  tokenFile,
		ttl:        ttl,
		rpcTimeout: egressRPCDecisionTimeout,
		read:       read,
		dial: func(ctx context.Context) (proctorClient, error) {
			c, err := proctorclient.Dial(ctx, addr, caFile, tokenFile)
			if err != nil {
				return nil, err
			}
			return c, nil
		},
	}
}

// clientFor returns the cached proctor client, dialing once on first use.
func (d *rpcEgressDecider) clientFor(ctx context.Context) (proctorClient, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.client != nil {
		return d.client, nil
	}
	c, err := d.dial(ctx)
	if err != nil {
		return nil, err
	}
	d.client = c
	return c, nil
}

// DecideEgressGrant routes one decision through the proctor RPCs. The
// approval TTL is validated up front (whole seconds, proctorclient's
// 1s–MaxTTL bound) so a misconfigured hub fails locally before burning an
// RPC; the dial itself fails the decision (502) when no proctor is
// reachable — never a phantom success.
func (d *rpcEgressDecider) DecideEgressGrant(ctx context.Context, namespace, name, decision, actor string) (EgressGrant, error) {
	// Bound the proctor round trip: a wedged dial or RPC fails the decision
	// as a clean 502 instead of hanging the handler (and every decision
	// queued behind the dial mutex) until TCP gives up.
	timeout := d.rpcTimeout
	if timeout <= 0 {
		timeout = egressRPCDecisionTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if d.ttl < time.Second || d.ttl > proctorclient.MaxTTL {
		return EgressGrant{}, fmt.Errorf("egress grant TTL %s out of range (want 1s..%s)", d.ttl, proctorclient.MaxTTL)
	}
	if decision != "approve" && decision != "deny" {
		return EgressGrant{}, fmt.Errorf("unknown egress grant decision %q", decision)
	}
	client, err := d.clientFor(ctx)
	if err != nil {
		return EgressGrant{}, fmt.Errorf("egress grant proctor channel unavailable (grant not decided): %w", err)
	}
	ref := namespace + "/" + name
	switch decision {
	case "approve":
		resp, err := client.Approve(ctx, proctorclient.ApproveParams{
			EscalationRef: ref,
			ApprovedBy:    actor,
			TTL:           d.ttl,
			Source:        "hub:" + actor,
		})
		if err != nil {
			return d.mapProctorError(ctx, err, namespace, name, decision, ref)
		}
		if resp != nil && resp.AlreadyApproved {
			// Idempotent repeat approve: another reviewer won the race, but
			// the outcome this user asked for holds — 200 with the grant view.
			log.Printf("egress grant %s approve already recorded; proctor reports idempotent success", ref)
			return d.postDecisionView(ctx, namespace, name, "approved", actor)
		}
		log.Printf("egress grant %s approved via proctor RPC by %q", ref, actor)
		return d.postDecisionView(ctx, namespace, name, "approved", actor)
	default: // "deny"
		if _, err := client.Deny(ctx, proctorclient.DenyParams{
			EscalationRef: ref,
			DeniedBy:      actor,
			Reason:        "hub:" + actor,
		}); err != nil {
			return d.mapProctorError(ctx, err, namespace, name, decision, ref)
		}
		// Repeat denies are idempotent OK per proctorclient; the fallthrough
		// 200 covers both fresh and repeat denials.
		log.Printf("egress grant %s denied via proctor RPC by %q", ref, actor)
		return d.postDecisionView(ctx, namespace, name, "denied", actor)
	}
}

// postDecisionView re-reads the committed grant for the 200 response. A
// failed re-read only degrades the view to the state this call committed
// (the decision is already durable server-side); it never fails the
// decision.
func (d *rpcEgressDecider) postDecisionView(ctx context.Context, namespace, name, state, actor string) (EgressGrant, error) {
	if d.read != nil {
		if g, err := d.read(ctx, namespace, name); err == nil {
			return g, nil
		} else {
			log.Printf("egressgrants: post-decision re-read of %s/%s failed (%v); answering with the committed state", namespace, name, err)
		}
	}
	g := EgressGrant{Namespace: namespace, Name: name, State: state}
	if state == "approved" {
		g.ApprovedBy = actor
	}
	return g, nil
}

// mapProctorError classifies a proctorclient error via proctorclient.Code
// and maps it onto the hub's HTTP contract (issue #389). FailedPrecondition
// on a decided/lapsed target re-reads the CR so the clean terminal state
// becomes the 409 sentinel instead of a generic 502; PermissionDenied names
// the missing approve/deny verb; Unauthenticated carries the token-retry
// hint. Anything else (InvalidArgument, Internal, a dial/credential error)
// passes through untouched and answers 502.
func (d *rpcEgressDecider) mapProctorError(ctx context.Context, err error, namespace, name, decision, ref string) (EgressGrant, error) {
	verb := "deny"
	if decision == "approve" {
		verb = "approve"
	}
	switch proctorclient.Code(err) {
	case codes.FailedPrecondition:
		// The proctor refused the transition: the target is decided/lapsed
		// (or covered by a covering denial). Re-read so a terminal state
		// reports the clean 409 shape the patch path already uses.
		if d.read != nil {
			if g, rerr := d.read(ctx, namespace, name); rerr == nil && g.State != "pending" {
				return g, fmt.Errorf("%w: %s state is %q", errEgressGrantTerminal, ref, g.State)
			}
		}
		return EgressGrant{}, err
	case codes.PermissionDenied:
		return EgressGrant{}, fmt.Errorf("%w: hub service account needs the %q verb on %s egressgrants: %w", errEgressGrantRBAC, verb, EgressGrantAPIGroup, err)
	case codes.Unauthenticated:
		return EgressGrant{}, fmt.Errorf("%w: the projected proctor token was rejected; the hub re-reads the token file on every RPC, so retrying picks up kubelet's rotation: %w", errEgressGrantProctorAuth, err)
	default:
		return EgressGrant{}, err
	}
}

// handleEgressGrantDecision returns the POST handler for one decision
// ("approve" | "deny") on /api/egress-grants/{ns}/{name}/{decision}. The
// route rides the public (auth-gated) mux; an authenticated Identity is
// required so every approval is attributable — the resolved user (or email
// fallback) becomes spec.approvedBy.
func (s *Server) handleEgressGrantDecision(decision string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.egressGrants == nil {
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": "egress grants are not enabled on this hub"})
			return
		}
		ns := strings.TrimSpace(r.PathValue("ns"))
		name := strings.TrimSpace(r.PathValue("name"))
		if ns == "" || name == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "missing grant namespace or name"})
			return
		}
		// Pin the decision surface to the configured namespaces: the list
		// endpoint (and the UI) only expose EgressGrantNamespaces, so the
		// API surface must match even if the hub's Role is ever widened.
		if !slices.Contains(s.egressGrants.namespaces, ns) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "grant namespace is not managed by this hub"})
			return
		}
		actor := ""
		if id, ok := IdentityFromContext(r.Context()); ok {
			actor = strings.TrimSpace(id.User)
			if actor == "" {
				actor = strings.TrimSpace(id.Email)
			}
		}
		if actor == "" {
			writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": "egress grant actions require an authenticated identity"})
			return
		}
		if !s.authorizeEgressDecision(w, r, ns, name, actor) {
			// Repo-scope enforcement (issue #583): per-grant repo write access
			// or admin-only when the grant cannot be mapped to a session repo.
			return
		}
		grant, err := s.egressGrants.decideEgressGrant(r.Context(), ns, name, decision, actor)
		switch {
		case err == nil:
			// Retire the sticky cross-link on session cards so they stop
			// asserting a pending state for a decided grant.
			s.clearEgressEscalationRef(r.Context(), ns+"/"+name)
			writeJSON(w, http.StatusOK, map[string]any{"success": true, "grant": grant})
		case errors.Is(err, errEgressGrantTerminal):
			writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": err.Error()})
		case errors.Is(err, errEgressGrantRBAC):
			writeJSON(w, http.StatusForbidden, map[string]any{"success": false, "error": err.Error()})
		case apierrors.IsNotFound(err):
			writeJSON(w, http.StatusNotFound, map[string]any{"success": false, "error": fmt.Sprintf("egressgrant %s/%s not found", ns, name)})
		default:
			writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
		}
	}
}

// clearEgressEscalationRef clears the hub-owned sticky
// EgressEscalationRef ("namespace/name") on every session that points at
// the decided grant, so the session-card "pending grant" badge does not
// outlive the grant's pending state. Best-effort reconciliation: a failure
// here never fails an already-committed decision.
func (s *Server) clearEgressEscalationRef(ctx context.Context, ref string) {
	if s.state == nil || ref == "" {
		return
	}
	metas, err := s.state.List(ctx)
	if err != nil {
		log.Printf("egressgrants: listing sessions to clear ref %s: %v", ref, err)
		return
	}
	for _, m := range metas {
		if m.EgressEscalationRef != ref {
			continue
		}
		updated, uerr := s.state.Update(ctx, m.SessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			// Re-check against the exact decided ref, not merely non-empty:
			// a concurrent recordEgressDenials pass may have moved the
			// session off `ref` (cleared on the decision) onto a NEW pending
			// ref B between the List above and this Update. A non-empty
			// guard would then stamp the stale decided ref into
			// LastEgressEscalationRef and wipe the fresh pending B, erasing
			// the very badge this logic manages; a ref pointing at any other
			// grant is left untouched.
			if existing == nil || existing.EgressEscalationRef != ref {
				return nil, nil
			}
			// Retire the pending badge ref, but retain the decided grant as
			// the sticky last-escalation ref so the read-only
			// list_egress_grants MCP tool can still surface the
			// "approved — retry now" / "denied" outcome after this decision
			// (the UI panel only reads EgressEscalationRef, so the pending
			// badge still dies with the decision).
			existing.LastEgressEscalationRef = ref
			existing.EgressEscalationRef = ""
			return existing, nil
		})
		if uerr != nil {
			log.Printf("egressgrants: clearing ref %s on session %s: %v", ref, m.SessionID, uerr)
			continue
		}
		if updated != nil {
			s.broadcastSessionUpdate(updated)
		}
	}
}
