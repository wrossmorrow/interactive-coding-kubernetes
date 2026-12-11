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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// EgressGrant CR coordinates (agentrunner-envoyegress
// egress.agentrunner.dev/v1alpha1). The hub decodes these objects as
// unstructured — it never imports upstream Go types and never writes the
// grant lifecycle: the hub is not the grant writer. A denied sandbox host
// records a pending EgressGrant (spec.state=pending with empty
// spec.approvedBy, never enforced); the hub's job is the read/approve
// surface only.
const (
	EgressGrantAPIGroup   = "egress.agentrunner.dev"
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
// (default squid clusters). The handler soft-disables the surface (200 with
// enabled=false) instead of 502-ing, so the UI cleanly latches the panel
// closed rather than retrying every event against a persistent 502.
var errEgressGrantCRDNotFound = errors.New("egressgrant CRD is not installed on this cluster")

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

	crdMissingOnce sync.Once // logs the missing-CRD diagnostic at most once per store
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

// handleListEgressGrants answers GET /api/egress-grants. Without a dynamic
// client (local spawner / no envoy egress stack) the surface is disabled:
// the list answers 200 with enabled=false so the UI can hide its panel, and
// the decision actions answer 404.
func (s *Server) handleListEgressGrants(w http.ResponseWriter, r *http.Request) {
	if s.egressGrants == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "grants": []EgressGrant{}})
		return
	}
	grants, nsErrs, err := s.egressGrants.ListEgressGrants(r.Context())
	if errors.Is(err, errEgressGrantCRDNotFound) {
		// CRD not installed (issue #381): soft-disable exactly like the
		// nil-client path so the UI hides the panel and stops polling.
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "grants": []EgressGrant{}})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if grants == nil {
		grants = []EgressGrant{}
	}
	resp := map[string]any{"enabled": true, "grants": grants}
	// Partial failure indicator: which configured namespaces could not be
	// listed this round. The UI surfaces it so operators know the panel may
	// be missing escalations even though healthy namespaces rendered.
	if len(nsErrs) > 0 {
		resp["namespaceErrors"] = nsErrs
	}
	writeJSON(w, http.StatusOK, resp)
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
		grant, err := s.egressGrants.DecideEgressGrant(r.Context(), ns, name, decision, actor)
		switch {
		case err == nil:
			// Retire the sticky cross-link on session cards so they stop
			// asserting a pending state for a decided grant.
			s.clearEgressEscalationRef(r.Context(), ns+"/"+name)
			writeJSON(w, http.StatusOK, map[string]any{"success": true, "grant": grant})
		case errors.Is(err, errEgressGrantTerminal):
			writeJSON(w, http.StatusConflict, map[string]any{"success": false, "error": err.Error()})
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
			if existing == nil || existing.EgressEscalationRef == "" {
				return nil, nil
			}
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
