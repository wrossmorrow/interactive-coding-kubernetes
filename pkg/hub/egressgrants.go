package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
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
	dyn       dynamic.Interface
	namespace string // namespace listed by ListEgressGrants (sandbox namespace)
}

func newEgressGrantStore(dyn dynamic.Interface, namespace string) *egressGrantStore {
	return &egressGrantStore{dyn: dyn, namespace: strings.TrimSpace(namespace)}
}

// ListEgressGrants lists the EgressGrant CRs in the configured namespace,
// oldest first. Called live per request (no informer cache): the hub is the
// control plane and the panel refreshes on demand, so a stale per-replica
// cache would only add failure modes.
func (st *egressGrantStore) ListEgressGrants(ctx context.Context) ([]EgressGrant, error) {
	list, err := st.dyn.Resource(egressGrantGVR).Namespace(st.namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list egressgrants: %w", err)
	}
	var out []EgressGrant
	for _, item := range list.Items {
		g, perr := parseEgressGrant(*item.DeepCopy())
		if perr != nil {
			log.Printf("egressgrants: skipping malformed grant %s/%s: %v", g.Namespace, g.Name, perr)
			continue
		}
		out = append(out, g)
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
	return out, nil
}

// DecideEgressGrant transitions one pending grant to approved/denied with a
// merge patch and returns the updated grant view. Approved patches set
// spec.state=approved + spec.approvedBy + spec.approvedAt (all three are
// required together by the CRD's CEL rules when approved); denied patches
// set spec.state=denied only (approvedBy is CEL-forbidden on denied grants,
// so the actor is recorded in the hub log instead). Only ever patches —
// the hub must never create a grant.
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
	var patch map[string]any
	switch decision {
	case "approve":
		patch = map[string]any{"spec": map[string]any{
			"state":      "approved",
			"approvedBy": actor,
			"approvedAt": time.Now().UTC().Format(time.RFC3339),
		}}
	case "deny":
		patch = map[string]any{"spec": map[string]any{"state": "denied"}}
	default:
		return EgressGrant{}, fmt.Errorf("unknown egress grant decision %q", decision)
	}
	body, merr := json.Marshal(patch)
	if merr != nil {
		return EgressGrant{}, merr
	}
	patched, err := st.dyn.Resource(egressGrantGVR).Namespace(namespace).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{})
	if err != nil {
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
	grants, err := s.egressGrants.ListEgressGrants(r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"success": false, "error": err.Error()})
		return
	}
	if grants == nil {
		grants = []EgressGrant{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "grants": grants})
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
