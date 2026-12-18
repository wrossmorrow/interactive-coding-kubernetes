package hub

import (
	"context"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
)

// Workload health vocabulary (issue #497): the live rollout health the
// read-only workload observer computes from apps/v1 status.
const (
	WorkloadHealthHealthy     = "healthy"
	WorkloadHealthProgressing = "progressing"
	WorkloadHealthDegraded    = "degraded"
)

// WorkloadStatus is the hub-facing DTO for one observed live workload
// (issue #497): the running version and rollout health of one
// apps/v1 Deployment/StatefulSet, mapped to a repo + environment by the
// operator's --k8s-deploy-watch configuration. The hub never leaks raw
// appsv1 objects across the package boundary — only these fields ride the
// GET /api/board and GET /api/deployments payloads.
type WorkloadStatus struct {
	Repo            string `json:"repo"`
	Environment     string `json:"environment"`
	Namespace       string `json:"namespace"`
	Kind            string `json:"kind"` // deployment | statefulset
	Name            string `json:"name"`
	RunningVersion  string `json:"running_version,omitempty"`
	ImageTag        string `json:"image_tag,omitempty"`
	ReadyReplicas   int32  `json:"ready_replicas"`
	DesiredReplicas int32  `json:"desired_replicas"`
	Health          string `json:"health"` // healthy | progressing | degraded
	Message         string `json:"message,omitempty"`
	ObservedAt      string `json:"observed_at"` // RFC3339 (UTC)
}

// WorkloadSpec configures one watched workload: the hub-side identity
// (repo + environment) stitched onto the observed apps/v1 object at
// (namespace, kind, name). Kinds are deployment or statefulset.
type WorkloadSpec struct {
	Repo        string
	Environment string
	Namespace   string
	Kind        string
	Name        string
}

// WorkloadSource is the read-only live workload surface behind the board
// and deployments payloads (issue #497). Implementations run bounded
// read-only informers (pkg/k8s.WorkloadWatcher watches configured
// apps/v1 Deployments/StatefulSets); the hub is the only consumer and
// never writes to the apiserver. The interface mirrors the K8sEventSource
// inversion: pkg/k8s imports pkg/hub, so pkg/hub must not import pkg/k8s.
// A nil WorkloadSource disables the surface: GET /api/board and
// GET /api/deployments stay byte-identical to the records-only payload.
type WorkloadSource interface {
	Workloads() []WorkloadStatus
}

// normalizeTagV strips one leading "v" so a GitHub release tag ("v0.0.74")
// compares equal to the v-less image tag / Helm app.kubernetes.io/version
// value ("0.0.74") the workload observer reports — Kubernetes image tags
// and release tags disagree on the leading "v" (issue #508).
func normalizeTagV(v string) string {
	return strings.TrimPrefix(strings.TrimSpace(v), "v")
}

// sameReleaseTag reports whether a stored release tag and a live version
// denote the same release, differing (if at all) only by the leading "v".
func sameReleaseTag(tag, version string) bool {
	tag, version = strings.TrimSpace(tag), strings.TrimSpace(version)
	return tag != "" && version != "" && normalizeTagV(tag) == normalizeTagV(version)
}

// mergeLiveVersion picks the version field of a payload entry once a live
// workload overlays it. The live running_version normally wins; when it
// differs from the stored release tag only by its leading "v" the tag's
// representation is kept, so one deployment never ships tag "v0.0.74"
// together with version "0.0.74" (issue #508).
func mergeLiveVersion(tag, running string) string {
	if running == "" || sameReleaseTag(tag, running) {
		return tag
	}
	return running
}

// workloadMatchesTag reports whether an observed workload actually runs
// the release named by a stored record/summary tag: its running version or
// observed image tag equals the tag, tolerating the leading-"v" mismatch
// (issue #549). Without this version check the single live workload of a
// (repo, environment) would stamp every historical deployment summary
// with the live overlay — the flow board would then paint a LIVE pill on
// every release ever deployed.
func workloadMatchesTag(wl WorkloadStatus, tag string) bool {
	return sameReleaseTag(tag, wl.RunningVersion) || sameReleaseTag(tag, wl.ImageTag)
}

// workloadMergeKey is the (repo, environment) join key shared by stored
// DeploymentRecords and observed WorkloadStatus entries.
func workloadMergeKey(repo, environment string) string {
	return repo + "\x00" + environment
}

// dupKeyWarn tracks (repo, environment) keys already logged as watched by
// two different workloads, so the warning fires once per key instead of on
// every board/deployments poll.
var (
	dupKeyMu     sync.Mutex
	dupKeyWarned = map[string]bool{}
)

// indexWorkloads keys observed workloads by (repo, environment); later
// entries win on a duplicate key (deterministic: callers feed a stable
// order). The merge key cannot distinguish two workloads watching the
// same repo+environment (e.g. an app Deployment and its database
// StatefulSet): when the evicted workload is a different
// (namespace, kind, name) object, log once — otherwise one watched
// workload would silently vanish from the payload. Watch one workload per
// repo+environment to get both on the board.
func indexWorkloads(workloads []WorkloadStatus) map[string]WorkloadStatus {
	idx := make(map[string]WorkloadStatus, len(workloads))
	for _, wl := range workloads {
		key := workloadMergeKey(wl.Repo, wl.Environment)
		if prev, ok := idx[key]; ok &&
			(prev.Namespace != wl.Namespace || prev.Kind != wl.Kind || prev.Name != wl.Name) {
			dupKeyMu.Lock()
			if !dupKeyWarned[key] {
				dupKeyWarned[key] = true
				log.Printf("workloads: repo=%s environment=%s is watched by both %s %s/%s and %s %s/%s; keeping the latter, the former is not shown — watch one workload per repo+environment",
					wl.Repo, wl.Environment, prev.Kind, prev.Namespace, prev.Name, wl.Kind, wl.Namespace, wl.Name)
			}
			dupKeyMu.Unlock()
		}
		idx[key] = wl
	}
	return idx
}

// DeploymentView is the GET /api/deployments merge output (issue #497): a
// stored DeploymentRecord (supplying run_url/helm_revision/checks) paired
// with the live WorkloadStatus observed for the same (repo, environment),
// if any, only when the record's tag matches the workload's running
// version or image tag (issue #549). The record's Version is overridden
// by the live running_version
// (live data takes precedence on version/health, except when the running
// version differs from the stored tag only by its leading "v" — see
// mergeLiveVersion, issue #508); Workload is omitted
// entirely when no workload matches, keeping the JSON stable for
// records-only stores.
type DeploymentView struct {
	DeploymentRecord
	Workload *WorkloadStatus `json:"workload,omitempty"`
}

// mergeDeploymentWorkloads overlays live workload state on stored
// deployment records: for each record whose (repo, environment) has an
// observed workload AND whose tag matches the workload's running version
// or image tag (issue #549), the live running_version overrides the
// stored version and the workload rides as the "workload" overlay.
// Records for other versions keep view.Workload nil and their stored
// version — historical records never inherit a live overlay. Observed
// workloads with no matching record (a manual helm upgrade or kubectl
// rollout the CI never posted, or a version with no stored record) are
// appended as view-only entries carrying just the live fields, sorted by
// repo/environment for a stable payload.
func mergeDeploymentWorkloads(records []DeploymentRecord, workloads []WorkloadStatus) []DeploymentView {
	idx := indexWorkloads(workloads)
	matched := make(map[string]bool, len(workloads))
	views := make([]DeploymentView, 0, len(records)+len(idx))
	for _, rec := range records {
		view := DeploymentView{DeploymentRecord: rec}
		key := workloadMergeKey(rec.Repo, rec.Environment)
		if wl, ok := idx[key]; ok && workloadMatchesTag(wl, rec.Tag) {
			if wl.RunningVersion != "" {
				view.Version = mergeLiveVersion(rec.Tag, wl.RunningVersion)
			}
			wl := wl
			view.Workload = &wl
			matched[key] = true
		}
		views = append(views, view)
	}
	// Live-only entries: deterministic order via sorted keys.
	keys := make([]string, 0, len(idx))
	for k := range idx {
		if !matched[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		wl := idx[k]
		views = append(views, DeploymentView{
			DeploymentRecord: DeploymentRecord{
				Repo:        wl.Repo,
				Environment: wl.Environment,
				Version:     wl.RunningVersion,
				UpdatedAt:   wl.ObservedAt,
			},
			Workload: &wl,
		})
	}
	return views
}

// applyWorkloadSummaries merges observed workloads into the per-repo board
// summaries (issue #497): a summary is overlaid only when its (repo,
// environment) has an observed workload AND its tag matches the workload's
// running version or image tag (issue #549) — then it takes the live
// running_version and carries the live workload fields. Non-matching
// summaries (historical releases) stay records-only, with their own
// version/status and no overlay fields. Observed workloads with no
// matching stored summary are appended as live-only summaries. The per-repo
// cap is respected by evicting the oldest records-only entry when the repo's
// window is already full, so a running workload never vanishes from the
// board; the live-only entry is only dropped (logged, never silent) when
// every capped entry already carries a live overlay.
func applyWorkloadSummaries(summaries map[string][]DeploymentSummary, workloads []WorkloadStatus) map[string][]DeploymentSummary {
	if len(workloads) == 0 {
		return summaries
	}
	// deploymentSummaries returns nil for zero records (unconfigured or
	// empty store, or a read error); the live-only append loop below must
	// not write into a nil map.
	if summaries == nil {
		summaries = map[string][]DeploymentSummary{}
	}
	idx := indexWorkloads(workloads)
	matched := make(map[string]bool, len(workloads))
	for repo, list := range summaries {
		for i := range list {
			key := workloadMergeKey(repo, list[i].Environment)
			wl, ok := idx[key]
			if !ok || !workloadMatchesTag(wl, list[i].Tag) {
				continue
			}
			if wl.RunningVersion != "" {
				list[i].Version = mergeLiveVersion(list[i].Tag, wl.RunningVersion)
			}
			list[i].Namespace = wl.Namespace
			list[i].Kind = wl.Kind
			list[i].Name = wl.Name
			list[i].ImageTag = wl.ImageTag
			list[i].ReadyReplicas = wl.ReadyReplicas
			list[i].DesiredReplicas = wl.DesiredReplicas
			list[i].Health = wl.Health
			list[i].Message = wl.Message
			list[i].ObservedAt = wl.ObservedAt
			matched[key] = true
		}
		summaries[repo] = list
	}
	// Live-only summaries in deterministic repo order.
	keys := make([]string, 0, len(idx))
	for k := range idx {
		if !matched[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		wl := idx[k]
		live := DeploymentSummary{
			Environment:     wl.Environment,
			Version:         wl.RunningVersion,
			Namespace:       wl.Namespace,
			Kind:            wl.Kind,
			Name:            wl.Name,
			ImageTag:        wl.ImageTag,
			ReadyReplicas:   wl.ReadyReplicas,
			DesiredReplicas: wl.DesiredReplicas,
			Health:          wl.Health,
			Message:         wl.Message,
			ObservedAt:      wl.ObservedAt,
		}
		if len(summaries[wl.Repo]) < boardDeploymentsPerRepoCap {
			summaries[wl.Repo] = append(summaries[wl.Repo], live)
			continue
		}
		// Repo window full: the running workload must not silently
		// disappear from the board, so reserve the slot by replacing
		// the oldest records-only entry (the list is newest-first).
		// Only when every capped entry already carries a live overlay
		// is the live-only summary dropped — and then it is logged.
		list := summaries[wl.Repo]
		replaced := false
		for i := len(list) - 1; i >= 0; i-- {
			if list[i].ObservedAt == "" {
				list[i] = live
				replaced = true
				break
			}
		}
		if !replaced {
			log.Printf("board: dropping live-only summary for %s (%s): per-repo summary cap (%d) reached with no records-only entry to evict", wl.Repo, wl.Environment, boardDeploymentsPerRepoCap)
		}
	}
	return summaries
}

// boardDeployments is the fail-open per-repo deployment summary for
// handleBoard: nil (key omitted) when neither the record store nor the
// workload source is configured, empty, or the read fails (logged, never
// fatal — the board must stay a single successful fetch). Live workload
// state (issue #497) is merged in when a WorkloadSource is configured; a
// nil source keeps this byte-identical to the records-only summary.
func (s *Server) boardDeployments(ctx context.Context) map[string][]DeploymentSummary {
	if s.deployments == nil && s.workloadSource == nil {
		return nil
	}
	var records []DeploymentRecord
	if s.deployments != nil {
		var err error
		records, err = s.listDeploymentRecords(ctx, "")
		if err != nil {
			log.Printf("board: deployment summaries: %v", err)
		}
	}
	summaries := deploymentSummaries(records)
	if s.workloadSource != nil {
		if workloads := s.workloadSource.Workloads(); len(workloads) > 0 {
			summaries = applyWorkloadSummaries(summaries, workloads)
		}
	}
	return summaries
}

// handleListDeployments answers GET /api/deployments?repo=… on the public
// (auth-gated) mux (issue #496). Without a configured store (and no
// workload source) the surface is disabled: the endpoint answers 200 with
// enabled=false and an empty list — never 502 — so the UI cleanly latches
// the Flow deploy node closed instead of retrying against a persistent
// failure (same soft-disable convention as GET /api/k8s-events). When a
// WorkloadSource is configured (issue #497), the payload carries merged
// DeploymentViews: stored records with the live workload overlay and the
// live running_version winning on the version field.
func (s *Server) handleListDeployments(w http.ResponseWriter, r *http.Request) {
	if s.deployments == nil && s.workloadSource == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "deployments": []DeploymentRecord{}})
		return
	}
	user := ActorFromContext(r.Context())
	repo := strings.TrimSpace(r.URL.Query().Get("repo"))
	var records []DeploymentRecord
	if s.deployments != nil {
		var err error
		records, err = s.listDeploymentRecords(r.Context(), repo)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "list deployments: " + err.Error()})
			return
		}
		// Repo-scope read filter (issue #583): drop records for repos the
		// user may not read; repo-less records are admin-only.
		records = s.visibleDeploymentRecords(r.Context(), user, records)
	}
	if s.workloadSource == nil {
		if records == nil {
			records = []DeploymentRecord{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "deployments": records})
		return
	}
	// The repo filter must apply to the workload overlay too: without it
	// the live-only entries of every other watched repo would leak into a
	// repo-filtered response (the records path already filters).
	workloads := s.workloadSource.Workloads()
	if repo != "" {
		filtered := make([]WorkloadStatus, 0, len(workloads))
		for _, wl := range workloads {
			if wl.Repo == repo {
				filtered = append(filtered, wl)
			}
		}
		workloads = filtered
	}
	// Repo-scope read filter for the live overlay too (issue #583).
	workloads = s.visibleWorkloads(r.Context(), user, workloads)
	views := mergeDeploymentWorkloads(records, workloads)
	if views == nil {
		views = []DeploymentView{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "deployments": views})
}
