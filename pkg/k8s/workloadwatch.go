package k8s

import (
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

// DefaultWorkloadDegradedReplicaMismatch is the replica mismatch (desired
// minus ready) past which a rollout is reported degraded instead of
// progressing (issue #497): 0/3 or 1/4 ready jumps straight to degraded,
// while a one-or-two-replica shortfall during an active rollout stays
// progressing.
const DefaultWorkloadDegradedReplicaMismatch = 2

// AppVersionLabel is the canonical version label the workload observer
// reads first (issue #497); the primary container's image tag is the
// fallback.
const AppVersionLabel = "app.kubernetes.io/version"

// workloadCondition normalizes apps/v1 rollout conditions (Deployment and
// StatefulSet have distinct condition types with the same Type/Status/
// Reason/Message shape) into one comparable tuple.
type workloadCondition struct {
	Type    string
	Status  string
	Reason  string
	Message string
}

// WorkloadWatcher is the read-only live workload surface behind the board
// and deployments payloads (issue #497). It runs one apps/v1 informer per
// configured namespace per kind (client-go shared informers, started
// lazily on the first query) filtered to the configured workload names,
// and keeps the latest observed WorkloadStatus per workload in memory. It
// implements hub.WorkloadSource; the hub only reads — this watcher never
// writes to the apiserver.
type WorkloadWatcher struct {
	clientset kubernetes.Interface
	specs     []hub.WorkloadSpec
	specIndex map[string]hub.WorkloadSpec // ns/kind/name → spec (deduped)

	mu       sync.Mutex
	started  bool
	stopCh   chan struct{}
	observed map[string]hub.WorkloadStatus // ns/kind/name → latest status
}

var _ hub.WorkloadSource = (*WorkloadWatcher)(nil)

// workloadResourceKey is the informer-cache key of a watched workload.
func workloadResourceKey(ns, kind, name string) string {
	return ns + "/" + strings.ToLower(kind) + "/" + name
}

// NewWorkloadWatcher builds the watcher for the given specs. The
// informers are not started here: they launch lazily on the first query
// (Workloads), so an install that never opens the workload surface pays
// nothing. Incomplete specs (empty repo/namespace/name), unknown kinds,
// and duplicate ns/kind/name keys are dropped; the caller
// (cmd/session-hub) only constructs a watcher when at least one valid
// spec is configured.
func NewWorkloadWatcher(clientset kubernetes.Interface, specs []hub.WorkloadSpec) *WorkloadWatcher {
	w := &WorkloadWatcher{
		clientset: clientset,
		specIndex: map[string]hub.WorkloadSpec{},
		observed:  map[string]hub.WorkloadStatus{},
	}
	for _, spec := range specs {
		spec.Repo = strings.TrimSpace(spec.Repo)
		spec.Environment = strings.TrimSpace(spec.Environment)
		spec.Namespace = strings.TrimSpace(spec.Namespace)
		spec.Kind = strings.ToLower(strings.TrimSpace(spec.Kind))
		spec.Name = strings.TrimSpace(spec.Name)
		if spec.Repo == "" || spec.Namespace == "" || spec.Name == "" {
			continue
		}
		if spec.Kind != "deployment" && spec.Kind != "statefulset" {
			continue
		}
		key := workloadResourceKey(spec.Namespace, spec.Kind, spec.Name)
		if prev, dup := w.specIndex[key]; dup {
			// First spec wins on a duplicate key, but say so: a silently
			// dropped spec leaves the losing repo's board/deployments view
			// empty with no signal in the logs.
			log.Printf("deploy-watch: duplicate spec for %s (keeping %s/%s, dropping %s/%s); watch one workload per ns/kind/name",
				key, prev.Repo, prev.Environment, spec.Repo, spec.Environment)
			continue
		}
		w.specIndex[key] = spec
		w.specs = append(w.specs, spec)
	}
	sort.SliceStable(w.specs, func(i, j int) bool {
		ki, kj := workloadResourceKey(w.specs[i].Namespace, w.specs[i].Kind, w.specs[i].Name), workloadResourceKey(w.specs[j].Namespace, w.specs[j].Kind, w.specs[j].Name)
		return ki < kj
	})
	return w
}

// Namespaces returns the deduped, sorted namespace list the watcher
// informers cover.
func (w *WorkloadWatcher) Namespaces() []string {
	seen := map[string]bool{}
	var out []string
	for _, spec := range w.specs {
		if !seen[spec.Namespace] {
			seen[spec.Namespace] = true
			out = append(out, spec.Namespace)
		}
	}
	sort.Strings(out)
	return out
}

// ensureStarted lazily starts one informer per configured (namespace,
// kind) pair. Safe to call from any goroutine; only the first call
// starts anything.
func (w *WorkloadWatcher) ensureStarted() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started || w.clientset == nil || len(w.specs) == 0 {
		return
	}
	w.started = true
	w.stopCh = make(chan struct{})
	for _, ns := range w.Namespaces() {
		factory := informers.NewSharedInformerFactoryWithOptions(w.clientset, 0, informers.WithNamespace(ns))
		wantDeploy, wantSts := false, false
		for _, spec := range w.specs {
			if spec.Namespace != ns {
				continue
			}
			if spec.Kind == "deployment" {
				wantDeploy = true
			} else {
				wantSts = true
			}
		}
		if wantDeploy {
			inf := factory.Apps().V1().Deployments().Informer()
			if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
				AddFunc:    func(obj any) { w.record(obj) },
				UpdateFunc: func(_, obj any) { w.record(obj) },
			}); err != nil {
				log.Printf("deploy-watch: adding deployment informer handler for namespace %s: %v", ns, err)
			}
		}
		if wantSts {
			inf := factory.Apps().V1().StatefulSets().Informer()
			if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
				AddFunc:    func(obj any) { w.record(obj) },
				UpdateFunc: func(_, obj any) { w.record(obj) },
			}); err != nil {
				log.Printf("deploy-watch: adding statefulset informer handler for namespace %s: %v", ns, err)
			}
		}
		factory.Start(w.stopCh)
	}
	log.Printf("deploy-watch: watching apps/v1 deployments/statefulsets across %d namespace(s): %s", len(w.Namespaces()), strings.Join(w.Namespaces(), ", "))
}

// Stop halts the informers (idempotent; safe before ever starting).
func (w *WorkloadWatcher) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopCh != nil {
		close(w.stopCh)
		w.stopCh = nil
	}
}

// record converts one informer event into a WorkloadStatus when (and only
// when) the object matches a configured spec: unconfigured workloads in
// the watched namespaces are ignored, so the surface never leaks cluster
// state beyond the operator's configuration.
func (w *WorkloadWatcher) record(obj any) {
	if _, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		// Deleted workloads keep their last-known status: the whole point
		// of the observer is visibility into what CI cannot see, and a
		// dropped object silently vanishing from the board would be worse
		// than a slightly stale row.
		return
	}
	var wl hub.WorkloadStatus
	switch o := obj.(type) {
	case *appsv1.Deployment:
		if o == nil {
			return
		}
		key := workloadResourceKey(o.Namespace, "deployment", o.Name)
		spec, ok := w.specIndex[key]
		if !ok {
			return
		}
		wl = workloadStatusFromDeployment(spec, o)
	case *appsv1.StatefulSet:
		if o == nil {
			return
		}
		key := workloadResourceKey(o.Namespace, "statefulset", o.Name)
		spec, ok := w.specIndex[key]
		if !ok {
			return
		}
		wl = workloadStatusFromStatefulSet(spec, o)
	default:
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.observed[workloadResourceKey(wl.Namespace, wl.Kind, wl.Name)] = wl
}

// Workloads returns the latest observed status per configured workload,
// in configured order. Workloads whose object has never been observed
// (missing, or the informer has not synced yet) are omitted.
func (w *WorkloadWatcher) Workloads() []hub.WorkloadStatus {
	w.ensureStarted()
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]hub.WorkloadStatus, 0, len(w.specs))
	for _, spec := range w.specs {
		key := workloadResourceKey(spec.Namespace, spec.Kind, spec.Name)
		if wl, ok := w.observed[key]; ok {
			out = append(out, wl)
		}
	}
	return out
}

// workloadStatusFromDeployment maps one Deployment to the hub DTO,
// computing the health verdict from replicas + rollout conditions.
func workloadStatusFromDeployment(spec hub.WorkloadSpec, d *appsv1.Deployment) hub.WorkloadStatus {
	conds := make([]workloadCondition, 0, len(d.Status.Conditions))
	for _, c := range d.Status.Conditions {
		conds = append(conds, workloadCondition{Type: string(c.Type), Status: string(c.Status), Reason: c.Reason, Message: c.Message})
	}
	version, imageTag := workloadVersion(d.Labels, podSpecOfDeployment(d), d.Name)
	desired := desiredReplicas(d.Spec.Replicas)
	health, message := computeWorkloadHealth("deployment", d.Status.ReadyReplicas, desired, conds)
	return hub.WorkloadStatus{
		Repo:            spec.Repo,
		Environment:     spec.Environment,
		Namespace:       d.Namespace,
		Kind:            "deployment",
		Name:            d.Name,
		RunningVersion:  version,
		ImageTag:        imageTag,
		ReadyReplicas:   d.Status.ReadyReplicas,
		DesiredReplicas: desired,
		Health:          health,
		Message:         message,
		ObservedAt:      time.Now().UTC().Format(time.RFC3339),
	}
}

// workloadStatusFromStatefulSet maps one StatefulSet to the hub DTO.
func workloadStatusFromStatefulSet(spec hub.WorkloadSpec, ss *appsv1.StatefulSet) hub.WorkloadStatus {
	conds := make([]workloadCondition, 0, len(ss.Status.Conditions))
	for _, c := range ss.Status.Conditions {
		conds = append(conds, workloadCondition{Type: string(c.Type), Status: string(c.Status), Reason: c.Reason, Message: c.Message})
	}
	version, imageTag := workloadVersion(ss.Labels, podSpecOfStatefulSet(ss), ss.Name)
	desired := desiredReplicas(ss.Spec.Replicas)
	health, message := computeWorkloadHealth("statefulset", ss.Status.ReadyReplicas, desired, conds)
	return hub.WorkloadStatus{
		Repo:            spec.Repo,
		Environment:     spec.Environment,
		Namespace:       ss.Namespace,
		Kind:            "statefulset",
		Name:            ss.Name,
		RunningVersion:  version,
		ImageTag:        imageTag,
		ReadyReplicas:   ss.Status.ReadyReplicas,
		DesiredReplicas: desired,
		Health:          health,
		Message:         message,
		ObservedAt:      time.Now().UTC().Format(time.RFC3339),
	}
}

func podSpecOfDeployment(d *appsv1.Deployment) corev1.PodSpec {
	return d.Spec.Template.Spec
}

// desiredReplicas resolves the desired side of the replica counts from
// Spec.Replicas (nil → the k8s default of 1). Status.Replicas counts
// non-terminated pods actually created, so it lies about the desired
// number when the controller cannot create pods (quota exhaustion,
// admission denial) and during scale-ups.
func desiredReplicas(spec *int32) int32 {
	if spec == nil {
		return 1
	}
	return *spec
}

func podSpecOfStatefulSet(ss *appsv1.StatefulSet) corev1.PodSpec {
	return ss.Spec.Template.Spec
}

// primaryContainer picks the container whose name matches the workload
// name (the conventional single-container workload) and falls back to the
// first container: the observer reports the workload's headline image, not
// a sidecar's.
func primaryContainer(spec corev1.PodSpec, name string) (corev1.Container, bool) {
	if len(spec.Containers) == 0 {
		return corev1.Container{}, false
	}
	for _, c := range spec.Containers {
		if c.Name == name {
			return c, true
		}
	}
	return spec.Containers[0], true
}

// workloadVersion resolves the running version: the
// app.kubernetes.io/version label wins, falling back to the primary
// container's image tag. imageTag is always the primary container tag
// ("" when the image carries no tag).
func workloadVersion(labels map[string]string, spec corev1.PodSpec, name string) (version, imageTag string) {
	imageTag = ""
	if c, ok := primaryContainer(spec, name); ok {
		imageTag = imageTagFromRef(c.Image)
	}
	if v := strings.TrimSpace(labels[AppVersionLabel]); v != "" {
		return v, imageTag
	}
	return imageTag, imageTag
}

// imageTagFromRef extracts the tag from a container image reference:
// "repo/name:v1.2.3" → "v1.2.3". Digest-pinned refs ("repo@sha256:…")
// carry no tag; untagged refs ("repo/name") default to "latest".
func imageTagFromRef(image string) string {
	image = strings.TrimSpace(image)
	if image == "" {
		return ""
	}
	if at := strings.Index(image, "@"); at >= 0 {
		return ""
	}
	// The tag separator must not be a registry-port colon: only the part
	// after the last '/' counts.
	last := image
	if slash := strings.LastIndex(image, "/"); slash >= 0 {
		last = image[slash+1:]
	}
	if colon := strings.LastIndex(last, ":"); colon >= 0 {
		return last[colon+1:]
	}
	return "latest"
}

// computeWorkloadHealth derives the rollout health verdict (issue #497):
//   - stalled rollouts (Progressing=False/ProgressDeadlineExceeded) and
//     replica shortfalls past DefaultWorkloadDegradedReplicaMismatch are
//     degraded;
//   - ready == desired with Available=True (or a zero-replica workload) is
//     healthy; apps/v1 StatefulSets never publish an Available condition,
//     so for kind=statefulset a zero-condition ready == desired is the
//     steady state, not perpetually "progressing";
//   - everything else (an in-flight rollout, missing conditions) is
//     progressing.
func computeWorkloadHealth(kind string, ready, desired int32, conds []workloadCondition) (health, message string) {
	r, d := ready, desired
	var available, progressing *workloadCondition
	for i := range conds {
		switch conds[i].Type {
		case "Available":
			available = &conds[i]
		case "Progressing":
			progressing = &conds[i]
		}
	}
	if progressing != nil && progressing.Status == "False" && progressing.Reason == "ProgressDeadlineExceeded" {
		return hub.WorkloadHealthDegraded, "rollout stalled: " + progressing.Message
	}
	if d > 0 && d-r > DefaultWorkloadDegradedReplicaMismatch {
		return hub.WorkloadHealthDegraded, fmt.Sprintf("only %d/%d replicas ready", r, d)
	}
	if d == 0 {
		return hub.WorkloadHealthHealthy, "no replicas desired"
	}
	if available != nil && available.Status == "True" && r == d {
		return hub.WorkloadHealthHealthy, ""
	}
	if r == d && available == nil && kind == "statefulset" {
		// apps/v1 StatefulSets have no Available condition in the pinned
		// k8s.io/api (only the alpha Progressing): ready == desired with no
		// conditions is a fully rolled-out StatefulSet, not "waiting".
		return hub.WorkloadHealthHealthy, ""
	}
	return hub.WorkloadHealthProgressing, fmt.Sprintf("waiting for %d/%d replicas ready", r, d)
}

// tests.
