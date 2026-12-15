package k8s

import (
	"bytes"
	"log"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

// ── issue #497: WorkloadWatcher (read-only apps/v1 workload observer) ──

func toWorkloadObjects(objs ...runtime.Object) []runtime.Object { return objs }

// workloadDeploymentFor builds one apps/v1 Deployment for the fake
// clientset with the given labels, replicas and rollout conditions.
func workloadDeploymentFor(ns, name, image string, labels map[string]string, replicas, ready int32, conds []appsv1.DeploymentCondition) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: image}}},
			},
		},
		Status: appsv1.DeploymentStatus{Replicas: replicas, ReadyReplicas: ready, Conditions: conds},
	}
}

func workloadStatefulSetFor(ns, name, image string, labels map[string]string, replicas, ready int32, conds []appsv1.StatefulSetCondition) *appsv1.StatefulSet {
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: labels},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &replicas,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: name, Image: image}}},
			},
		},
		Status: appsv1.StatefulSetStatus{Replicas: replicas, ReadyReplicas: ready, Conditions: conds},
	}
}

func availableCond(status string) appsv1.DeploymentCondition {
	return appsv1.DeploymentCondition{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionStatus(status), Reason: "MinimumReplicasAvailable"}
}

// TestWorkloadHealthMapping pins the issue #497 health vocabulary:
// equal + Available → healthy, not-yet-ready → progressing, stalled or
// mismatched past the threshold → degraded.
func TestWorkloadHealthMapping(t *testing.T) {
	tests := []struct {
		name           string
		kind           string
		ready, desired int32
		conds          []workloadCondition
		wantHealth     string
	}{
		{
			name:  "equal and available is healthy",
			kind:  "deployment",
			ready: 2, desired: 2,
			conds:      []workloadCondition{{Type: "Available", Status: "True"}},
			wantHealth: hub.WorkloadHealthHealthy,
		},
		{
			name:  "zero replicas desired is healthy",
			kind:  "deployment",
			ready: 0, desired: 0,
			conds:      []workloadCondition{{Type: "Available", Status: "True"}},
			wantHealth: hub.WorkloadHealthHealthy,
		},
		{
			name:  "in-flight rollout is progressing",
			kind:  "deployment",
			ready: 1, desired: 2,
			conds:      []workloadCondition{{Type: "Available", Status: "True"}},
			wantHealth: hub.WorkloadHealthProgressing,
		},
		{
			name:  "not available yet is progressing",
			kind:  "deployment",
			ready: 2, desired: 2,
			conds:      []workloadCondition{{Type: "Available", Status: "False", Reason: "MinimumReplicasUnavailable"}},
			wantHealth: hub.WorkloadHealthProgressing,
		},
		{
			name:  "missing conditions is progressing",
			kind:  "deployment",
			ready: 1, desired: 1,
			conds:      nil,
			wantHealth: hub.WorkloadHealthProgressing,
		},
		{
			name:  "ready statefulset without conditions is healthy",
			kind:  "statefulset",
			ready: 3, desired: 3,
			conds:      nil, // real apps/v1 StatefulSets never publish an Available condition
			wantHealth: hub.WorkloadHealthHealthy,
		},
		{
			name:  "statefulset rollout shortfall stays progressing",
			kind:  "statefulset",
			ready: 2, desired: 3,
			conds:      nil,
			wantHealth: hub.WorkloadHealthProgressing,
		},
		{
			name:  "stalled rollout is degraded",
			kind:  "deployment",
			ready: 0, desired: 3,
			conds: []workloadCondition{
				{Type: "Progressing", Status: "False", Reason: "ProgressDeadlineExceeded", Message: "exceeded progress deadline"},
				{Type: "Available", Status: "True"},
			},
			wantHealth: hub.WorkloadHealthDegraded,
		},
		{
			name:  "replica mismatch past threshold is degraded",
			kind:  "deployment",
			ready: 0, desired: 3,
			conds:      []workloadCondition{{Type: "Available", Status: "False", Reason: "MinimumReplicasUnavailable"}},
			wantHealth: hub.WorkloadHealthDegraded,
		},
		{
			name:  "one-replica shortfall stays progressing",
			kind:  "deployment",
			ready: 2, desired: 3,
			conds:      []workloadCondition{{Type: "Available", Status: "True"}},
			wantHealth: hub.WorkloadHealthProgressing,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := computeWorkloadHealth(tc.kind, tc.ready, tc.desired, tc.conds)
			if got != tc.wantHealth {
				t.Errorf("health = %q, want %q", got, tc.wantHealth)
			}
		})
	}
}

// TestWorkloadImageTag pins the running-version fallbacks: the primary
// container tag, no tag → latest, digest-pinned → "", registry-port
// colons ignored.
func TestWorkloadImageTag(t *testing.T) {
	tests := []struct{ image, want string }{
		{"ghcr.io/wrossmorrow/k8s-agents:v1.2.3", "v1.2.3"},
		{"nginx:1.27", "1.27"},
		{"registry.example.com:5000/team/app:v9", "v9"},
		{"ghcr.io/org/repo@sha256:abc123", ""},
		{"plain-image", "latest"},
		{"", ""},
	}
	for _, tc := range tests {
		if got := imageTagFromRef(tc.image); got != tc.want {
			t.Errorf("imageTagFromRef(%q) = %q, want %q", tc.image, got, tc.want)
		}
	}
}

func TestWorkloadVersionLabelWins(t *testing.T) {
	spec := corev1.PodSpec{Containers: []corev1.Container{{Name: "hub", Image: "repo/app:v2"}}}
	version, tag := workloadVersion(map[string]string{AppVersionLabel: "3.0.0"}, spec, "hub")
	if version != "3.0.0" || tag != "v2" {
		t.Errorf("version=%q tag=%q, want 3.0.0 / v2", version, tag)
	}
	version, tag = workloadVersion(nil, spec, "hub")
	if version != "v2" || tag != "v2" {
		t.Errorf("fallback: version=%q tag=%q, want v2 / v2", version, tag)
	}
}

// TestWorkloadWatcherObserves drives the informer path with a fake
// clientset: configured workloads surface with their DTO fields;
// unconfigured workloads in the same namespace never leak.
func TestWorkloadWatcherObserves(t *testing.T) {
	healthy := workloadDeploymentFor("prod", "k8s-agents-hub", "ghcr.io/wrossmorrow/k8s-agents:v1.5.0",
		map[string]string{AppVersionLabel: "1.5.0"}, 2, 2, []appsv1.DeploymentCondition{availableCond("True")})
	// No Available condition: real apps/v1 StatefulSets never emit one.
	rolling := workloadStatefulSetFor("prod", "redis", "redis:7.2", nil, 3, 2, nil)
	unwatched := workloadDeploymentFor("prod", "not-configured", "other:1", nil, 1, 1,
		[]appsv1.DeploymentCondition{availableCond("True")})
	client := k8sfake.NewSimpleClientset(toWorkloadObjects(healthy, rolling, unwatched)...)

	watcher := NewWorkloadWatcher(client, []hub.WorkloadSpec{
		{Repo: "wrossmorrow/interactive-coding-kubernetes", Environment: "prod", Namespace: "prod", Kind: "Deployment", Name: "k8s-agents-hub"},
		{Repo: "wrossmorrow/interactive-coding-kubernetes", Environment: "prod", Namespace: "prod", Kind: "statefulset", Name: "redis"},
		{Repo: "wrossmorrow/interactive-coding-kubernetes", Environment: "prod", Namespace: "prod", Kind: "daemonset", Name: "bogus"},
	})
	defer watcher.Stop()

	if ns := watcher.Namespaces(); len(ns) != 1 || ns[0] != "prod" {
		t.Fatalf("namespaces = %v, want [prod]", ns)
	}
	var got []hub.WorkloadStatus
	waitUntil(t, func() bool {
		got = watcher.Workloads()
		return len(got) == 2
	})
	byName := map[string]hub.WorkloadStatus{}
	for _, wl := range got {
		byName[wl.Name] = wl
	}
	hubWl, ok := byName["k8s-agents-hub"]
	if !ok {
		t.Fatalf("expected k8s-agents-hub workload, got %+v", got)
	}
	if hubWl.Kind != "deployment" || hubWl.RunningVersion != "1.5.0" || hubWl.ImageTag != "v1.5.0" {
		t.Errorf("deployment overlay: %+v", hubWl)
	}
	if hubWl.ReadyReplicas != 2 || hubWl.DesiredReplicas != 2 || hubWl.Health != hub.WorkloadHealthHealthy {
		t.Errorf("deployment replicas/health: %+v", hubWl)
	}
	if hubWl.Repo == "" || hubWl.Environment != "prod" || hubWl.ObservedAt == "" {
		t.Errorf("deployment identity: %+v", hubWl)
	}
	stsWl, ok := byName["redis"]
	if !ok {
		t.Fatalf("expected redis workload, got %+v", got)
	}
	if stsWl.Kind != "statefulset" || stsWl.RunningVersion != "7.2" || stsWl.Health != hub.WorkloadHealthProgressing {
		t.Errorf("statefulset overlay: %+v", stsWl)
	}
	if stsWl.ReadyReplicas != 2 || stsWl.DesiredReplicas != 3 {
		t.Errorf("statefulset replicas: %+v", stsWl)
	}
}

// TestWorkloadStatefulSetHealthyWithoutConditions pins the real-cluster
// steady state: a fully-ready StatefulSet with zero conditions (apps/v1
// StatefulSets never publish an Available condition) reports healthy, not
// a self-contradictory "waiting for 3/3 replicas ready".
func TestWorkloadStatefulSetHealthyWithoutConditions(t *testing.T) {
	db := workloadStatefulSetFor("prod", "db", "postgres:16", nil, 3, 3, nil)
	client := k8sfake.NewSimpleClientset(toWorkloadObjects(db)...)
	watcher := NewWorkloadWatcher(client, []hub.WorkloadSpec{
		{Repo: "org/repo", Environment: "prod", Namespace: "prod", Kind: "statefulset", Name: "db"},
	})
	defer watcher.Stop()
	var got []hub.WorkloadStatus
	waitUntil(t, func() bool {
		got = watcher.Workloads()
		return len(got) == 1
	})
	if got[0].Health != hub.WorkloadHealthHealthy {
		t.Errorf("ready statefulset must be healthy, got %q (%q)", got[0].Health, got[0].Message)
	}
	if got[0].DesiredReplicas != 3 || got[0].ReadyReplicas != 3 {
		t.Errorf("statefulset replicas: %+v", got[0])
	}
}

// TestWorkloadDesiredReplicasFromSpec pins the desired side to
// Spec.Replicas: a Deployment whose controller cannot create pods (quota
// exhausted) keeps Status.Replicas at 0 while Spec.Replicas is 3 — the
// watcher must report desired=3/degraded, not "healthy, no replicas
// desired"; nil Spec.Replicas defaults to 1.
func TestWorkloadDesiredReplicasFromSpec(t *testing.T) {
	stuck := workloadDeploymentFor("prod", "web", "nginx:1.27", nil, 3, 0,
		[]appsv1.DeploymentCondition{availableCond("False")})
	stuck.Status.Replicas = 0 // no pods ever created despite spec.replicas=3
	nilSpec := workloadDeploymentFor("prod", "default-one", "nginx:1.27", nil, 3, 0, nil)
	nilSpec.Spec.Replicas = nil
	nilSpec.Status.Replicas = 0
	client := k8sfake.NewSimpleClientset(toWorkloadObjects(stuck, nilSpec)...)
	watcher := NewWorkloadWatcher(client, []hub.WorkloadSpec{
		{Repo: "org/repo", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "web"},
		{Repo: "org/repo2", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "default-one"},
	})
	defer watcher.Stop()
	var got []hub.WorkloadStatus
	waitUntil(t, func() bool {
		got = watcher.Workloads()
		return len(got) == 2
	})
	byName := map[string]hub.WorkloadStatus{}
	for _, wl := range got {
		byName[wl.Name] = wl
	}
	web := byName["web"]
	if web.DesiredReplicas != 3 || web.ReadyReplicas != 0 {
		t.Fatalf("quota-stuck deployment must report desired=3, got %+v", web)
	}
	if web.Health != hub.WorkloadHealthDegraded {
		t.Errorf("quota-stuck deployment must be degraded, got %q (%q)", web.Health, web.Message)
	}
	if d := byName["default-one"]; d.DesiredReplicas != 1 {
		t.Errorf("nil spec.replicas must default to 1, got %+v", d)
	}
}

// TestWorkloadWatcherDropsInvalidSpecs proves malformed specs never
// produce informers or output (fail-safe construction).
func TestWorkloadWatcherDropsInvalidSpecs(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	watcher := NewWorkloadWatcher(client, []hub.WorkloadSpec{
		{Repo: "", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "x"},
		{Repo: "a/b", Environment: "prod", Namespace: "", Kind: "deployment", Name: "x"},
		{Repo: "a/b", Environment: "prod", Namespace: "prod", Kind: "pod", Name: "x"},
	})
	defer watcher.Stop()
	if len(watcher.specs) != 0 {
		t.Fatalf("expected 0 valid specs, got %+v", watcher.specs)
	}
	if wl := watcher.Workloads(); len(wl) != 0 {
		t.Fatalf("expected no workloads, got %+v", wl)
	}
}

// TestWorkloadWatcherDupsLog proves a duplicate ns/kind/name spec is
// dropped with a logged warning (first spec wins) instead of vanishing
// silently: the losing repo's board/deployments view would otherwise be
// empty with no signal for the operator.
func TestWorkloadWatcherDupsLog(t *testing.T) {
	client := k8sfake.NewSimpleClientset()
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)
	watcher := NewWorkloadWatcher(client, []hub.WorkloadSpec{
		{Repo: "org/a", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "shared"},
		{Repo: "org/b", Environment: "prod", Namespace: "prod", Kind: "deployment", Name: "shared"},
	})
	defer watcher.Stop()
	if len(watcher.specs) != 1 || watcher.specs[0].Repo != "org/a" {
		t.Fatalf("expected first spec to win, got %+v", watcher.specs)
	}
	out := buf.String()
	if !strings.Contains(out, "org/a") || !strings.Contains(out, "org/b") || !strings.Contains(out, "duplicate") {
		t.Fatalf("expected duplicate-spec warning naming both repos, got log: %q", out)
	}
}
