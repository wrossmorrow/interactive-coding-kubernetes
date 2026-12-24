package k8s

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestSumPodRequestsSumsContainersAndSidecars verifies SumPodRequests totals
// CPU, memory, and ephemeral-storage across the agent container AND the
// restartable envoy/github-auth sidecars (issue #913: the reservation must
// cover the whole pod, not just the agent).
func TestSumPodRequestsSumsContainersAndSidecars(t *testing.T) {
	t.Parallel()
	pod := &corev1.Pod{Spec: corev1.PodSpec{
		Containers: []corev1.Container{{
			Name: "agent",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU:              resource.MustParse("1"),
				corev1.ResourceMemory:           resource.MustParse("2Gi"),
				corev1.ResourceEphemeralStorage: resource.MustParse("4Gi"),
			}},
		}},
		InitContainers: []corev1.Container{{
			Name: "envoy",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("512Mi"),
			}},
		}, {
			Name: "github-auth",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("50m"),
				corev1.ResourceMemory: resource.MustParse("64Mi"),
			}},
		}},
	}}
	got := SumPodRequests(pod)
	want := sessions.PodRequests{
		CPUMillis:      1550,
		MemBytes:       2<<30 + 512<<20 + 64<<20,
		EphemeralBytes: 4 << 30,
	}
	if got != want {
		t.Fatalf("SumPodRequests = %+v, want %+v", got, want)
	}
}

// TestPodSpawnerPodRequestsRenderedPodTotals verifies the PodRequestsProvider
// capability the hub stamps at spawn/rejoin: PodSpawner.PodRequests reports
// the rendered pod's total requests (agent + envoy + github-auth sidecars).
func TestPodSpawnerPodRequestsRenderedPodTotals(t *testing.T) {
	t.Parallel()
	cfg := PodConfig{}.WithDefaults()
	spec := hub.SpawnSpec{
		SessionID:   "019dbbc7-1111-2222-3333-444455556666",
		SessionKind: sessions.KindInteractive,
		Toolchain:   "golang",
	}
	p := &PodSpawner{cfg: cfg}
	got := p.PodRequests(spec)

	want := SumPodRequests(BuildSandboxPod(cfg, spec))
	if got != want {
		t.Fatalf("PodSpawner.PodRequests = %+v, want rendered pod totals %+v", got, want)
	}
	// Medium golang interactive: agent requests 2 CPU / 4Gi / 8Gi; the
	// restartable sidecars must add on top, not replace.
	if got.CPUMillis < 2050 {
		t.Fatalf("CPUMillis = %d, want >= 2050 (agent 2000m + sidecars)", got.CPUMillis)
	}
	if got.MemBytes < 4<<30 {
		t.Fatalf("MemBytes = %d, want >= 4Gi (agent) + sidecars", got.MemBytes)
	}
	if got.EphemeralBytes < 8<<30 {
		t.Fatalf("EphemeralBytes = %d, want >= 8Gi (agent) + sidecars", got.EphemeralBytes)
	}
}
