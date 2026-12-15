package k8s

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

// toObjects boxes events for the fake clientset constructor.
func toObjects(events []corev1.Event) []runtime.Object {
	objs := make([]runtime.Object, 0, len(events))
	for i := range events {
		objs = append(objs, &events[i])
	}
	return objs
}

// ── issue #426: K8sEventWatcher (bounded in-memory event ring) ──

// eventFor builds one core/v1 Event for the fake clientset.
func eventFor(ns, name, objName, typ, reason string, when time.Time, count int32) *corev1.Event {
	mt := metav1.NewTime(when)
	micro := metav1.NewMicroTime(when)
	return &corev1.Event{
		ObjectMeta:          metav1.ObjectMeta{Namespace: ns, Name: name},
		InvolvedObject:      corev1.ObjectReference{Kind: "Pod", Name: objName, Namespace: ns},
		Type:                typ,
		Reason:              reason,
		Message:             reason + " message",
		Count:               count,
		EventTime:           micro,
		FirstTimestamp:      mt,
		LastTimestamp:       mt,
		ReportingController: "kubelet",
	}
}

// waitUntil polls cond until it holds or the deadline passes (the informer
// starts lazily on the first query and delivers asynchronously).
func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timed out waiting for informer cache to converge")
}

func TestEventWatchRingBufferBound(t *testing.T) {
	base := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	var events []corev1.Event
	for i := range 450 {
		events = append(events, *eventFor("agents", fmt.Sprintf("ev-%03d", i), fmt.Sprintf("sess-%03d", i), "Normal", "Scheduled", base.Add(time.Duration(i)*time.Second), 1))
	}
	client := k8sfake.NewSimpleClientset(toObjects(events)...)
	w := NewK8sEventWatcher(client, []string{"agents"})
	w.ringSize = 300 // keep the ring bound small so the test stays fast
	defer w.Stop()

	waitUntil(t, func() bool { return len(w.Events("", "", "")) > 0 })
	// Converged once the newest seeded event has been delivered (the ring
	// prunes older ones, so the length alone cannot signal completion).
	waitUntil(t, func() bool {
		for _, ev := range w.Events("", "", "") {
			if ev.ObjectName == "sess-449" {
				return true
			}
		}
		return false
	})

	got := w.Events("", "", "")
	if len(got) != 300 {
		t.Fatalf("expected ring bound of 300, got %d", len(got))
	}
	// The retained window must be the newest events by timestamp: the last
	// seed (ev-449) survives and the oldest (ev-000) is pruned.
	last := got[len(got)-1]
	if last.ObjectName != "sess-449" {
		t.Errorf("expected newest retained event sess-449, got %s", last.ObjectName)
	}
	for _, ev := range got {
		if ev.ObjectName == "sess-000" {
			t.Fatal("oldest event should have been pruned")
		}
	}
}

func TestEventWatchPrunePerNamespace(t *testing.T) {
	base := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	var evs []corev1.Event
	for i := range 350 {
		evs = append(evs, *eventFor("busy", fmt.Sprintf("ev-%03d", i), "pod", "Warning", "FailedScheduling", base.Add(time.Duration(i)*time.Second), 1))
	}
	evs = append(evs, *eventFor("quiet", "keep-me", "pod", "Normal", "Pulled", base, 1))
	client := k8sfake.NewSimpleClientset(toObjects(evs)...)
	w := NewK8sEventWatcher(client, []string{"busy", "quiet"})
	w.ringSize = 300
	defer w.Stop()

	waitUntil(t, func() bool { return len(w.Events("busy", "", "")) == 300 })

	// The busy namespace is pruned to its bound; the quiet namespace keeps
	// its single event untouched (per-namespace prune).
	if got := len(w.Events("busy", "", "")); got != 300 {
		t.Fatalf("busy namespace: expected 300 retained, got %d", got)
	}
	quiet := w.Events("quiet", "", "")
	if len(quiet) != 1 || quiet[0].Reason != "Pulled" {
		t.Fatalf("quiet namespace: expected its 1 event retained, got %+v", quiet)
	}
}

func TestEventWatchFilterSemantics(t *testing.T) {
	base := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	client := k8sfake.NewSimpleClientset(toObjects([]corev1.Event{
		*eventFor("agents", "w1", "sess-1", "Warning", "FailedScheduling", base.Add(1*time.Second), 2),
		*eventFor("agents", "n1", "sess-1", "Normal", "Pulled", base.Add(2*time.Second), 1),
		*eventFor("agents", "w2", "sess-2", "Warning", "BackOff", base.Add(3*time.Second), 1),
		*eventFor("runners", "w3", "sess-1", "Warning", "Quota", base.Add(4*time.Second), 1),
		// Issue #503 review: rollout failures land on <workload>-<hash> Pods
		// and ReplicaSets, never on the Deployment name itself.
		*eventFor("agents", "f1", "web-7d9f8b-x2kq9", "Warning", "ImagePullBackOff", base.Add(5*time.Second), 1),
		*eventFor("agents", "f2", "web-7d9f8b", "Warning", "FailedCreate", base.Add(6*time.Second), 1),
		*eventFor("agents", "f3", "web", "Normal", "NewReplicaSetAvailable", base.Add(7*time.Second), 1),
		// Sibling sharing the stem but not the "-" boundary must not match.
		*eventFor("agents", "f4", "webshop-pod", "Warning", "Unhealthy", base.Add(8*time.Second), 1),
	})...)
	w := NewK8sEventWatcher(client, []string{"agents", "runners"})
	defer w.Stop()

	waitUntil(t, func() bool { return len(w.Events("", "", "")) == 8 })

	if ns := w.Namespaces(); len(ns) != 2 || ns[0] != "agents" || ns[1] != "runners" {
		t.Errorf("expected sorted [agents runners], got %v", ns)
	}
	// No filters: everything, oldest first.
	all := w.Events("", "", "")
	if len(all) != 8 || all[0].Reason != "FailedScheduling" || all[7].Reason != "Unhealthy" {
		t.Errorf("expected all 8 events oldest-first, got %+v", all)
	}
	// Namespace filter never crosses configured namespaces.
	if got := w.Events("runners", "", ""); len(got) != 1 || got[0].Reason != "Quota" {
		t.Errorf("namespace filter broken: %+v", got)
	}
	if got := w.Events("unknown-ns", "", ""); len(got) != 0 {
		t.Errorf("unknown namespace must match nothing, got %+v", got)
	}
	// Object + type filters.
	if got := w.Events("agents", "sess-1", ""); len(got) != 2 {
		t.Errorf("object filter broken: %+v", got)
	}
	if got := w.Events("", "", "Warning"); len(got) != 6 {
		t.Errorf("type filter broken: %+v", got)
	}
	if got := w.Events("agents", "sess-1", "Warning"); len(got) != 1 || got[0].Reason != "FailedScheduling" {
		t.Errorf("combined filters broken: %+v", got)
	}
	if got := w.Events("", "", "warning"); len(got) != 6 {
		t.Errorf("type filter must match case-insensitively: %+v", got)
	}
	// Family filter (issue #503 review): "web" matches the exact name plus
	// the "web-<suffix>" ReplicaSet/Pod family, but not "webshop-pod".
	family := w.Events("", "web", "")
	if len(family) != 3 {
		t.Fatalf("family filter: expected 3 events (web, web-7d9f8b, web-7d9f8b-x2kq9), got %+v", family)
	}
	for _, ev := range family {
		if ev.ObjectName != "web" && !strings.HasPrefix(ev.ObjectName, "web-") {
			t.Errorf("family filter leaked %+v", ev)
		}
	}
	if got := w.Events("", "webshop", ""); len(got) != 1 || got[0].Reason != "Unhealthy" {
		t.Errorf("family filter must require the '-' boundary, got %+v", got)
	}
}

func TestEventWatchCountUpdateReplacesInPlace(t *testing.T) {
	base := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	client := k8sfake.NewSimpleClientset(toObjects([]corev1.Event{
		*eventFor("agents", "ev-1", "sess-1", "Warning", "FailedScheduling", base, 1),
	})...)
	w := NewK8sEventWatcher(client, []string{"agents"})
	defer w.Stop()

	waitUntil(t, func() bool {
		got := w.Events("", "", "")
		return len(got) == 1 && got[0].Count == 1
	})
	// The apiserver updates the same object (Count bump); the watcher must
	// replace the row, not duplicate it.
	updated := eventFor("agents", "ev-1", "sess-1", "Warning", "FailedScheduling", base.Add(5*time.Second), 7)
	client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("events"), updated, "agents")

	waitUntil(t, func() bool {
		got := w.Events("", "", "")
		return len(got) == 1 && got[0].Count == 7
	})
	if got := w.Events("", "", ""); len(got) != 1 {
		t.Fatalf("expected the updated event in place, got %+v", got)
	}
}

// ── series aggregation (issue #429 review): LastObservedTime + Series.Count ──

// seriesEventFor builds a series-aggregated Event the way the modern events
// path records recurring warnings: EventTime stays fixed at the first
// observation while Series.LastObservedTime advances with the occurrence count.
func seriesEventFor(ns, name, objName, reason string, first, lastObserved time.Time, seriesCount, legacyCount int32) *corev1.Event {
	ev := eventFor(ns, name, objName, "Warning", reason, first, legacyCount)
	ev.Series = &corev1.EventSeries{
		Count:            seriesCount,
		LastObservedTime: metav1.NewMicroTime(lastObserved),
	}
	return ev
}

func TestEventTimestampPrefersSeriesLastObserved(t *testing.T) {
	first := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	lastObserved := first.Add(3 * time.Hour)

	// Series event: LastObservedTime wins over the fixed EventTime.
	seriesEv := seriesEventFor("agents", "ev-1", "sess-1", "FailedScheduling", first, lastObserved, 42, 0)
	if got := eventTimestamp(seriesEv); !got.Equal(lastObserved) {
		t.Errorf("series event: expected last-observed %s, got %s", lastObserved, got)
	}
	// Zero LastObservedTime falls back to EventTime.
	zeroSeries := seriesEventFor("agents", "ev-2", "sess-2", "BackOff", first, time.Time{}, 5, 0)
	zeroSeries.Series.LastObservedTime = metav1.MicroTime{}
	if got := eventTimestamp(zeroSeries); !got.Equal(first) {
		t.Errorf("zero LastObservedTime: expected first-observed fallback %s, got %s", first, got)
	}
	// No series: legacy behavior unchanged (EventTime).
	legacyEv := eventFor("agents", "ev-3", "sess-3", "Normal", "Scheduled", lastObserved, 1)
	if got := eventTimestamp(legacyEv); !got.Equal(lastObserved) {
		t.Errorf("legacy event: expected EventTime %s, got %s", lastObserved, got)
	}
}

func TestEventWatchSeriesEventRetainedAndCounted(t *testing.T) {
	// A still-firing series event whose FIRST occurrence is old must survive
	// the ring prune (retention keys off last-observed, not first-observed)
	// and report Series.Count, not the stale legacy count.
	old := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	now := old.Add(time.Hour)
	events := []*corev1.Event{
		seriesEventFor("agents", "fs-1", "sess-1", "FailedScheduling", old, now, 99, 1),
	}
	// Fill the ring with 300 one-off events first-observed BEFORE the series
	// event's last-observed time; under first-observed retention the firing
	// series event would be the one evicted.
	for i := range 300 {
		events = append(events, eventFor("agents", fmt.Sprintf("ev-%03d", i), "pod", "Normal", "Scheduled", old.Add(time.Duration(i)*time.Millisecond), 1))
	}
	objs := make([]runtime.Object, 0, len(events)+1)
	for _, ev := range events {
		objs = append(objs, ev)
	}
	client := k8sfake.NewSimpleClientset(objs...)
	w := NewK8sEventWatcher(client, []string{"agents"})
	w.ringSize = 300
	defer w.Stop()

	waitUntil(t, func() bool {
		for _, ev := range w.Events("", "", "") {
			if ev.Reason == "FailedScheduling" && ev.Count == 99 {
				return true
			}
		}
		return false
	})

	got := w.Events("", "", "")
	if len(got) != 300 {
		t.Fatalf("expected ring bound of 300, got %d", len(got))
	}
	var fs *int
	for i, ev := range got {
		if ev.Reason == "FailedScheduling" {
			fs = &i
			if ev.Time != now.Format(time.RFC3339) {
				t.Errorf("series event should carry last-observed time %s, got %s", now.Format(time.RFC3339), ev.Time)
			}
			if ev.Count != 99 {
				t.Errorf("series event should carry Series.Count 99, got %d", ev.Count)
			}
		}
	}
	if fs == nil {
		t.Fatal("actively-firing series event was pruned despite newest last-observed time")
	}
	// Retained events stay sorted oldest-first by last-observed time.
	for i := 1; i < len(got); i++ {
		if got[i-1].Time > got[i].Time {
			t.Fatalf("events out of order at %d: %q > %q", i, got[i-1].Time, got[i].Time)
		}
	}
}
