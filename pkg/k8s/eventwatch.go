package k8s

import (
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

// DefaultK8sEventRingSize bounds the per-namespace in-memory event history
// (issue #426): the newest ~300 events per configured namespace are
// retained by last-observed timestamp. Events are ephemeral apiserver
// state anyway (TTL'd ~24h+), so the ring is only a UI window, not an
// archive — nothing here is ever written back to the cluster or to the
// session store.
const DefaultK8sEventRingSize = 300

// watchedEvent pairs a stored event with the stable apiserver event key
// (namespace/name) used to replace repeated observations of the same Event
// object (the apiserver updates Count/lastTimestamp instead of creating a
// new object).
type watchedEvent struct {
	key string
	ev  hub.K8sEvent
}

// K8sEventWatcher is the per-replica in-memory Kubernetes event surface
// behind GET /api/k8s-events (issue #426). It runs one core/v1 Event
// shared informer per configured namespace (client-go shared informers,
// started lazily on the first query) and keeps a bounded ring buffer per
// namespace retained by last-observed timestamp. It implements
// hub.K8sEventSource; the hub only reads — this watcher never writes to
// the apiserver, and the events never ride the /api/hub/events SSE bus.
type K8sEventWatcher struct {
	clientset  kubernetes.Interface
	namespaces []string // configured namespaces, sorted + deduped
	ringSize   int

	mu      sync.Mutex
	started bool
	stopCh  chan struct{}
	byNS    map[string][]watchedEvent          // namespace -> retained events
	indexes map[string]map[string]watchedEvent // namespace -> event key -> slot (for Count updates)
}

var _ hub.K8sEventSource = (*K8sEventWatcher)(nil)

// NewK8sEventWatcher builds the watcher for the given namespaces. The
// informers are not started here: they launch lazily on the first query
// (Events), so an install that never opens the events surface pays nothing.
// Empty/whitespace-only namespaces are dropped; the caller (cmd/session-hub)
// only constructs a watcher when at least one namespace is configured.
func NewK8sEventWatcher(clientset kubernetes.Interface, namespaces []string) *K8sEventWatcher {
	var cleaned []string
	seen := make(map[string]bool, len(namespaces))
	for _, ns := range namespaces {
		ns = strings.TrimSpace(ns)
		if ns == "" || seen[ns] {
			continue
		}
		seen[ns] = true
		cleaned = append(cleaned, ns)
	}
	sort.Strings(cleaned)
	return &K8sEventWatcher{
		clientset:  clientset,
		namespaces: cleaned,
		ringSize:   DefaultK8sEventRingSize,
		byNS:       make(map[string][]watchedEvent, len(cleaned)),
		indexes:    make(map[string]map[string]watchedEvent, len(cleaned)),
	}
}

// Namespaces returns the configured (sorted, deduped) namespace list.
func (w *K8sEventWatcher) Namespaces() []string {
	out := make([]string, len(w.namespaces))
	copy(out, w.namespaces)
	return out
}

// ensureStarted lazily starts one Event informer per configured namespace.
// Safe to call from any goroutine; only the first call starts anything.
func (w *K8sEventWatcher) ensureStarted() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started || w.clientset == nil || len(w.namespaces) == 0 {
		return
	}
	w.started = true
	w.stopCh = make(chan struct{})
	for _, ns := range w.namespaces {
		factory := informers.NewSharedInformerFactoryWithOptions(w.clientset, 0, informers.WithNamespace(ns))
		inf := factory.Core().V1().Events().Informer()
		if _, err := inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    func(obj any) { w.record(obj) },
			UpdateFunc: func(_, obj any) { w.record(obj) },
		}); err != nil {
			log.Printf("k8s-events: adding informer handler for namespace %s: %v", ns, err)
		}
		factory.Start(w.stopCh)
	}
	log.Printf("k8s-events: watching core/v1 events in %d namespace(s): %s", len(w.namespaces), strings.Join(w.namespaces, ", "))
}

// Stop halts the informers (idempotent; safe before ever starting).
func (w *K8sEventWatcher) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopCh != nil {
		close(w.stopCh)
		w.stopCh = nil
	}
}

// record converts one informer event and inserts or replaces it in the
// namespace ring buffer, pruning to the bound. UpdateFunc replays through
// the same path so the apiserver's Count/lastTimestamp bumps land in place
// instead of duplicating the row.
func (w *K8sEventWatcher) record(obj any) {
	if _, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		// Deleted events are not interesting for the provisioning banner;
		// the stale copy stays until the ring prunes it.
		return
	}
	ev, ok := obj.(*corev1.Event)
	if !ok || ev == nil {
		return
	}
	// For series-aggregated events the occurrence count lives in
	// Series.Count; take the larger of it and the legacy Count so a firing
	// series event never reports a stale (possibly zero) count.
	count := ev.Count
	if ev.Series != nil && ev.Series.Count > count {
		count = ev.Series.Count
	}
	he := hub.K8sEvent{
		Time:       eventTimestamp(ev).UTC().Format(time.RFC3339),
		Namespace:  ev.Namespace,
		ObjectName: ev.InvolvedObject.Name,
		ObjectKind: ev.InvolvedObject.Kind,
		Type:       ev.Type,
		Reason:     ev.Reason,
		Message:    ev.Message,
		Count:      count,
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	list := w.byNS[ev.Namespace]
	if w.indexes[ev.Namespace] == nil {
		w.indexes[ev.Namespace] = make(map[string]watchedEvent)
	}
	slot := watchedEvent{key: ev.Name, ev: he}
	if _, exists := w.indexes[ev.Namespace][ev.Name]; exists {
		// Known event: replace in place (the apiserver bumps Count /
		// lastTimestamp on the same object rather than creating a new one).
		for i := range list {
			if list[i].key == ev.Name {
				list[i] = slot
				break
			}
		}
		w.indexes[ev.Namespace][ev.Name] = slot
		w.pruneLocked(ev.Namespace)
		return
	}
	w.byNS[ev.Namespace] = append(list, slot)
	w.indexes[ev.Namespace][ev.Name] = slot
	w.pruneLocked(ev.Namespace)
}

// pruneLocked trims the namespace ring to the newest ringSize slots by
// last-observed timestamp and rebuilds the key index. Caller holds w.mu.
func (w *K8sEventWatcher) pruneLocked(ns string) {
	list := w.byNS[ns]
	if len(list) <= w.ringSize {
		return
	}
	sort.SliceStable(list, func(i, j int) bool { return list[i].ev.Time < list[j].ev.Time })
	trimmed := make([]watchedEvent, w.ringSize)
	copy(trimmed, list[len(list)-w.ringSize:])
	w.byNS[ns] = trimmed
	idx := make(map[string]watchedEvent, len(trimmed))
	for _, slot := range trimmed {
		idx[slot.key] = slot
	}
	w.indexes[ns] = idx
}

// eventTimestamp picks the last-observed timestamp on an Event. Repeated
// occurrences of the same event are aggregated into Event.Series by the
// modern events path: EventTime stays fixed at the FIRST observation and
// only Series.LastObservedTime advances, so Series wins when present (the
// apiserver-side events.k8s.io conversion does not guarantee the deprecated
// legacy fields are fresh either). This ordering keeps the ring's prune,
// sort, and UI display honest for events that are actively firing
// (FailedScheduling/BackOff/Unhealthy).
func eventTimestamp(ev *corev1.Event) time.Time {
	if ev.Series != nil && !ev.Series.LastObservedTime.IsZero() {
		return ev.Series.LastObservedTime.Time
	}
	if !ev.EventTime.IsZero() {
		return ev.EventTime.Time
	}
	if !ev.LastTimestamp.IsZero() {
		return ev.LastTimestamp.Time
	}
	if !ev.FirstTimestamp.IsZero() {
		return ev.FirstTimestamp.Time
	}
	return ev.CreationTimestamp.Time
}

// Events returns the retained events matching the filters, oldest first.
// Empty filters mean "all": namespace == "" searches every configured
// namespace, objectName == "" matches every involved object, eventType == ""
// matches both Warning and Normal (matched case-insensitively). Unknown
// namespaces match nothing.
//
// The objectName filter is family-aware: it matches the exact involvedObject
// name plus the "<name>-<suffix>" family, because rollout failures surface
// as events on Pods and ReplicaSets named "<workload>-<hash>" which never
// equal the Deployment/StatefulSet name itself.
func (w *K8sEventWatcher) Events(namespace, objectName, eventType string) []hub.K8sEvent {
	w.ensureStarted()
	namespace = strings.TrimSpace(namespace)
	objectName = strings.TrimSpace(objectName)
	eventType = strings.TrimSpace(eventType)
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []hub.K8sEvent
	for _, ns := range w.namespaces {
		if namespace != "" && ns != namespace {
			continue
		}
		for _, slot := range w.byNS[ns] {
			ev := slot.ev
			if objectName != "" && ev.ObjectName != objectName && !strings.HasPrefix(ev.ObjectName, objectName+"-") {
				continue
			}
			if eventType != "" && !strings.EqualFold(ev.Type, eventType) {
				continue
			}
			out = append(out, ev)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Time < out[j].Time })
	return out
}
