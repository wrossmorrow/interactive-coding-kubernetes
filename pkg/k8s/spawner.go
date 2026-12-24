package k8s

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"net/http"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// PodSpawner implements hub.Spawner by managing per-session sandbox Pods in
// Kubernetes (GKE Autopilot).
type PodSpawner struct {
	client          kubernetes.Interface
	cfg             PodConfig
	onExit          func(sessionID string)
	skipHealthCheck bool // enabled in fake-clientset unit tests

	mu        sync.RWMutex
	endpoints map[string]string // sessionID -> http://<podIP>:<port>
	replacing map[string]int    // sessionID -> number of Spawns mid delete->create replacement
	validated map[string]validatedEndpoint

	// Polling tunables, overridable in unit tests.
	exitPoll     time.Duration // watchExit poll interval
	deleteWait   time.Duration // waitDeleted deadline
	healthyWait  time.Duration // waitPodHealthy deadline
	liveCheckTTL time.Duration // Endpoint live-validation memo TTL
}

// validatedEndpoint records when Endpoint last verified an endpoint against
// Kubernetes, so the proxy hot path does not pay a Pods Get per request.
type validatedEndpoint struct {
	endpoint string
	at       time.Time
}

// NewPodSpawner constructs a Kubernetes PodSpawner.
func NewPodSpawner(client kubernetes.Interface, cfg PodConfig, onExit func(sessionID string)) *PodSpawner {
	return &PodSpawner{
		client:       client,
		cfg:          cfg.WithDefaults(),
		onExit:       onExit,
		endpoints:    map[string]string{},
		replacing:    map[string]int{},
		validated:    map[string]validatedEndpoint{},
		exitPoll:     3 * time.Second,
		deleteWait:   45 * time.Second,
		healthyWait:  60 * time.Second,
		liveCheckTTL: 1 * time.Second,
	}
}

func (p *PodSpawner) ensureNamespacePolicies(ctx context.Context, spec hub.SpawnSpec) error {
	if err := p.cfg.Validate(); err != nil {
		return fmt.Errorf("invalid k8s pod config: %w", err)
	}
	bsCM, err := BuildEnvoyBootstrapConfigMap(p.cfg, spec)
	if err != nil {
		return fmt.Errorf("render envoy bootstrap ConfigMap: %w", err)
	}
	if err := p.ensureConfigMap(ctx, bsCM); err != nil {
		return err
	}
	// The server-options ConfigMap feeds the decision-point sidecar
	// (proctor address, server options, CA). Static mode (issue #415)
	// has no decision-point, so it is only managed in dynamic-grants
	// mode; an existing options CM from an earlier dynamic rollout is
	// left untouched (never mounted by static pods).
	if p.cfg.DynamicGrants {
		if err := p.ensureConfigMap(ctx, BuildDecisionPointServerOptionsConfigMap(p.cfg)); err != nil {
			return err
		}
	}

	// Derive the hub egress port from the hub URL the sandboxes are pointed at
	// so split-listener mode (hub URL on the internal port) is reachable from
	// sandbox pods. The ingress rule is unchanged: session-hub still dials the
	// pod's own SessiondPort.
	hubPort := HubPortFromURL(spec.HubURL, p.cfg.SessiondPort)
	np := BuildSandboxNetworkPolicy(p.cfg, hubPort)
	if existing, err := p.client.NetworkingV1().NetworkPolicies(p.cfg.Namespace).Get(ctx, np.Name, metav1.GetOptions{}); apierrors.IsNotFound(err) {
		if _, cerr := p.client.NetworkingV1().NetworkPolicies(p.cfg.Namespace).Create(ctx, np, metav1.CreateOptions{}); cerr != nil && !apierrors.IsAlreadyExists(cerr) {
			return fmt.Errorf("create sandbox networkpolicy: %w", cerr)
		}
	} else if err != nil {
		// Fail closed: this policy is the sandbox->hub egress boundary, so a
		// non-NotFound Get failure must not fall through to a silent pass while
		// a stale policy remains in place.
		return fmt.Errorf("get sandbox networkpolicy: %w", err)
	} else {
		// Keep an existing policy in step with the rendered spec (e.g. after a
		// single -> split listener port change), mirroring the egress configmap.
		existingSpec, merr := json.Marshal(existing.Spec)
		newSpec, merr2 := json.Marshal(np.Spec)
		if merr == nil && merr2 == nil && !bytes.Equal(existingSpec, newSpec) {
			existing.Spec = np.Spec
			if _, uerr := p.client.NetworkingV1().NetworkPolicies(p.cfg.Namespace).Update(ctx, existing, metav1.UpdateOptions{}); uerr != nil {
				return fmt.Errorf("update sandbox networkpolicy: %w", uerr)
			}
		}
	}
	return nil
}

func (p *PodSpawner) ensureConfigMap(ctx context.Context, cm *corev1.ConfigMap) error {
	existing, err := p.client.CoreV1().ConfigMaps(p.cfg.Namespace).Get(ctx, cm.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if _, cerr := p.client.CoreV1().ConfigMaps(p.cfg.Namespace).Create(ctx, cm, metav1.CreateOptions{}); cerr != nil && !apierrors.IsAlreadyExists(cerr) {
			return fmt.Errorf("create configmap %s: %w", cm.Name, cerr)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("get configmap %s: %w", cm.Name, err)
	}
	if !maps.Equal(existing.Data, cm.Data) {
		existing.Data = cm.Data
		if _, uerr := p.client.CoreV1().ConfigMaps(p.cfg.Namespace).Update(ctx, existing, metav1.UpdateOptions{}); uerr != nil {
			return fmt.Errorf("update configmap %s: %w", cm.Name, uerr)
		}
	}
	return nil
}

// Spawn implements hub.Spawner. See SpawnFresh for the freshness report.
func (p *PodSpawner) Spawn(ctx context.Context, spec hub.SpawnSpec) (string, error) {
	ep, _, err := p.SpawnFresh(ctx, spec)
	return ep, err
}

// SpawnFresh implements hub's spawnFreshnessReporter (issue #923): the
// created result distinguishes a genuinely fresh pod from an adoption of an
// already-running one (cached endpoint, live-pod preflight, or a concurrent
// Spawn's replacement). The hub only bumps the session's PodGeneration on
// real creation — an adopted pod still runs its original
// SESSION_POD_GENERATION env, so a bumped stamp would classify every one of
// its flushes as stale.
func (p *PodSpawner) SpawnFresh(ctx context.Context, spec hub.SpawnSpec) (string, bool, error) {
	// Mute the old pod generation's watchExit for the entire Spawn: it
	// would otherwise report the terminated pod's exit mid-replacement
	// (spurious pause broadcast, token revocation), and the mute must
	// cover the preflight, delete, and create phases alike. Refcounted so
	// overlapping Spawns for the same session cannot lift it early.
	p.markReplacing(spec.SessionID)
	defer p.unmarkReplacing(spec.SessionID)

	if ep, ok := p.Endpoint(spec.SessionID); ok {
		// Adoption: a cached (or rediscoverable) endpoint means the pod was
		// not created by this call.
		return ep, false, nil
	}
	if err := p.ensureNamespacePolicies(ctx, spec); err != nil {
		return "", false, err
	}

	ns := p.cfg.Namespace
	podName := PodName(spec.SessionID)

	// Clean up any prior Pod that is not actively running (completed/failed,
	// or a Running pod whose agent container terminated while a native
	// sidecar is still shutting down). The agent is already dead in both
	// cases, so force-delete to release the pod name quickly; waitDeleted is
	// a best-effort bound below.
	existing, perr := p.client.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
	if perr != nil && !apierrors.IsNotFound(perr) {
		// Transient API error: the name may be held by a pod in any state
		// (including a healthy running one), so falling through to the token
		// secret re-create would clobber a live pod's bearer token; fail
		// clearly and let the caller retry, matching the post-waitDeleted
		// confirmation below.
		return "", false, fmt.Errorf("preflight get sandbox pod %s: %w", podName, perr)
	}
	if perr == nil {
		if podActivelyRunning(existing) {
			ep := fmt.Sprintf("http://%s:%d", existing.Status.PodIP, p.cfg.SessiondPort)
			p.setEndpoint(spec.SessionID, ep)
			// Adoption: the preflight found the name already held by a live
			// pod (e.g. Running under-reported against a healthy pod after a
			// transient API error).
			return ep, false, nil
		}

		graceZero := int64(0)
		if derr := p.client.CoreV1().Pods(ns).Delete(ctx, podName, metav1.DeleteOptions{GracePeriodSeconds: &graceZero}); derr != nil && !apierrors.IsNotFound(derr) {
			log.Printf("force-delete stale sandbox pod %s: %v", podName, derr)
		}
		p.waitDeleted(ctx, podName, existing.UID)

		// waitDeleted is a bounded best-effort wait; confirm the name is
		// actually released before creating the replacement.
		remaining, gerr := p.client.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
		if gerr == nil && existing.UID != "" && remaining.UID != "" && remaining.UID != existing.UID {
			// A different pod generation now owns the name: an overlapping
			// Spawn (there is no per-session spawn lock) has already created
			// this session's replacement.
			ep, aerr := p.adoptExistingPod(ctx, spec, podName)
			return ep, false, aerr
		}
		if gerr == nil {
			// The stale pod survived the force-delete (stuck finalizer, slow
			// sidecar teardown); fail with a clear cause instead of an opaque
			// AlreadyExists from the Create below.
			return "", false, fmt.Errorf("stale sandbox pod %s (phase %s) still exists after force-delete; retry once the deletion completes", podName, remaining.Status.Phase)
		}
		if !apierrors.IsNotFound(gerr) {
			// Transient API error: the pod may still hold the name, so do not
			// fall through to the Create that would race AlreadyExists.
			return "", false, fmt.Errorf("confirm deletion of stale sandbox pod %s: %w", podName, gerr)
		}
	}

	// EGR-14a (issue #407): when the /session-sink credential-proxy hop is
	// active, SESSION_HUB_TOKEN no longer rides the agent container and can no
	// longer double as the daemon RPC bearer — issue the pod a distinct
	// per-session rpc-token for PI_SESSIOND_TOKEN. Local/pre-EGR-14a renders
	// keep the legacy SESSION_HUB_TOKEN-derived RPC bearer, so no rpc-token is stored
	// there. Fail closed on an unresolvable endpoint set rather than creating
	// a half-credentialed pod (ensureNamespacePolicies above already fails on
	// the same error via the bootstrap ConfigMap).
	var rpcToken string
	if eps, cerr := p.cfg.credentialProxyEndpoints(spec); cerr != nil {
		return "", false, fmt.Errorf("resolve credential proxy endpoints: %w", cerr)
	} else if _, ok := credentialEndpointBySlug(eps, sessionSinkCredentialSlug); ok {
		b := make([]byte, 32)
		if _, rerr := crand.Read(b); rerr != nil {
			return "", false, fmt.Errorf("generate daemon RPC token: %w", rerr)
		}
		rpcToken = hex.EncodeToString(b)
	}

	// Create or replace the per-session scoped bearer token Secret.
	sec := BuildTokenSecret(ns, spec.SessionID, spec.SessionKind, spec.HubToken, rpcToken, spec.AnalystToken, spec.McpToken)
	_ = p.client.CoreV1().Secrets(ns).Delete(ctx, sec.Name, metav1.DeleteOptions{})
	createdSec, err := p.client.CoreV1().Secrets(ns).Create(ctx, sec, metav1.CreateOptions{})
	createdByUs := true
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			// A concurrent Spawn (re)created the secret between our Delete
			// and Create. Reuse it rather than failing the Spawn: the pod
			// (ours or the concurrent one adopted below) reads whatever
			// token the secret holds at container start, so aborting here
			// would report a healthy session as failed.
			createdSec, err = p.client.CoreV1().Secrets(ns).Get(ctx, sec.Name, metav1.GetOptions{})
			if err != nil {
				return "", false, fmt.Errorf("read concurrent session token secret: %w", err)
			}
			createdByUs = false
		} else {
			return "", false, fmt.Errorf("create session token secret: %w", err)
		}
	}

	pod := BuildSandboxPod(p.cfg, spec)
	createdPod, err := p.client.CoreV1().Pods(ns).Create(ctx, pod, metav1.CreateOptions{})
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			// A concurrent Spawn created the replacement between our
			// confirmation Get and this Create; adopt it rather than
			// failing on a healthy, already-replaced session.
			ep, aerr := p.adoptExistingPod(ctx, spec, podName)
			// The token secret we (re)created above is shared session
			// state, and our Delete+Create may have lost the creator's
			// owner-ref binding, so re-bind it to the pod that holds the
			// name for GC (on a failed adopt the pod may still be alive
			// and be Stopped by its creator, at which point the secret
			// must go with it). Never delete the secret on a failed
			// adopt: the pod may still be alive and authenticates against
			// it.
			if adopted, gerr := p.client.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{}); gerr == nil {
				createdSec.OwnerReferences = []metav1.OwnerReference{
					{APIVersion: "v1", Kind: "Pod", Name: adopted.Name, UID: adopted.UID},
				}
				_, _ = p.client.CoreV1().Secrets(ns).Update(ctx, createdSec, metav1.UpdateOptions{})
			}
			if aerr != nil {
				return "", false, aerr
			}
			// Adoption: the concurrent Spawn created the replacement pod.
			return ep, false, nil
		}
		// Only clean up a secret this Spawn created: if the Create was
		// served by the reuse branch above, the secret belongs to the
		// concurrent Spawn (and may be bound to its healthy pod), so
		// deleting it here would brick its bearer auth.
		if createdByUs {
			_ = p.client.CoreV1().Secrets(ns).Delete(context.Background(), sec.Name, metav1.DeleteOptions{})
		}
		return "", false, fmt.Errorf("create sandbox pod: %w", err)
	}

	// Bind Secret lifetime to the Pod via OwnerReferences for automatic GC.
	createdSec.OwnerReferences = []metav1.OwnerReference{
		{
			APIVersion: "v1",
			Kind:       "Pod",
			Name:       createdPod.Name,
			UID:        createdPod.UID,
		},
	}
	_, _ = p.client.CoreV1().Secrets(ns).Update(ctx, createdSec, metav1.UpdateOptions{})

	podIP, err := p.waitPodIP(ctx, podName)
	if err != nil {
		_ = p.Stop(context.Background(), spec.SessionID)
		return "", false, err
	}
	endpoint := fmt.Sprintf("http://%s:%d", podIP, p.cfg.SessiondPort)
	if !p.skipHealthCheck {
		if err := waitPodHealthy(ctx, endpoint+"/api/health", p.healthyWait); err != nil {
			_ = p.Stop(context.Background(), spec.SessionID)
			return "", false, fmt.Errorf("sandbox pod health check failed: %w", err)
		}
	}

	p.setEndpoint(spec.SessionID, endpoint)
	go p.watchExit(spec.SessionID, podName, createdPod.UID)
	return endpoint, true, nil
}

// adoptExistingPod takes over the endpoint for the pod that already occupies
// podName because an overlapping Spawn created it. It waits for the pod to
// have an IP and, when health checks are enabled, verifies the endpoint is
// healthy before caching and returning it, instead of failing on an
// already-replaced session. It deliberately does not stop the pod or start a
// watcher: the creator Spawn owns the pod's lifecycle and its exit watcher.
func (p *PodSpawner) adoptExistingPod(ctx context.Context, spec hub.SpawnSpec, podName string) (string, error) {
	podIP, err := p.waitPodIP(ctx, podName)
	if err != nil {
		return "", fmt.Errorf("wait for replacement sandbox pod %s: %w", podName, err)
	}
	endpoint := fmt.Sprintf("http://%s:%d", podIP, p.cfg.SessiondPort)
	if !p.skipHealthCheck {
		if err := waitPodHealthy(ctx, endpoint+"/api/health", p.healthyWait); err != nil {
			return "", fmt.Errorf("replacement sandbox pod %s health check failed: %w", podName, err)
		}
	}
	p.setEndpoint(spec.SessionID, endpoint)
	return endpoint, nil
}

func (p *PodSpawner) Endpoint(sessionID string) (string, bool) {
	var cached string
	p.mu.RLock()
	if ep, ok := p.endpoints[sessionID]; ok {
		cached = ep
	}
	// Fast path: a live validation within the TTL that still matches the
	// current cached endpoint (a stale memo for a cleared or replaced
	// endpoint falls through to the live check). Positive results only -
	// not-running outcomes are always verified live, because rejoin, pause
	// and close decisions depend on them. The 1s default bounds staleness
	// tighter than the pre-PR 3s exitPoll window while keeping the proxy
	// from issuing a Pods Get per request.
	if cached != "" {
		if v, ok := p.validated[sessionID]; ok && v.endpoint == cached && time.Since(v.at) < p.liveCheckTTL {
			p.mu.RUnlock()
			return cached, true
		}
	}
	p.mu.RUnlock()

	// Verify against Kubernetes (also the fallback lookup path when no
	// cached endpoint exists, so session-hub restarts seamlessly rediscover
	// already-running sandbox Pods).
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pod, err := p.client.CoreV1().Pods(p.cfg.Namespace).Get(ctx, PodName(sessionID), metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		// Pod is gone; drop any stale cached endpoint (only if it is still
		// the one we read: a concurrent Spawn may have installed a fresh
		// endpoint after our Get).
		if cached != "" {
			p.compareAndClearEndpoint(sessionID, cached)
		}
		return "", false
	case err == nil && !podActivelyRunning(pod):
		// Agent terminated or pod leaving: drop the stale cached entry
		// before watchExit's next tick would clear it (same freshness
		// guard as the NotFound case).
		if cached != "" {
			p.compareAndClearEndpoint(sessionID, cached)
		}
		return "", false
	case err == nil:
		ep := fmt.Sprintf("http://%s:%d", pod.Status.PodIP, p.cfg.SessiondPort)
		p.setEndpoint(sessionID, ep)
		p.mu.Lock()
		p.validated[sessionID] = validatedEndpoint{endpoint: ep, at: time.Now()}
		p.mu.Unlock()
		return ep, true
	}
	// Transient API error: keep returning the recently-validated cached
	// endpoint if we have one.
	if cached != "" {
		return cached, true
	}
	return "", false
}

func (p *PodSpawner) Running(sessionID string) bool {
	_, ok := p.Endpoint(sessionID)
	return ok
}

// RunningSet reports which session IDs currently have an actively running
// sandbox pod, resolved with a single pod List (label
// app.kubernetes.io/component=sandbox) instead of one Pods.Get per session.
// The component label is re-checked client-side so the result is correct even
// on clients whose List ignores label selectors (e.g. the fake clientset).
func (p *PodSpawner) RunningSet(ctx context.Context) (map[string]bool, error) {
	list, err := p.client.CoreV1().Pods(p.cfg.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: LabelComponent + "=sandbox",
	})
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool)
	for i := range list.Items {
		pod := &list.Items[i]
		if pod.Labels[LabelComponent] != "sandbox" {
			continue
		}
		if sid := pod.Labels[LabelSessionID]; sid != "" && podActivelyRunning(pod) {
			out[sid] = true
		}
	}
	return out, nil
}

// PodRequests implements hub.PodRequestsProvider (issue #913): it renders the
// sandbox pod for spec and totals its container resource requests (agent +
// envoy/decision-point/github-auth sidecars) so the hub can stamp
// sessions.Metadata.PodRequests at spawn/rejoin time. BuildSandboxPod is a
// pure render, so this never touches the cluster.
func (p *PodSpawner) PodRequests(spec hub.SpawnSpec) sessions.PodRequests {
	return SumPodRequests(BuildSandboxPod(p.cfg, spec))
}

func (p *PodSpawner) WaitExit(ctx context.Context, sessionID string) {
	podName := PodName(sessionID)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		pod, err := p.client.CoreV1().Pods(p.cfg.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			p.clearEndpoint(sessionID)
			return
		}
		if err == nil && podAgentTerminated(pod) {
			p.clearEndpoint(sessionID)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (p *PodSpawner) Stop(ctx context.Context, sessionID string) error {
	p.clearEndpoint(sessionID)
	grace := int64(30)
	err := p.client.CoreV1().Pods(p.cfg.Namespace).Delete(ctx, PodName(sessionID), metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
	})
	if apierrors.IsNotFound(err) {
		return nil
	}
	return err
}

// CloseAll is intentionally a no-op for K8s: restarting session-hub must not
// terminate developers' active interactive sandbox Pods.
func (p *PodSpawner) CloseAll() error { return nil }

// LookupToken recovers the per-session bearer token from its Kubernetes Secret
// so session-hub restarts seamlessly re-authenticate to already-running Pods.
func (p *PodSpawner) LookupToken(sessionID string) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sec, err := p.client.CoreV1().Secrets(p.cfg.Namespace).Get(ctx, TokenSecretName(sessionID), metav1.GetOptions{})
	if err != nil {
		return "", false
	}
	if tok := string(sec.Data["token"]); tok != "" {
		return tok, true
	}
	return "", false
}

// LookupRPCToken recovers the per-session daemon-RPC bearer (the Secret's
// rpc-token key, EGR-14a issue #407) so session-hub restarts seamlessly
// re-authenticate its pi-sessiond RPC calls to already-running Pods. Secrets
// without the key (pre-#407 / pre-EGR-14a sessions) yield false, and
// the hub falls back to the session token as the RPC bearer.
func (p *PodSpawner) LookupRPCToken(sessionID string) (string, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sec, err := p.client.CoreV1().Secrets(p.cfg.Namespace).Get(ctx, TokenSecretName(sessionID), metav1.GetOptions{})
	if err != nil {
		return "", false
	}
	if tok := string(sec.Data[rpcTokenSecretKey]); tok != "" {
		return tok, true
	}
	return "", false
}

// LookupAnalystToken retrieves the read-only analyst token for sessionID directly
// from its named Kubernetes Secret (requiring only Secret get, not list) so
// session-hub restarts seamlessly keep analyst pods authorized.
func (p *PodSpawner) LookupAnalystToken(sessionID string) (string, bool) {
	if sessionID == "" {
		return "", false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sec, err := p.client.CoreV1().Secrets(p.cfg.Namespace).Get(ctx, TokenSecretName(sessionID), metav1.GetOptions{})
	if err != nil {
		return "", false
	}
	if tok := string(sec.Data["analyst-token"]); tok != "" {
		return tok, true
	}
	return "", false
}

func (p *PodSpawner) setEndpoint(sessionID, ep string) {
	p.mu.Lock()
	p.endpoints[sessionID] = ep
	p.mu.Unlock()
}

func (p *PodSpawner) clearEndpoint(sessionID string) {
	p.mu.Lock()
	delete(p.endpoints, sessionID)
	p.mu.Unlock()
}

// compareAndClearEndpoint drops the cached endpoint for sessionID only if it
// still equals stale. Endpoint captures the cached value before its live Get,
// and a concurrent Spawn may install a fresh endpoint in between; a fresh
// entry must survive an invalidation triggered by the older Get.
func (p *PodSpawner) compareAndClearEndpoint(sessionID, stale string) {
	p.mu.Lock()
	if p.endpoints[sessionID] == stale {
		delete(p.endpoints, sessionID)
	}
	p.mu.Unlock()
}

// markReplacing, unmarkReplacing, and isReplacing refcount how many Spawn
// calls are mid delete->create replacement for a session, so the old pod
// generation's watchExit can distinguish an intentional replacement gap
// from a real exit. The refcount matters because overlapping Spawns for the
// same session have no per-session lock: one Spawn's deferred unmark must
// not clear the mute while another Spawn is still in its gap.
func (p *PodSpawner) markReplacing(sessionID string) {
	p.mu.Lock()
	p.replacing[sessionID]++
	p.mu.Unlock()
}

func (p *PodSpawner) unmarkReplacing(sessionID string) {
	p.mu.Lock()
	if p.replacing[sessionID] > 1 {
		p.replacing[sessionID]--
	} else {
		delete(p.replacing, sessionID)
	}
	p.mu.Unlock()
}

func (p *PodSpawner) isReplacing(sessionID string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.replacing[sessionID] > 0
}

func (p *PodSpawner) waitPodIP(ctx context.Context, podName string) (string, error) {
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		pod, err := p.client.CoreV1().Pods(p.cfg.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("get sandbox pod %s: %w", podName, err)
		}
		switch pod.Status.Phase {
		case corev1.PodRunning:
			if pod.Status.PodIP != "" {
				return pod.Status.PodIP, nil
			}
		case corev1.PodFailed, corev1.PodSucceeded:
			return "", fmt.Errorf("sandbox pod %s exited with phase %s", podName, pod.Status.Phase)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-tick.C:
		}
	}
}

func (p *PodSpawner) waitDeleted(ctx context.Context, podName string, staleUID types.UID) {
	// Deadline runs past the default 30s pod termination grace period so a
	// slow sidecar exit does not leave the pod name held when Spawn creates.
	// It also returns early if a different pod generation occupies the name
	// before the stale one disappears (an overlapping Spawn already created
	// the replacement): waiting for NotFound would run to the full deadline
	// for no reason, and the caller's confirmation Get handles the new
	// generation.
	deadline := time.NewTimer(p.deleteWait)
	defer deadline.Stop()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		pod, err := p.client.CoreV1().Pods(p.cfg.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return
		}
		if err == nil && staleUID != "" && pod.UID != "" && pod.UID != staleUID {
			return
		}
		select {
		case <-deadline.C:
			return
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// watchExit polls the sandbox pod until the agent container exits or the pod
// is deleted, then clears the endpoint and notifies onExit. It only reacts
// to the pod generation it was started for (podUID): if Spawn has replaced
// the pod, the name belongs to a new generation with its own watcher, and
// this stale watcher stops silently.
func (p *PodSpawner) watchExit(sessionID, podName string, podUID types.UID) {
	missing := 0
	tick := time.NewTicker(p.exitPoll)
	defer tick.Stop()
	for range tick.C {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		pod, err := p.client.CoreV1().Pods(p.cfg.Namespace).Get(ctx, podName, metav1.GetOptions{})
		cancel()
		if err == nil {
			if pod.UID != "" && podUID != "" && pod.UID != podUID {
				// Pod name is now owned by a new generation; the new watcher
				// owns exit handling for this session.
				return
			}
			missing = 0
			if p.isReplacing(sessionID) {
				// A replacement is in flight for this session; the new
				// generation gets its own watcher on success, so stay silent
				// instead of reporting the old generation's exit.
				continue
			}
			if podAgentTerminated(pod) {
				p.clearEndpoint(sessionID)
				if p.onExit != nil {
					p.onExit(sessionID)
				}
				return
			}
			continue
		}
		if apierrors.IsNotFound(err) {
			// The pod may be in the delete->create gap of a replacement by
			// Spawn, which can outlast the debounce below under API latency.
			if p.isReplacing(sessionID) {
				missing = 0
				continue
			}
			// Confirm on the next tick.
			missing++
			if missing < 2 {
				continue
			}
			p.clearEndpoint(sessionID)
			if p.onExit != nil {
				p.onExit(sessionID)
			}
			return
		}
		log.Printf("watch sandbox pod %s: %v", podName, err)
	}
}

// podAgentTerminated reports whether the pod has finished or its primary "agent"
// container has terminated (even if native sidecars are still shutting down or
// in CrashLoopBackOff, which keeps pod.Status.Phase == PodRunning).
func podAgentTerminated(pod *corev1.Pod) bool {
	if pod == nil {
		return true
	}
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return true
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == "agent" && cs.State.Terminated != nil {
			return true
		}
	}
	return false
}

// podActivelyRunning reports whether the pod is live and its "agent" container has
// not terminated.
func podActivelyRunning(pod *corev1.Pod) bool {
	if pod == nil || pod.DeletionTimestamp != nil {
		return false
	}
	return pod.Status.Phase == corev1.PodRunning && pod.Status.PodIP != "" && !podAgentTerminated(pod)
}

func waitPodHealthy(ctx context.Context, url string, timeout time.Duration) error {
	client := &http.Client{Timeout: 1 * time.Second}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if resp, err := client.Do(req); err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-deadline.C:
			return fmt.Errorf("timed out waiting for %s", url)
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
