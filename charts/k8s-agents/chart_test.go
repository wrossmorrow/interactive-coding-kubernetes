package k8sagents

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
)

// TestChartMetadata pins issue #489: Chart.yaml must point at the current
// repo name (not the stale wrossmorrow/k8s-agents) and carry the canonical
// project home page.
func TestChartMetadata(t *testing.T) {
	data, err := os.ReadFile("Chart.yaml")
	if err != nil {
		t.Fatalf("read Chart.yaml: %v", err)
	}
	content := string(data)
	for _, want := range []string{
		"home: https://ick.wrossmorrow.org",
		"sources:\n  - https://github.com/wrossmorrow/interactive-coding-kubernetes",
	} {
		if !strings.Contains(content, want) {
			t.Errorf("Chart.yaml missing %q, got:\n%s", want, content)
		}
	}
	if strings.Contains(content, "github.com/wrossmorrow/k8s-agents") {
		t.Errorf("Chart.yaml still contains the stale repo URL, got:\n%s", content)
	}
}

// renderChart renders the chart via `helm template` with the given extra args.
// It skips when helm is not on PATH (e.g. minimal environments); CI installs
// helm for the chart lint/template step, and this test reuses the same binary.
func renderChart(t *testing.T, args ...string) string {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	cmd := exec.Command(helm, append([]string{
		"template", "k8s-agents", ".", "--namespace", "session-system",
	}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	return string(out)
}

func networkPolicyBlock(t *testing.T, output string) string {
	t.Helper()
	for _, doc := range strings.Split(output, "---") {
		if strings.Contains(doc, "kind: NetworkPolicy") {
			return doc
		}
	}
	t.Fatalf("expected exactly one NetworkPolicy document, got:\n%s", output)
	return ""
}

// ingestorDoc splits a multi-document helm render and returns the first doc
// of the given kind whose body mentions nameNeedle verbatim.
func ingestorDoc(t *testing.T, out, kind, nameNeedle string) string {
	t.Helper()
	for _, doc := range strings.Split(out, "\n---\n") {
		if !strings.Contains(doc, "kind: "+kind+"\n") {
			continue
		}
		if strings.Contains(doc, nameNeedle) {
			return doc
		}
	}
	t.Fatalf("no %s matching %q in render:\n%s", kind, nameNeedle, out)
	return ""
}

// TestIngestorDisabledByDefault proves the opt-in ingestor topology
// (issue #521) leaves the default render untouched: no --role flags, no
// --ingestor-url, and no ingestor Deployment/Service manifests at all, so
// existing installs upgrade byte-identically.
func TestIngestorDisabledByDefault(t *testing.T) {
	out := renderChart(t)
	for _, banned := range []string{"--role=web", "--role=ingestor", "--ingestor-url", "session-hub-ingestor"} {
		if strings.Contains(out, banned) {
			t.Errorf("default render must not contain %q, got:\n%s", banned, out)
		}
	}
}

// TestIngestorEnabledTopology proves the split render: with
// hub.ingestor.enabled the render carries exactly one ingestor Deployment
// (replicas 1, --role=ingestor, the GitHub/webhook/Slack wiring) plus the
// scaled hub Deployment as a web replica (--role=web, --ingestor-url loop,
// no GitHub polling/wake/notifier wiring), and a Cluster-IP ingestor
// Service. The hub Deployment must not match ingestor pods.
func TestIngestorEnabledTopology(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://hub@db:5432/sessions?sslmode=disable",
		"--set", "hub.ingestor.enabled=true",
		"--set", "hub.replicas=3",
		"--set", "wakeup.githubAppSecretName=gh-app",
		"--set", "sandbox.githubApp.appId=42",
		"--set", "sandbox.githubApp.installationId=7",
		"--set", "githubWebhook.existingSecret=gh-wh",
		"--set", "notify.existingSecret=slack-hook",
	)
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")
	_ = ingestorDoc(t, out, "Service", "name: session-hub-ingestor\n")

	// Web replica shape: scaled freely, pinned to the web role with the
	// ingestor loop URL, and no GitHub-side loops or notifier wiring.
	if !strings.Contains(hub, "replicas: 3") {
		t.Errorf("hub Deployment must render hub.replicas=3, got:\n%s", hub)
	}
	if !strings.Contains(hub, "--role=web") || !strings.Contains(hub, "--ingestor-url=http://session-hub-ingestor:8787") {
		t.Errorf("hub Deployment missing --role=web/--ingestor-url, got:\n%s", hub)
	}
	// Issue #525: the GitHub App credentials stay on web — they mint the
	// installation tokens for the UI surfaces (GET /api/repos, PR diff), not
	// polling. The minted tokens carry the App's full permission set (the App
	// itself must be configured read-only for a safe web tier). Only the
	// polling/webhook/notifier wiring stays strictly ingestor-side.
	for _, want := range []string{
		"name: GITHUB_APP_ID",
		"name: GITHUB_APP_INSTALLATION_ID",
		"name: GITHUB_APP_PRIVATE_KEY_PATH",
		"name: gh-app-key",
	} {
		if !strings.Contains(hub, want) {
			t.Errorf("web Deployment missing %q (installation-token minting for UI surfaces, issue #525), got:\n%s", want, hub)
		}
	}
	for _, banned := range []string{"--wakeup-interval", "SESSION_NOTIFY_SLACK_WEBHOOK_URL", "SESSION_NOTIFY_FILTERS", "GITHUB_WEBHOOK_SECRET"} {
		if strings.Contains(hub, banned) {
			t.Errorf("web replica must not carry %q (the ingestor owns it), got:\n%s", banned, hub)
		}
	}
	if strings.Contains(hub, "component: ingestor") {
		t.Errorf("hub must not carry the ingestor component label (selector overlap), got:\n%s", hub)
	}

	// Single ingestor writer: replicas pinned to 1 with the ingestor role and
	// the full GitHub/webhook/Slack wiring.
	if !strings.Contains(ing, "replicas: 1") {
		t.Errorf("ingestor Deployment must render replicas: 1, got:\n%s", ing)
	}
	// Review #523: Recreate strategy (RollingUpdate maxSurge would briefly
	// run two ingestors, breaking the single-writer invariant) and no
	// ServiceAccount token (the role builds no k8s client).
	if !strings.Contains(ing, "strategy:\n    type: Recreate") {
		t.Errorf("ingestor Deployment must pin strategy.type: Recreate, got:\n%s", ing)
	}
	if !strings.Contains(ing, "automountServiceAccountToken: false") {
		t.Errorf("ingestor Deployment must not mount the hub ServiceAccount token, got:\n%s", ing)
	}
	// Least-privilege ingestor identity (issue #526 review): the ingestor
	// renders on a dedicated ServiceAccount with zero RBAC bindings, never on
	// the shared hub SA bound to the sandbox-manager Role.
	sa := ingestorDoc(t, out, "ServiceAccount", "name: session-hub-ingestor\n")
	if strings.Contains(sa, "secrets") || strings.Contains(sa, "networkpolicies") {
		t.Errorf("ingestor ServiceAccount must carry no RBAC bindings, got:\n%s", sa)
	}
	if !strings.Contains(ing, "serviceAccountName: session-hub-ingestor\n") {
		t.Errorf("ingestor Deployment must run on the dedicated session-hub-ingestor SA, got:\n%s", ing)
	}
	if strings.Contains(ing, "serviceAccountName: session-hub\n") {
		t.Errorf("ingestor Deployment must not run on the shared hub SA, got:\n%s", ing)
	}
	if strings.Contains(hub, "automountServiceAccountToken") {
		t.Errorf("web replicas keep the ServiceAccount token (the spawner path needs it), got:\n%s", hub)
	}
	for _, want := range []string{
		"--role=ingestor",
		"name: DATABASE_URL",
		"name: GITHUB_APP_ID",
		"name: GITHUB_APP_INSTALLATION_ID",
		"name: GITHUB_APP_PRIVATE_KEY_PATH",
		"name: GITHUB_WEBHOOK_SECRET",
		"name: SESSION_NOTIFY_SLACK_WEBHOOK_URL",
		"name: gh-app-key",
		// Review #526: the App key volume alone is not enough — the
		// container must actually mount it, or GITHUB_APP_PRIVATE_KEY_PATH
		// points at a missing file and App auth fails at startup.
		"mountPath: /run/secrets/gh-app",
	} {
		if !strings.Contains(ing, want) {
			t.Errorf("ingestor Deployment missing %q, got:\n%s", want, ing)
		}
	}
	if strings.Contains(ing, "--role=web") || strings.Contains(ing, "--ingestor-url") {
		t.Errorf("ingestor must not carry web-role wiring, got:\n%s", ing)
	}
}

// TestPublicUrlRenderedOnIngestor pins issue #528: the ingestor (the single
// writer where the Slack notifier runs) must receive SESSION_PUBLIC_URL when
// publicUrl is set, so notifier deep links survive the split topology; with
// publicUrl unset, neither Deployment renders the env var (the guard works).
func TestPublicUrlRenderedOnIngestor(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://hub@db:5432/sessions?sslmode=disable",
		"--set", "hub.ingestor.enabled=true",
		"--set", "publicUrl=https://agents.example.com",
	)
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")
	for name, doc := range map[string]string{"hub": hub, "ingestor": ing} {
		if !strings.Contains(doc, "name: SESSION_PUBLIC_URL") || !strings.Contains(doc, `value: "https://agents.example.com"`) {
			t.Errorf("%s Deployment missing SESSION_PUBLIC_URL env, got:\n%s", name, doc)
		}
	}

	// Guard off: unset publicUrl renders no SESSION_PUBLIC_URL anywhere.
	out = renderChart(t)
	if strings.Contains(out, "SESSION_PUBLIC_URL") {
		t.Errorf("default render must not contain SESSION_PUBLIC_URL, got:\n%s", out)
	}
}

// TestIngestorRequiresPostgres proves the split topology fails the render
// without the shared Postgres board cache store (the web role's read path).
func TestIngestorRequiresPostgres(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "hub.ingestor.enabled=true").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render without postgres.enabled to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "hub.ingestor.enabled requires postgres.enabled") {
		t.Errorf("expected postgres guard error, got:\n%s", out)
	}
}

// TestIngestorReplicasMustBeOne pins the single-writer invariant at render
// time: two ingestors would duplicate every board sweep and webhook fan-in.
func TestIngestorReplicasMustBeOne(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "hub.ingestor.enabled=true",
		"--set", "hub.ingestor.replicas=2",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://x").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with hub.ingestor.replicas=2 to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "hub.ingestor.replicas must be 1") {
		t.Errorf("expected replicas guard error, got:\n%s", out)
	}
}

// TestIngestorImageOverride proves the ingestor image override applies to the
// ingestor Deployment only; the hub keeps its own image.
func TestIngestorImageOverride(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://x",
		"--set", "hub.ingestor.enabled=true",
		"--set", "hub.ingestor.image.repository=registry.example/ingestor",
		"--set", "hub.ingestor.image.tag=v9.9.9",
	)
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")
	if !strings.Contains(ing, "image: \"registry.example/ingestor:v9.9.9\"") {
		t.Errorf("ingestor image override not applied, got:\n%s", ing)
	}
	if strings.Contains(hub, "registry.example/ingestor") {
		t.Errorf("hub image must not pick up the ingestor override, got:\n%s", hub)
	}
}

// TestIngestorNetworkPolicy proves review #523's defense-in-depth: with
// networkPolicy.enabled + the split topology, the ingestor is covered by
// its own NetworkPolicy (the hub policy's selector never matches ingestor
// pods) allowing ingress on the service port only from the release
// namespace (the web -> ingestor webhook proxy).
func TestIngestorNetworkPolicy(t *testing.T) {
	out := renderChart(t,
		"--set", "networkPolicy.enabled=true",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://x",
		"--set", "hub.ingestor.enabled=true",
	)
	var hubPolicy, ingPolicy string
	for _, doc := range strings.Split(out, "---") {
		if !strings.Contains(doc, "kind: NetworkPolicy") {
			continue
		}
		switch {
		case strings.Contains(doc, "\n  name: session-hub\n"):
			hubPolicy = doc
		case strings.Contains(doc, "\n  name: session-hub-ingestor\n"):
			ingPolicy = doc
		}
	}
	if hubPolicy == "" {
		t.Errorf("missing the hub NetworkPolicy, got:\n%s", out)
	}
	if ingPolicy == "" {
		t.Fatalf("missing the ingestor NetworkPolicy, got:\n%s", out)
	}
	for _, want := range []string{
		"app.kubernetes.io/name: session-hub-ingestor",
		"app.kubernetes.io/component: ingestor",
		"kubernetes.io/metadata.name: session-system",
		"port: 8787",
	} {
		if !strings.Contains(ingPolicy, want) {
			t.Errorf("ingestor NetworkPolicy missing %q, got:\n%s", want, ingPolicy)
		}
	}
	if strings.Contains(hubPolicy, "ingestor") {
		t.Errorf("hub NetworkPolicy must not select ingestor pods, got:\n%s", hubPolicy)
	}
}

func TestNetworkPolicyDisabledByDefault(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "kind: NetworkPolicy") {
		t.Errorf("default render must not contain a NetworkPolicy, got:\n%s", out)
	}
}

func TestNetworkPolicyEnabled(t *testing.T) {
	out := renderChart(t,
		"--set", "networkPolicy.enabled=true",
		"--set", "networkPolicy.publicIngressNamespaces={envoy-gateway-system}",
		"--set", "networkPolicy.internalIngressNamespaces={actions-runners}",
	)
	for _, want := range []string{
		"apiVersion: networking.k8s.io/v1",
		"kind: NetworkPolicy",
		"matchLabels:",
		"app.kubernetes.io/name: session-hub",
		"kubernetes.io/metadata.name: envoy-gateway-system",
		"kubernetes.io/metadata.name: actions-runners",
		"port: 8787",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("enabled render missing %q, got:\n%s", want, out)
		}
	}
}

func TestNetworkPolicySplitInternalPort(t *testing.T) {
	out := renderChart(t,
		"--set", "networkPolicy.enabled=true",
		"--set", "networkPolicy.publicIngressNamespaces={envoy-gateway-system}",
		"--set", "networkPolicy.internalIngressNamespaces={actions-runners}",
		"--set", "service.internalPort=8788",
	)
	block := networkPolicyBlock(t, out)
	// Public ingress allows the public port; internal ingress the internal port.
	if !strings.Contains(block, "port: 8787") {
		t.Errorf("expected public port 8787 in NetworkPolicy, got:\n%s", block)
	}
	if !strings.Contains(block, "port: 8788") {
		t.Errorf("expected internal port 8788 in NetworkPolicy, got:\n%s", block)
	}
	if strings.Count(block, "port: 8788") != 1 {
		t.Errorf("internal port 8788 should appear exactly once (its own rule), got:\n%s", block)
	}
}

func TestNetworkPolicyAutoIncludesSandboxNamespace(t *testing.T) {
	out := renderChart(t,
		"--set", "networkPolicy.enabled=true",
		"--set", "networkPolicy.publicIngressNamespaces={envoy-gateway-system}",
		"--set", "networkPolicy.internalIngressNamespaces={actions-runners}",
		"--set", "service.internalPort=8788",
	)
	block := networkPolicyBlock(t, out)
	for _, want := range []string{
		"kubernetes.io/metadata.name: envoy-gateway-system",
		"kubernetes.io/metadata.name: actions-runners",
		// default sandboxNamespace (interactive-sessions) must be auto-included
		"kubernetes.io/metadata.name: interactive-sessions",
		"port: 8787",
		"port: 8788",
	} {
		if !strings.Contains(block, want) {
			t.Errorf("enabled render missing %q, got:\n%s", want, block)
		}
	}
	// Public rule is emitted first and covers the public port; the sandbox
	// namespace must belong to the internal rule (after the public rule).
	publicPort := strings.Index(block, "port: 8787")
	sandboxNS := strings.Index(block, "kubernetes.io/metadata.name: interactive-sessions")
	if sandboxNS == -1 || sandboxNS < publicPort {
		t.Errorf("sandbox namespace should appear in the internal rule (after the public rule), got:\n%s", block)
	}
	if strings.Count(block, "port: 8788") != 1 {
		t.Errorf("expected internal port 8788 exactly once, got:\n%s", block)
	}
}

func TestNetworkPolicySandboxNamespaceDeduped(t *testing.T) {
	out := renderChart(t,
		"--set", "networkPolicy.enabled=true",
		"--set", "networkPolicy.internalIngressNamespaces={interactive-sessions}",
	)
	block := networkPolicyBlock(t, out)
	if c := strings.Count(block, "kubernetes.io/metadata.name: interactive-sessions"); c != 1 {
		t.Errorf("expected interactive-sessions exactly once (auto-include must dedupe), got %d:\n%s", c, block)
	}
}

func TestNetworkPolicyCustomSandboxNamespace(t *testing.T) {
	out := renderChart(t,
		"--set", "networkPolicy.enabled=true",
		"--set", "sandboxNamespace=my-sandboxes",
	)
	block := networkPolicyBlock(t, out)
	if !strings.Contains(block, "kubernetes.io/metadata.name: my-sandboxes") {
		t.Errorf("expected custom sandbox namespace in the internal rule, got:\n%s", block)
	}
}

func TestExtraEnvAppendedToContainerEnv(t *testing.T) {
	out := renderChart(t,
		"--set", "extraEnv[0].name=EXTRA_FOO",
		"--set", "extraEnv[0].value=bar",
		"--set", "extraEnv[1].name=EXTRA_TOKEN",
		"--set", "extraEnv[1].valueFrom.secretKeyRef.name=custom-secret",
		"--set", "extraEnv[1].valueFrom.secretKeyRef.key=token",
	)
	for _, want := range []string{
		"name: EXTRA_FOO",
		"value: bar",
		"name: EXTRA_TOKEN",
		"secretKeyRef:",
		"name: custom-secret",
		"key: token",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("extraEnv render missing %q, got:\n%s", want, out)
		}
	}
}

func TestExtraEnvEmptyByDefault(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "EXTRA_FOO") {
		t.Errorf("default render must not contain extraEnv, got:\n%s", out)
	}
}

func TestPostgresDisabledByDefault(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "DATABASE_URL") {
		t.Errorf("default render must not contain DATABASE_URL, got:\n%s", out)
	}
}

func TestPostgresExistingSecret(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.existingSecret=pg-app",
	)
	for _, want := range []string{
		"name: DATABASE_URL",
		"secretKeyRef:",
		"name: pg-app",
		"key: uri",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("postgres existingSecret render missing %q, got:\n%s", want, out)
		}
	}
}

func TestPostgresExistingSecretTakesPrecedenceOverURL(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.existingSecret=pg-app",
		"--set", "postgres.url=postgres://dev",
	)
	if !strings.Contains(out, "name: pg-app") {
		t.Errorf("existingSecret should win when both set, got:\n%s", out)
	}
	if strings.Contains(out, "postgres://dev") {
		t.Errorf("inline url must not be rendered when existingSecret is set, got:\n%s", out)
	}
}

func TestPostgresInlineURL(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://dev",
	)
	for _, want := range []string{
		"name: DATABASE_URL",
		`value: "postgres://dev"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("postgres inline URL render missing %q, got:\n%s", want, out)
		}
	}
}

func TestPostgresEnabledRequiresSecretOrURL(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	cmd := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "postgres.enabled=true")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected helm template to fail with postgres.enabled and no secret/url, got:\n%s", out)
	}
	if !strings.Contains(string(out), "postgres.enabled requires postgres.existingSecret or postgres.url") {
		t.Errorf("expected fail guard message in error output, got:\n%s", out)
	}
}

// TestHubReplicasDefaultAndOverride pins the review #523 HA contract:
// hub.replicas defaults to 1, hub.replicas > 1 is only supported through
// the ingestor split topology (web replicas scale freely), and >1 without
// the ingestor fails the render (N role=all replicas duplicate GitHub
// sweeps and Slack notifications — per-process notifier dedup).
func TestHubReplicasDefaultAndOverride(t *testing.T) {
	out := renderChart(t)
	if !strings.Contains(out, "replicas: 1") {
		t.Errorf("default render missing `replicas: 1`, got:\n%s", out)
	}
	out = renderChart(t,
		"--set", "hub.ingestor.enabled=true",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://x",
		"--set", "hub.replicas=3",
	)
	if !strings.Contains(out, "replicas: 3") {
		t.Errorf("hub.replicas=3 (with ingestor) render missing `replicas: 3`, got:\n%s", out)
	}
}

// TestHubReplicasMultiRequiresIngestor proves the render fails
// hub.replicas > 1 without hub.ingestor.enabled: with the leader locks
// gone (issue #521) N role=all replicas duplicate every GitHub sweep and
// every Slack notification (the notifier dedups only per process).
func TestHubReplicasMultiRequiresIngestor(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "hub.replicas=3").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with hub.replicas=3 and no ingestor to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "hub.replicas > 1 requires hub.ingestor.enabled=true") {
		t.Errorf("expected multi-replica guard error, got:\n%s", out)
	}
}

func TestReplicaCountDeprecated(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	cmd := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "replicaCount=2")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected helm template to fail with replicaCount != 1, got:\n%s", out)
	}
	if !strings.Contains(string(out), "top-level replicaCount is deprecated; set hub.replicas instead") {
		t.Errorf("expected deprecation fail guard message in error output, got:\n%s", out)
	}
}

func TestHubStartupProbeDefault(t *testing.T) {
	out := renderChart(t)
	for _, want := range []string{
		"startupProbe:",
		"failureThreshold: 30",
		"periodSeconds: 5",
		"path: /healthz",
		"port: http",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("default render missing %q, got:\n%s", want, out)
		}
	}
}

func TestHubStartupProbeDisabled(t *testing.T) {
	out := renderChart(t, "--set", "hub.startupProbe.enabled=false")
	if strings.Contains(out, "startupProbe:") {
		t.Errorf("startupProbe.enabled=false render must not contain startupProbe, got:\n%s", out)
	}
}

func TestHubStartupProbeSplitListener(t *testing.T) {
	out := renderChart(t, "--set", "service.internalPort=8788")
	idx := strings.Index(out, "startupProbe:")
	if idx == -1 {
		t.Fatalf("expected startupProbe in split-listener render, got:\n%s", out)
	}
	block := out[idx : idx+400]
	if !strings.Contains(block, "port: internal") {
		t.Errorf("split-listener startupProbe should target port internal, got:\n%s", block)
	}
}

func TestHubTokenSigningKeySecret(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "SESSION_TOKEN_SIGNING_KEY") {
		t.Errorf("default render must not contain SESSION_TOKEN_SIGNING_KEY, got:\n%s", out)
	}
	out = renderChart(t, "--set", "hub.tokenSigningKey.existingSecret=hub-signing")
	for _, want := range []string{
		"name: SESSION_TOKEN_SIGNING_KEY",
		"secretKeyRef:",
		"name: hub-signing",
		"key: signing-key",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("tokenSigningKey render missing %q, got:\n%s", want, out)
		}
	}
}

func TestGitHubWebhookDisabledByDefault(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "GITHUB_WEBHOOK_SECRET") {
		t.Errorf("default render must not contain GITHUB_WEBHOOK_SECRET, got:\n%s", out)
	}
}

func TestGitHubWebhookExistingSecret(t *testing.T) {
	out := renderChart(t, "--set", "githubWebhook.existingSecret=gh-webhook")
	for _, want := range []string{
		"name: GITHUB_WEBHOOK_SECRET",
		"secretKeyRef:",
		"name: gh-webhook",
		"key: secret",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("githubWebhook render missing %q, got:\n%s", want, out)
		}
	}
}

func TestGitHubWebhookCustomSecretKey(t *testing.T) {
	out := renderChart(t,
		"--set", "githubWebhook.existingSecret=gh-webhook",
		"--set", "githubWebhook.secretKey=mac",
	)
	if !strings.Contains(out, "key: mac") {
		t.Errorf("githubWebhook custom-key render missing %q, got:\n%s", "key: mac", out)
	}
}

// TestEgressGrantRBACMultiNamespace proves the dedicated egressgrants-only
// Role/RoleBinding is rendered for each namespace in egressGrantNamespaces
// (issue #369), bound to the hub ServiceAccount, and that the hub is wired
// with the multi-namespace list flag.
func TestEgressGrantRBACMultiNamespace(t *testing.T) {
	out := renderChart(t,
		"--set", "egressGrantNamespaces={interactive-sessions,actions-runners}",
	)
	// Split into documents and locate the egress-grants Role/RoleBindings by namespace.
	roles := map[string]bool{}
	bindings := map[string]bool{}
	for _, doc := range strings.Split(out, "---") {
		if !strings.Contains(doc, "name: session-hub-egress-grants") {
			continue
		}
		switch {
		case strings.Contains(doc, "kind: RoleBinding"):
			if !strings.Contains(doc, "namespace: session-system") {
				t.Errorf("egress-grants RoleBinding must bind the hub SA in the release namespace, got:\n%s", doc)
			}
			for _, ns := range []string{"interactive-sessions", "actions-runners"} {
				if strings.Contains(doc, "namespace: "+ns) {
					bindings[ns] = true
				}
			}
		case strings.Contains(doc, "kind: Role"):
			for _, ns := range []string{"interactive-sessions", "actions-runners"} {
				if strings.Contains(doc, "namespace: "+ns) {
					roles[ns] = true
				}
			}
			if !strings.Contains(doc, `verbs: ["get", "list", "watch", "patch"]`) {
				t.Errorf("egress-grants Role must grant only get/list/watch/patch, got:\n%s", doc)
			}
		}
	}
	for _, ns := range []string{"interactive-sessions", "actions-runners"} {
		if !roles[ns] {
			t.Errorf("expected egress-grants Role in namespace %s, got:\n%s", ns, out)
		}
		if !bindings[ns] {
			t.Errorf("expected egress-grants RoleBinding in namespace %s, got:\n%s", ns, out)
		}
	}
	if !strings.Contains(out, "--k8s-egress-grant-namespaces=interactive-sessions,actions-runners") {
		t.Errorf("hub args missing --k8s-egress-grant-namespaces, got:\n%s", out)
	}
}

// TestK8sEventRBACEnabled proves the opt-in issue #426 surface: with
// k8sEventNamespaces set, a dedicated events-only Role/RoleBinding pair is
// rendered per namespace and the hub args carry --k8s-event-namespaces.
func TestK8sEventRBACEnabled(t *testing.T) {
	out := renderChart(t,
		"--set", "k8sEventNamespaces={interactive-sessions,actions-runners}",
	)
	roles := map[string]bool{}
	bindings := map[string]bool{}
	for _, doc := range strings.Split(out, "---") {
		if !strings.Contains(doc, "name: session-hub-k8s-events") {
			continue
		}
		switch {
		case strings.Contains(doc, "kind: RoleBinding"):
			for _, ns := range []string{"interactive-sessions", "actions-runners"} {
				if strings.Contains(doc, "namespace: "+ns) {
					bindings[ns] = true
				}
			}
		case strings.Contains(doc, "kind: Role\n"):
			for _, ns := range []string{"interactive-sessions", "actions-runners"} {
				if strings.Contains(doc, "namespace: "+ns) {
					roles[ns] = true
				}
			}
			if !strings.Contains(doc, `resources: ["events"]`) || !strings.Contains(doc, `verbs: ["get", "list", "watch"]`) {
				t.Errorf("k8s-events Role must grant only get/list/watch on events, got:\n%s", doc)
			}
		}
	}
	for _, ns := range []string{"interactive-sessions", "actions-runners"} {
		if !roles[ns] {
			t.Errorf("expected k8s-events Role in namespace %s, got:\n%s", ns, out)
		}
		if !bindings[ns] {
			t.Errorf("expected k8s-events RoleBinding in namespace %s, got:\n%s", ns, out)
		}
	}
	if !strings.Contains(out, "--k8s-event-namespaces=interactive-sessions,actions-runners") {
		t.Errorf("hub args missing --k8s-event-namespaces, got:\n%s", out)
	}
}

// TestK8sEventRBACDisabledByDefault proves the feature is opt-in: default
// values render no events RBAC and no --k8s-event-namespaces arg, so
// existing installs gain no informer or Role from an upgrade.
func TestK8sEventRBACDisabledByDefault(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "session-hub-k8s-events") || strings.Contains(out, "--k8s-event-namespaces") {
		t.Errorf("default render must not contain the k8s-events surface, got:\n%s", out)
	}
}

// TestEgressGrantRBACDedupesNamespaces proves duplicate entries in
// egressGrantNamespaces render exactly one egress-grants Role/RoleBinding
// per namespace (some helm versions reject duplicate rendered manifests;
// the hub side already dedupes via normalizeEgressGrantNamespaces).
func TestEgressGrantRBACDedupesNamespaces(t *testing.T) {
	out := renderChart(t,
		"--set", "egressGrantNamespaces={interactive-sessions,interactive-sessions,actions-runners}",
	)
	roles := map[string]int{}
	bindings := map[string]int{}
	for _, doc := range strings.Split(out, "---") {
		if !strings.Contains(doc, "name: session-hub-egress-grants") {
			continue
		}
		for _, ns := range []string{"interactive-sessions", "actions-runners"} {
			if !strings.Contains(doc, "namespace: "+ns) {
				continue
			}
			if strings.Contains(doc, "kind: RoleBinding") {
				bindings[ns]++
			} else if strings.Contains(doc, "kind: Role\n") {
				roles[ns]++
			}
		}
	}
	for _, ns := range []string{"interactive-sessions", "actions-runners"} {
		if roles[ns] != 1 {
			t.Errorf("expected exactly 1 egress-grants Role in namespace %s, got %d:\n%s", ns, roles[ns], out)
		}
		if bindings[ns] != 1 {
			t.Errorf("expected exactly 1 egress-grants RoleBinding in namespace %s, got %d:\n%s", ns, bindings[ns], out)
		}
	}
}

// TestEnvoyBackendNamespacesDecisionPointResources asserts (issue #368) that
// with sandbox.egress.backend=envoy the sandboxNamespace decision-point
// ServiceAccount/Role/RoleBinding are prefixed with <release name>-<fullname>
// (k8s-agents.envoySandboxPrefix) and the hub Deployment is told the matching
// (prefixed) names, so two default-value releases sharing one sandbox
// namespace produce distinct names and cannot collide.
func TestEnvoyBackendNamespacesDecisionPointResources(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	renderFor := func(releaseName string, setArgs ...string) string {
		args := append([]string{"template", releaseName, ".", "--namespace", "session-system",
			"--set", "sandbox.egress.backend=envoy",
			"--set", "sandbox.egress.dynamicGrants.enabled=true"}, setArgs...)
		out, err := exec.Command(helm, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("helm template failed for release %q: %v\n%s", releaseName, err, out)
		}
		return string(out)
	}

	saNames := map[string]string{}
	for _, releaseName := range []string{"rel-a", "rel-b"} {
		out := renderFor(releaseName)
		// k8s-agents.envoySandboxPrefix = <release>-<fullname>; fullname
		// defaults to "session-hub" (nameOverride/fullnameOverride unset).
		prefix := releaseName + "-session-hub"
		for _, want := range []string{
			"name: " + prefix + "-decision-point",                         // ServiceAccount + RoleBinding subject
			"name: " + prefix + "-agentrunner-envoyegress-decision-point", // Role + RoleBinding
			"--k8s-decision-point-serviceaccount=" + prefix + "-decision-point",
			"--k8s-envoy-bootstrap-configmap=" + prefix + "-sandbox-envoy-bootstrap",
			"--k8s-decision-point-server-options-configmap=" + prefix + "-decision-point-server-options",
			// Pinned decision-point image default (issue #386): clusters must
			// not silently track :latest.
			"--k8s-decision-point-image=ghcr.io/wrossmorrow/agentrunner-egress-decision-point:0.8.0",
		} {
			if !strings.Contains(out, want) {
				t.Errorf("release %q render missing %q", releaseName, want)
			}
		}
		// No unprefixed conventional names may remain (issue #368).
		for _, forbidden := range []string{
			"name: decision-point\n",                         // unprefixed ServiceAccount/subject
			"name: agentrunner-envoyegress-decision-point\n", // unprefixed Role/RoleBinding
		} {
			if strings.Contains(out, forbidden) {
				t.Errorf("release %q render contains unprefixed %q", releaseName, strings.TrimSpace(forbidden))
			}
		}
		saNames[releaseName] = prefix + "-decision-point"
	}
	// The core guarantee of issue #368: two default-value releases in the
	// same cluster get distinct decision-point ServiceAccount names, so a
	// second install cannot collide with (or uninstall-delete the SA used
	// by) the first.
	if saNames["rel-a"] == saNames["rel-b"] {
		t.Errorf("releases rel-a and rel-b rendered the same decision-point ServiceAccount name %q; "+
			"cross-release collision in a shared sandboxNamespace is not fixed", saNames["rel-a"])
	}

	// Custom nameOverride propagates to both the RBAC objects and hub args;
	// the release name still leads the prefix.
	out := renderFor("k8s-agents", "--set", "nameOverride=myrelease")
	for _, want := range []string{
		"name: k8s-agents-myrelease-decision-point",
		"name: k8s-agents-myrelease-agentrunner-envoyegress-decision-point",
		"--k8s-decision-point-serviceaccount=k8s-agents-myrelease-decision-point",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("nameOverride render missing %q", want)
		}
	}
}

// TestEnvoyBackendProctorTLSHubArgs asserts (issue #385) that with
// sandbox.egress.backend=envoy the hub deployment renders the mandatory
// decision-point proctor TLS flags. proctorCAConfigMap / proctorTokenAudience
// are cluster-shared names and must NOT be release-prefixed.
func TestEnvoyBackendProctorTLSHubArgs(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	render := func(setArgs ...string) string {
		args := append([]string{"template", "rel", ".", "--namespace", "session-system",
			"--set", "sandbox.egress.backend=envoy",
			"--set", "sandbox.egress.dynamicGrants.enabled=true"}, setArgs...)
		out, err := exec.Command(helm, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("helm template failed: %v\n%s", err, out)
		}
		return string(out)
	}

	out := render()
	for _, want := range []string{
		"--k8s-egress-proctor-ca-configmap=proctor-ca",
		"--k8s-egress-proctor-token-audience=agentrunner-egress-proctor",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("default envoy render missing %q", want)
		}
	}
	// Custom values are honored verbatim (unprefixed: cluster-shared names).
	out = render("--set", "sandbox.egress.proctorCAConfigMap=custom-proctor-ca",
		"--set", "sandbox.egress.proctorTokenAudience=custom-proctor-audience")
	for _, want := range []string{
		"--k8s-egress-proctor-ca-configmap=custom-proctor-ca",
		"--k8s-egress-proctor-token-audience=custom-proctor-audience",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("custom envoy render missing %q", want)
		}
	}
	// Default static envoy render must not emit decision-point proctor TLS flags.
	out = renderDefaultStaticEnvoy(t, helm)
	if strings.Contains(out, "--k8s-egress-proctor-ca-configmap") ||
		strings.Contains(out, "--k8s-egress-proctor-token-audience") {
		t.Errorf("default static envoy render must not emit proctor TLS flags:\n%s", out)
	}
}

// renderDefaultStaticEnvoy renders the chart with default values (static envoy backend).
func renderDefaultStaticEnvoy(t *testing.T, helm string) string {
	t.Helper()
	out, err := exec.Command(helm, "template", "rel", ".", "--namespace", "session-system").CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	return string(out)
}

// TestEgressGrantRBACDefaultSingleNamespace proves the default render grants
// the egressgrants surface only in the sandbox namespace (no extra bindings,
// output otherwise unchanged from the pre-#369 chart).
func TestEgressGrantRBACDefaultSingleNamespace(t *testing.T) {
	out := renderChart(t)
	count := 0
	for _, doc := range strings.Split(out, "---") {
		if strings.Contains(doc, "kind: RoleBinding") && strings.Contains(doc, "name: session-hub-egress-grants") {
			if !strings.Contains(doc, "namespace: interactive-sessions") {
				t.Errorf("default egress-grants RoleBinding must target the sandbox namespace, got:\n%s", doc)
			}
			count++
		}
	}
	if count != 1 {
		t.Errorf("default render should have exactly 1 egress-grants RoleBinding, got %d:\n%s", count, out)
	}
	if strings.Contains(out, "actions-runners") {
		t.Errorf("default render must not mention actions-runners, got:\n%s", out)
	}
}

func TestDefaultStaticEnvoyOmitsDecisionPointAndRejectsSquid(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "decision-point") {
		t.Errorf("default static envoy render must not emit decision-point resources, got:\n%s", out)
	}
	if !strings.Contains(out, "--k8s-egress-backend=envoy") {
		t.Errorf("default render must set --k8s-egress-backend=envoy, got:\n%s", out)
	}
	if strings.Contains(out, "squid") {
		t.Errorf("default static envoy render must not reference squid, got:\n%s", out)
	}

	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping squid rejection test")
	}
	failOut, err := exec.Command(helm, "template", "rel", ".", "--namespace", "session-system",
		"--set", "sandbox.egress.backend=squid").CombinedOutput()
	if err == nil {
		t.Fatalf("expected sandbox.egress.backend=squid to fail the render, got:\n%s", failOut)
	}
	if !strings.Contains(string(failOut), `sandbox.egress.backend="squid" has been retired`) {
		t.Errorf("expected migration error for retired squid backend, got:\n%s", failOut)
	}
}

// TestProctorApprovalsPatchNoRPCArtifacts proves (issue #390) that the
// approvals=patch default (with backend=envoy) renders no RPC-mode
// artifacts: no projected proctor token volume, no proctor-ca volume/mount,
// no --k8s-egress-proctor-approvals/--k8s-egress-grant-ttl/ca-file/token-file
// args, and no approve/deny verbs on the egress-grants Role (byte-stable vs
// the pre-#390 chart apart from unchanged comments).
func TestProctorApprovalsPatchNoRPCArtifacts(t *testing.T) {
	out := renderChart(t, "--set", "sandbox.egress.backend=envoy")
	for _, banned := range []string{
		"projected:",
		"serviceAccountToken",
		"name: proctor-token",
		"mountPath: /etc/proctor-ca",
		"--k8s-egress-proctor-approvals",
		"--k8s-egress-grant-ttl",
		"--k8s-egress-proctor-ca-file",
		"--k8s-egress-proctor-token-file",
		`verbs: ["approve"`,
	} {
		if strings.Contains(out, banned) {
			t.Errorf("approvals=patch envoy render must not contain %q, got:\n%s", banned, out)
		}
	}
	if !strings.Contains(out, `verbs: ["get", "list", "watch", "patch"]`) {
		t.Errorf("approvals=patch envoy render must keep the pre-#390 egress-grants verbs, got:\n%s", out)
	}
}

// TestProctorApprovalsRPCRendersProctorChannel asserts (issue #390) that
// approvals=rpc with backend=envoy renders the projected proctor token
// (proctorTokenAudience, 1h expiry), the proctor-ca ConfigMap mount, the
// approve/deny RBAC verbs, and the four new hub args.
func TestProctorApprovalsRPCRendersProctorChannel(t *testing.T) {
	out := renderChart(t,
		"--set", "sandbox.egress.backend=envoy",
		"--set", "sandbox.egress.dynamicGrants.enabled=true",
		"--set", "sandbox.egress.approvals=rpc",
	)
	for _, want := range []string{
		"--k8s-egress-proctor-approvals=rpc",
		"--k8s-egress-grant-ttl=24h",
		"--k8s-egress-proctor-ca-file=/etc/proctor-ca/ca.crt",
		"--k8s-egress-proctor-token-file=/var/run/secrets/agentrunner/proctor-token/token",
		"- name: proctor-ca",
		"- name: proctor-token",
		"projected:",
		"serviceAccountToken:",
		"audience: agentrunner-egress-proctor",
		"expirationSeconds: 3600",
		"mountPath: /etc/proctor-ca",
		"mountPath: /var/run/secrets/agentrunner/proctor-token",
		`verbs: ["approve", "deny", "get", "list", "watch", "patch"]`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("approvals=rpc envoy render missing %q, got:\n%s", want, out)
		}
	}
	// The proctor-ca volume references the cluster-shared ConfigMap name
	// (sandbox.egress.proctorCAConfigMap), never a release-prefixed one.
	if !strings.Contains(out, "configMap:\n            name: proctor-ca") &&
		!strings.Contains(out, "name: proctor-ca") {
		t.Errorf("approvals=rpc render must mount ConfigMap/proctor-ca, got:\n%s", out)
	}
}

// TestProctorApprovalsRPCOverrides proves the rpc-mode artifacts honor
// custom proctorTokenAudience and grantTTL values.
func TestProctorApprovalsRPCOverrides(t *testing.T) {
	out := renderChart(t,
		"--set", "sandbox.egress.backend=envoy",
		"--set", "sandbox.egress.dynamicGrants.enabled=true",
		"--set", "sandbox.egress.approvals=rpc",
		"--set", "sandbox.egress.proctorTokenAudience=custom-proctor-audience",
		"--set", "sandbox.egress.proctorCAConfigMap=custom-proctor-ca",
		"--set", "sandbox.egress.grantTTL=48h",
	)
	for _, want := range []string{
		"audience: custom-proctor-audience",
		"--k8s-egress-grant-ttl=48h",
		"name: custom-proctor-ca",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("approvals=rpc override render missing %q, got:\n%s", want, out)
		}
	}
}

// TestProctorApprovalsRPCRequiresDynamicGrants proves approvals=rpc fails the
// render without dynamicGrants.enabled=true (static Envoy mode has no proctor
// channel), instead of silently downgrading to patch mode.
func TestProctorApprovalsRPCRequiresEnvoyBackend(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	for _, setArgs := range [][]string{
		{"sandbox.egress.approvals=rpc"},
		{"sandbox.egress.approvals=rpc", "sandbox.egress.backend=envoy"},
	} {
		args := []string{"template", "k8s-agents", ".", "--namespace", "session-system"}
		for _, kv := range setArgs {
			args = append(args, "--set", kv)
		}
		out, err := exec.Command(helm, args...).CombinedOutput()
		if err == nil {
			t.Fatalf("expected %v to fail the render, got:\n%s", setArgs, out)
		}
		if !strings.Contains(string(out), `sandbox.egress.approvals=rpc requires sandbox.egress.dynamicGrants.enabled=true`) {
			t.Errorf("expected render error naming the dynamicGrants requirement for %v, got:\n%s", setArgs, out)
		}
	}
}

// TestProctorApprovalsInvalidValueFails proves a typo in
// sandbox.egress.approvals fails the render instead of silently falling back
// to the default decision path.
func TestProctorApprovalsInvalidValueFails(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "rel", ".", "--namespace", "session-system",
		"--set", "sandbox.egress.approvals=bogus").CombinedOutput()
	if err == nil {
		t.Fatalf("expected approvals=bogus to fail the render, got:\n%s", out)
	}
	if !strings.Contains(string(out), `sandbox.egress.approvals must be "patch" or "rpc"`) {
		t.Errorf("expected render error naming sandbox.egress.approvals, got:\n%s", out)
	}
}

// TestEgressGateUnsetRenderUnchanged proves (issue #394) the gate-off
// guarantee: with no gate* values set on either the default render or
// dynamicGrants render, no --k8s-egress-gate-* arg and no gate* value string
// appears anywhere, so the render stays byte-identical to the pre-#394 chart.
func TestEgressGateUnsetRenderUnchanged(t *testing.T) {
	for name, out := range map[string]string{
		"default-static-envoy": renderChart(t),
		"explicit-envoy":       renderChart(t, "--set", "sandbox.egress.backend=envoy"),
	} {
		for _, banned := range []string{
			"--k8s-egress-gate-address",
			"--k8s-egress-gate-ca-configmap",
			"--k8s-egress-gate-audience",
			"--k8s-egress-gate-dns-servers",
			"gateAddress",
			"gateCAConfigMap",
			"gateAudience",
			"gateDNSServers",
		} {
			if strings.Contains(out, banned) {
				t.Errorf("%s gate-off render must not contain %q, got:\n%s", name, banned, out)
			}
		}
	}
}

// TestEgressGateValuesRenderHubArgs asserts (issue #394) that with
// backend=envoy and the gate* values set, the session-hub Deployment carries
// exactly the four --k8s-egress-gate-* args (and nothing else changes in the
// render); unset gate values fall back to the hub flag defaults, so a
// gateAddress-only render emits only the address arg.
func TestEgressGateValuesRenderHubArgs(t *testing.T) {
	out := renderChart(t,
		"--set", "sandbox.egress.backend=envoy",
		"--set", "sandbox.egress.gateAddress=egress-gate.egress-gate.svc.cluster.local:9443",
		"--set", "sandbox.egress.gateCAConfigMap=custom-gate-ca",
		"--set", "sandbox.egress.gateAudience=custom-gate-audience",
		"--set-string", "sandbox.egress.gateDNSServers={169.254.20.10,10.0.0.53}",
	)
	for _, want := range []string{
		"--k8s-egress-gate-address=egress-gate.egress-gate.svc.cluster.local:9443",
		"--k8s-egress-gate-ca-configmap=custom-gate-ca",
		"--k8s-egress-gate-audience=custom-gate-audience",
		"--k8s-egress-gate-dns-servers=169.254.20.10,10.0.0.53",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("gate-set render missing %q, got:\n%s", want, out)
		}
	}
	// The gate knobs are hub args only: no sandbox-namespace objects, pods,
	// or volumes are rendered by this chart for the gate.
	for _, doc := range strings.Split(out, "---") {
		if !strings.Contains(doc, "kind: Deployment") && strings.Contains(doc, "egress-gate") {
			t.Errorf("gate values must not render gate objects outside the hub Deployment, got:\n%s", doc)
		}
	}

	// gateAddress alone: only the address arg renders; the CA/audience/DNS
	// flags stay absent so the hub applies its own defaults (egress-gate-ca /
	// agentrunner-egress-gate) — except DNS servers, which the hub requires
	// alongside the address at startup.
	partial := renderChart(t,
		"--set", "sandbox.egress.backend=envoy",
		"--set", "sandbox.egress.gateAddress=egress-gate.egress-gate.svc.cluster.local:9443",
	)
	if !strings.Contains(partial, "--k8s-egress-gate-address=egress-gate.egress-gate.svc.cluster.local:9443") {
		t.Errorf("gateAddress-only render missing the address arg, got:\n%s", partial)
	}
	for _, banned := range []string{
		"--k8s-egress-gate-ca-configmap",
		"--k8s-egress-gate-audience",
		"--k8s-egress-gate-dns-servers",
	} {
		if strings.Contains(partial, banned) {
			t.Errorf("gateAddress-only render must not emit unset knob %q, got:\n%s", banned, partial)
		}
	}
}

// TestEgressGateRequiresEnvoyBackend proves gate* knobs fail when paired
// with the retired backend=squid (rejected by the backend=squid guard).
func TestEgressGateRequiresEnvoyBackend(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "sandbox.egress.backend=squid",
		"--set", "sandbox.egress.gateAddress=egress-gate.egress-gate.svc.cluster.local:9443").CombinedOutput()
	if err == nil {
		t.Fatalf("expected gateAddress under backend=squid to fail the render, got:\n%s", out)
	}
	if !strings.Contains(string(out), `sandbox.egress.backend="squid" has been retired`) {
		t.Errorf("expected render error rejecting retired squid backend, got:\n%s", out)
	}
}

// TestStaticEnvoyBackendOmitsDecisionPointAndProctor pins issue #415's chart
// contract: the default backend=envoy render (static Envoy mode) omits the
// decision-point RBAC triple, the --k8s-decision-point-* /
// --k8s-egress-proctor-* hub args, --k8s-api-egress-cidrs, and
// --k8s-egress-dynamic-grants entirely (the hub renders the static
// bootstrap, so no CRD/proctor/decision-point wiring is needed), while
// sandbox.egress.dynamicGrants.enabled=true restores the dynamic-grants
// render (RBAC triple + all the hub args).
func TestStaticEnvoyBackendOmitsDecisionPointAndProctor(t *testing.T) {
	static := renderChart(t, "--set", "sandbox.egress.backend=envoy")
	for _, banned := range []string{
		"-decision-point\n",
		"-agentrunner-envoyegress-decision-point",
		"--k8s-decision-point-",
		"--k8s-egress-proctor-",
		"--k8s-api-egress-cidrs",
		"--k8s-egress-dynamic-grants",
	} {
		if strings.Contains(static, banned) {
			t.Errorf("static envoy render must not contain %q, got:\n%s", banned, static)
		}
	}
	// The static render keeps the envoy-backend essentials: the shared
	// bootstrap ConfigMap name + hub arg, the envoy image arg, and the hub's
	// own egress-grants RBAC (unchanged by issue #415).
	for _, want := range []string{
		"--k8s-envoy-bootstrap-configmap=k8s-agents-session-hub-sandbox-envoy-bootstrap",
		"--k8s-envoy-image=envoyproxy/envoy:v1.40-latest",
		"name: session-hub-egress-grants",
	} {
		if !strings.Contains(static, want) {
			t.Errorf("static envoy render missing %q, got:\n%s", want, static)
		}
	}

	dynamic := renderChart(t,
		"--set", "sandbox.egress.backend=envoy",
		"--set", "sandbox.egress.dynamicGrants.enabled=true",
		"--set", "sandbox.egress.kubernetesApiCidrs={10.96.0.1/32}",
	)
	for _, want := range []string{
		"--k8s-egress-dynamic-grants=true",
		"--k8s-decision-point-serviceaccount=k8s-agents-session-hub-decision-point",
		"--k8s-decision-point-server-options-configmap=k8s-agents-session-hub-decision-point-server-options",
		"--k8s-decision-point-image=ghcr.io/wrossmorrow/agentrunner-egress-decision-point:0.8.0",
		"--k8s-egress-proctor-address=agentrunner-envoyegress.agentrunner-egress.svc.cluster.local:8443",
		"--k8s-egress-proctor-ca-configmap=proctor-ca",
		"--k8s-egress-proctor-token-audience=agentrunner-egress-proctor",
		"--k8s-api-egress-cidrs=10.96.0.1/32",
		"name: k8s-agents-session-hub-decision-point",
		"name: k8s-agents-session-hub-agentrunner-envoyegress-decision-point",
		// EgressGrant RBAC (hub + decision-point Roles) carries the
		// agentrunner.wrossmorrow.org group after the v0.8.0 CRD move.
		`apiGroups: ["agentrunner.wrossmorrow.org"]`,
	} {
		if !strings.Contains(dynamic, want) {
			t.Errorf("dynamic-grants envoy render missing %q, got:\n%s", want, dynamic)
		}
	}
}

// TestStaticEnvoyModeWarnsOnLegacyDynamicKnobs pins issue #422's upgrade
// guard: with dynamicGrants.enabled=false (static Envoy mode), setting
// kubernetesApiCidrs (a dynamic-grants-only knob) renders a WARNING notice
// (top-of-manifest YAML comment — Helm 3 has no warn template function)
// pointing at sandbox.egress.dynamicGrants.enabled=true, instead of silently
// dropping the decision-point/proctor stack. gate* values render only a NOTE:
// EGR-01 gating is a supported static-mode feature, so a static-mode gate
// rollout must never see the WARNING's dynamic-migration advice (PR #424
// review). The render still succeeds in both cases (notice, not fail), the
// default static render and the dynamic-grants render emit no notice.
func TestStaticEnvoyModeWarnsOnLegacyDynamicKnobs(t *testing.T) {
	const warnFrag = "set sandbox.egress.dynamicGrants.enabled=true to preserve decision-point/proctor enforcement"
	const gateNoteFrag = "EGR-01 gate* gating is a supported static-mode feature"

	staticRender := func(t *testing.T, setArgs ...string) string {
		t.Helper()
		helm, err := exec.LookPath("helm")
		if err != nil {
			t.Skip("helm not found on PATH; skipping chart render test")
		}
		args := []string{"template", "k8s-agents", ".", "--namespace", "session-system",
			"--set", "sandbox.egress.backend=envoy"}
		for _, kv := range setArgs {
			args = append(args, "--set", kv)
		}
		out, err := exec.Command(helm, args...).CombinedOutput()
		if err != nil {
			t.Fatalf("expected the render to succeed (notice, not fail): %v\n%s", err, out)
		}
		return string(out)
	}

	// Dynamic-only knob set with dynamic grants off: WARNING, but still render.
	out := staticRender(t, "sandbox.egress.kubernetesApiCidrs={10.96.0.1/32}")
	if !strings.Contains(out, warnFrag) {
		t.Errorf("static-mode render with kubernetesApiCidrs missing the dynamicGrants opt-in warning, got:\n%s", out)
	}
	if !strings.Contains(out, "kubernetesApiCidrs") {
		t.Errorf("warning should name the offending knob, got:\n%s", out)
	}
	if strings.Contains(out, gateNoteFrag) {
		t.Errorf("gate NOTE must not render without gate* values, got:\n%s", out)
	}

	// gate* values alone (supported static-mode configuration): NOTE only, no
	// WARNING and no migration advice that would break a static-mode gate
	// rollout lacking the EgressGrant CRD + central proctor.
	gateOut := staticRender(t,
		"sandbox.egress.gateAddress=egress-gate.egress-gate.svc.cluster.local:9443",
		"sandbox.egress.gateDNSServers={169.254.20.10}",
	)
	if !strings.Contains(gateOut, gateNoteFrag) {
		t.Errorf("static-mode render with gate* values missing the gate NOTE, got:\n%s", gateOut)
	}
	if !strings.Contains(gateOut, "gateAddress") || !strings.Contains(gateOut, "gateDNSServers") {
		t.Errorf("gate NOTE should name the offending knobs, got:\n%s", gateOut)
	}
	if strings.Contains(gateOut, warnFrag) || strings.Contains(gateOut, "# WARNING") {
		t.Errorf("gate* alone in static mode is a supported configuration and must not emit the dynamic-migration WARNING, got:\n%s", gateOut)
	}
	// The NOTE's opt-in sentence must be explicitly conditional on having run
	// the dynamic model before.
	if !strings.Contains(gateOut, "Only if you previously ran the pre-#415 dynamic two-sidecar envoy model") {
		t.Errorf("gate NOTE must condition the dynamicGrants opt-in on a prior dynamic-model install, got:\n%s", gateOut)
	}

	// Default static render (no legacy knobs): no notice.
	if out := renderChart(t, "--set", "sandbox.egress.backend=envoy"); strings.Contains(out, warnFrag) || strings.Contains(out, gateNoteFrag) {
		t.Errorf("default static envoy render must not emit dynamic-grants migration notices, got:\n%s", out)
	}

	// Dynamic grants explicitly enabled: no notice even with legacy knobs.
	dynamic := renderChart(t,
		"--set", "sandbox.egress.backend=envoy",
		"--set", "sandbox.egress.dynamicGrants.enabled=true",
		"--set", "sandbox.egress.kubernetesApiCidrs={10.96.0.1/32}",
		"--set", "sandbox.egress.gateAddress=egress-gate.egress-gate.svc.cluster.local:9443",
		"--set", "sandbox.egress.gateDNSServers={169.254.20.10}",
	)
	if strings.Contains(dynamic, warnFrag) || strings.Contains(dynamic, gateNoteFrag) {
		t.Errorf("dynamicGrants.enabled=true render must not emit migration notices, got:\n%s", dynamic)
	}
}

// TestEgressSinkUnsetRenderUnchanged proves (issue #447) the sink-off
// guarantee: with no sink* values set, no --k8s-egress-sink-* arg appears in
// the rendered Deployment, so the arg list stays byte-identical to the
// pre-#447 chart.
func TestEgressSinkUnsetRenderUnchanged(t *testing.T) {
	for name, out := range map[string]string{
		"default-static-envoy": renderChart(t),
		"explicit-envoy":       renderChart(t, "--set", "sandbox.egress.backend=envoy"),
	} {
		for _, banned := range []string{
			"--k8s-egress-sink-address",
			"--k8s-egress-sink-namespace",
		} {
			if strings.Contains(out, banned) {
				t.Errorf("%s sink-off render must not contain %q, got:\n%s", name, banned, out)
			}
		}
	}
}

// TestEgressSinkValuesRenderHubArgs asserts (issue #447) that with
// sandbox.egress.sinkAddress set, the session-hub Deployment carries
// --k8s-egress-sink-address, and that sinkNamespace renders only when set
// (empty falls back to the hub default egress-sink, so a sinkAddress-only
// render emits only the address arg).
func TestEgressSinkValuesRenderHubArgs(t *testing.T) {
	out := renderChart(t,
		"--set", "sandbox.egress.backend=envoy",
		"--set", "sandbox.egress.sinkAddress=egress-sink.egress-sink.svc.cluster.local:9090",
		"--set", "sandbox.egress.sinkNamespace=collector",
	)
	for _, want := range []string{
		"--k8s-egress-sink-address=egress-sink.egress-sink.svc.cluster.local:9090",
		"--k8s-egress-sink-namespace=collector",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("sink-set render missing %q, got:\n%s", want, out)
		}
	}
	// The sink knobs are hub args only: no sink objects are rendered by this
	// chart outside the hub Deployment.
	for _, doc := range strings.Split(out, "---") {
		if !strings.Contains(doc, "kind: Deployment") && strings.Contains(doc, "egress-sink") {
			t.Errorf("sink values must not render sink objects outside the hub Deployment, got:\n%s", doc)
		}
	}

	// sinkAddress alone: only the address arg renders; the namespace flag
	// stays absent so the hub applies its own default (egress-sink).
	partial := renderChart(t,
		"--set", "sandbox.egress.backend=envoy",
		"--set", "sandbox.egress.sinkAddress=egress-sink.egress-sink.svc.cluster.local:9090",
	)
	if !strings.Contains(partial, "--k8s-egress-sink-address=egress-sink.egress-sink.svc.cluster.local:9090") {
		t.Errorf("sinkAddress-only render missing the address arg, got:\n%s", partial)
	}
	if strings.Contains(partial, "--k8s-egress-sink-namespace") {
		t.Errorf("sinkAddress-only render must not emit the unset namespace arg, got:\n%s", partial)
	}
}

// TestAutoRerunUnsetRenderUnchanged proves (issue #561) the gate-off
// guarantee: with no autoRerun* values set, no --auto-rerun-* arg appears in
// the rendered Deployment, so the arg list stays byte-identical to the
// pre-#561 chart (auto-rerun off, matching the hub default).
func TestAutoRerunUnsetRenderUnchanged(t *testing.T) {
	out := renderChart(t)
	for _, banned := range []string{
		"--auto-rerun-kinds",
		"--auto-rerun-max-attempts",
	} {
		if strings.Contains(out, banned) {
			t.Errorf("gate-off render must not contain %q, got:\n%s", banned, out)
		}
	}
}

// TestAutoRerunValuesRenderHubArgs asserts (issue #561) that with
// autoRerun.kinds set (plus the required wakeup.githubAppSecretName App
// token provider), the session-hub Deployment carries --auto-rerun-kinds and
// --auto-rerun-max-attempts; maxAttempts=0 drops only the max-attempts arg so
// the hub flag default applies.
func TestAutoRerunValuesRenderHubArgs(t *testing.T) {
	out := renderChart(t,
		"--set", `autoRerun.kinds=review\,suggest`,
		"--set", "wakeup.githubAppSecretName=gh-app",
		"--set", "sandbox.githubApp.appId=42",
		"--set", "sandbox.githubApp.installationId=7",
	)
	for _, want := range []string{
		"--auto-rerun-kinds=review,suggest",
		"--auto-rerun-max-attempts=2",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("auto-rerun-set render missing %q, got:\n%s", want, out)
		}
	}

	// maxAttempts=0: only the max-attempts arg drops (hub flag default
	// applies); the kinds arg still renders.
	partial := renderChart(t,
		"--set", "autoRerun.kinds=review",
		"--set", "autoRerun.maxAttempts=0",
		"--set", "wakeup.githubAppSecretName=gh-app",
		"--set", "sandbox.githubApp.appId=42",
		"--set", "sandbox.githubApp.installationId=7",
	)
	if !strings.Contains(partial, "--auto-rerun-kinds=review") {
		t.Errorf("maxAttempts=0 render missing the kinds arg, got:\n%s", partial)
	}
	if strings.Contains(partial, "--auto-rerun-max-attempts") {
		t.Errorf("maxAttempts=0 render must not emit the max-attempts arg (hub default applies), got:\n%s", partial)
	}
}

// TestAutoRerunKindsRequireGitHubApp proves the render-time guard (issue
// #561): the hub disables auto-rerun without a GitHub App token provider, so
// kinds without wakeup.githubAppSecretName must fail the render instead of
// shipping an inert wiring.
func TestAutoRerunKindsRequireGitHubApp(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "autoRerun.kinds=review").CombinedOutput()
	if err == nil {
		t.Fatalf("expected kinds without wakeup.githubAppSecretName to fail the render, got:\n%s", out)
	}
	if !strings.Contains(string(out), "autoRerun.kinds requires wakeup.githubAppSecretName") {
		t.Errorf("expected auto-rerun guard error, got:\n%s", out)
	}
}

// TestPlannerWaveWrapUpUnsetRenderUnchanged proves (issue #807) the gate-off
// guarantee: with no plannerWaveWrapUp value set, no SESSION_PLANNER_WAVE_WRAPUP
// env var appears anywhere in the rendered manifests, so the render stays
// byte-identical to the pre-#807 chart (wave wrap-up off, matching the hub's
// envBool default).
func TestPlannerWaveWrapUpUnsetRenderUnchanged(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "SESSION_PLANNER_WAVE_WRAPUP") {
		t.Errorf("gate-off render must not contain SESSION_PLANNER_WAVE_WRAPUP, got:\n%s", out)
	}
}

// TestPlannerWaveWrapUpValuesRenderEnv asserts (issue #807) that with
// hub.plannerWaveWrapUp=true the env var renders on the hub Deployment for
// both the standalone (role=all) topology and the split topology (hub +
// ingestor Deployments, where the ingestor drives the task-done transitions
// that fire the hook).
func TestPlannerWaveWrapUpValuesRenderEnv(t *testing.T) {
	// Standalone (role=all): the hub Deployment carries the env.
	standalone := renderChart(t, "--set", "hub.plannerWaveWrapUp=true")
	hub := ingestorDoc(t, standalone, "Deployment", "name: session-hub\n")
	if !strings.Contains(hub, "- name: SESSION_PLANNER_WAVE_WRAPUP\n              value: \"true\"") {
		t.Errorf("standalone render missing SESSION_PLANNER_WAVE_WRAPUP on the hub Deployment, got:\n%s", hub)
	}

	// Split topology (web + ingestor): both Deployments carry the env. The
	// render guard requires webInternalUrl + dispatch bearer with
	// service.internalPort, so wire the full dispatch path here.
	split := renderChart(t,
		"--set", "hub.plannerWaveWrapUp=true",
		"--set", "hub.ingestor.enabled=true",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://user:pass@pg.ns.svc:5432/db",
		"--set", "service.internalPort=8788",
		"--set", "webInternalUrl=http://session-hub-web.ns.svc:8788",
		"--set", "webInternalDispatchTokenSecret=bearer",
	)
	web := ingestorDoc(t, split, "Deployment", "name: session-hub\n")
	if !strings.Contains(web, "- name: SESSION_PLANNER_WAVE_WRAPUP") {
		t.Errorf("split render missing SESSION_PLANNER_WAVE_WRAPUP on the web Deployment, got:\n%s", web)
	}
	ring := ingestorDoc(t, split, "Deployment", "name: session-hub-ingestor\n")
	if !strings.Contains(ring, "- name: SESSION_PLANNER_WAVE_WRAPUP") {
		t.Errorf("split render missing SESSION_PLANNER_WAVE_WRAPUP on the ingestor Deployment, got:\n%s", ring)
	}
}

// TestPlannerWaveWrapUpSplitTopologyRequiresWebInternalUrl proves the render
// guard (issue #807): hub.plannerWaveWrapUp with hub.ingestor.enabled and no
// webInternalUrl must fail the render — the ingestor has no Spawner, so its
// wrap-up deliveries (paused resume, closed-fork) would silently degrade to
// logged skips without the web-tier dispatch base.
func TestPlannerWaveWrapUpSplitTopologyRequiresWebInternalUrl(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "hub.plannerWaveWrapUp=true",
		"--set", "hub.ingestor.enabled=true",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://user:pass@pg.ns.svc:5432/db",
		"--set", "webInternalDispatchTokenSecret=bearer",
	).CombinedOutput()
	if err == nil {
		t.Fatalf("expected plannerWaveWrapUp without webInternalUrl to fail the render, got:\n%s", out)
	}
	if !strings.Contains(string(out), "hub.plannerWaveWrapUp requires webInternalUrl") {
		t.Errorf("expected wave-wrap-up dispatch guard error, got:\n%s", out)
	}
}

// TestStorageBackendEnvDefaultAbsent asserts (issue #481) that the default
// render emits no session-storage backend env vars: gcs/s3/abs are all empty
// and the hub falls back to its local DirStore.
func TestStorageBackendEnvDefaultAbsent(t *testing.T) {
	out := renderChart(t)
	for _, name := range []string{
		"SESSION_GCS_BUCKET",
		"SESSION_S3_BUCKET",
		"SESSION_S3_ENDPOINT",
		"SESSION_S3_FORCE_PATH_STYLE",
		"SESSION_ABS_ACCOUNT_URL",
		"SESSION_ABS_CONTAINER",
		"SESSION_ABS_ENDPOINT",
		"SESSION_ABS_INSECURE_HTTP",
	} {
		if strings.Contains(out, name) {
			t.Errorf("default render must not contain %s, got:\n%s", name, out)
		}
	}
}

// TestS3StorageEnvRendering asserts (issue #481) that s3.bucket renders
// SESSION_S3_BUCKET and the optional endpoint/forcePathStyle values render
// SESSION_S3_ENDPOINT / SESSION_S3_FORCE_PATH_STYLE only when set.
func TestS3StorageEnvRendering(t *testing.T) {
	full := renderChart(t,
		"--set", "s3.bucket=test-bucket",
		"--set", "s3.endpoint=http://minio:9000",
		"--set", "s3.forcePathStyle=true",
	)
	for _, want := range []string{
		"- name: SESSION_S3_BUCKET\n              value: \"test-bucket\"",
		"- name: SESSION_S3_ENDPOINT\n              value: \"http://minio:9000\"",
		"- name: SESSION_S3_FORCE_PATH_STYLE\n              value: \"true\"",
	} {
		if !strings.Contains(full, want) {
			t.Errorf("s3-full render missing %q, got:\n%s", want, full)
		}
	}
	if strings.Contains(full, "SESSION_GCS_BUCKET") {
		t.Errorf("s3-only render must not emit SESSION_GCS_BUCKET, got:\n%s", full)
	}

	// bucket alone: no endpoint / path-style env vars.
	bucketOnly := renderChart(t, "--set", "s3.bucket=test-bucket")
	if !strings.Contains(bucketOnly, "- name: SESSION_S3_BUCKET\n              value: \"test-bucket\"") {
		t.Errorf("s3-bucket-only render missing SESSION_S3_BUCKET, got:\n%s", bucketOnly)
	}
	for _, absent := range []string{"SESSION_S3_ENDPOINT", "SESSION_S3_FORCE_PATH_STYLE"} {
		if strings.Contains(bucketOnly, absent) {
			t.Errorf("s3-bucket-only render must not contain %s, got:\n%s", absent, bucketOnly)
		}
	}
}

// TestABSStorageEnvRendering asserts (issue #481) that abs.container renders
// SESSION_ABS_CONTAINER and the optional accountUrl/endpoint/insecureHttp
// values render SESSION_ABS_ACCOUNT_URL / SESSION_ABS_ENDPOINT /
// SESSION_ABS_INSECURE_HTTP only when set.
func TestABSStorageEnvRendering(t *testing.T) {
	full := renderChart(t,
		"--set", "abs.accountUrl=https://example.blob.core.windows.net",
		"--set", "abs.container=test",
		"--set", "abs.endpoint=http://azurite:10000/devstoreaccount1",
		"--set", "abs.insecureHttp=true",
	)
	for _, want := range []string{
		"- name: SESSION_ABS_ACCOUNT_URL\n              value: \"https://example.blob.core.windows.net\"",
		"- name: SESSION_ABS_CONTAINER\n              value: \"test\"",
		"- name: SESSION_ABS_ENDPOINT\n              value: \"http://azurite:10000/devstoreaccount1\"",
		"- name: SESSION_ABS_INSECURE_HTTP\n              value: \"true\"",
	} {
		if !strings.Contains(full, want) {
			t.Errorf("abs-full render missing %q, got:\n%s", want, full)
		}
	}
	if strings.Contains(full, "SESSION_GCS_BUCKET") || strings.Contains(full, "SESSION_S3_BUCKET") {
		t.Errorf("abs-only render must not emit GCS/S3 env vars, got:\n%s", full)
	}

	// container + accountUrl only: no endpoint / insecureHttp env vars.
	// (abs.container alone fails the render — the hub log.Fatals without a
	// locator — so the minimal legal shape pairs it with accountUrl.)
	minimal := renderChart(t,
		"--set", "abs.accountUrl=https://example.blob.core.windows.net",
		"--set", "abs.container=test",
	)
	if !strings.Contains(minimal, "- name: SESSION_ABS_CONTAINER\n              value: \"test\"") {
		t.Errorf("abs-minimal render missing SESSION_ABS_CONTAINER, got:\n%s", minimal)
	}
	for _, absent := range []string{"SESSION_ABS_ENDPOINT", "SESSION_ABS_INSECURE_HTTP"} {
		if strings.Contains(minimal, absent) {
			t.Errorf("abs-minimal render must not contain %s, got:\n%s", absent, minimal)
		}
	}
}

// TestMultipleStoreBackendsFailRender proves (issue #490) that setting more
// than one session-archive backend fails the render at deploy time (instead
// of rendering cleanly and crashing the hub pod later), and that partial
// ABS configurations (auxiliary flags without abs.container) fail too. The
// render-time guards mirror validateStoreFlags in cmd/session-hub/main.go.
func TestMultipleStoreBackendsFailRender(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	const mutuallyExclusive = "mutually exclusive; set at most one"
	const absAuxRequiresContainer = "require abs.container"
	const absContainerRequiresLocator = "abs.container requires abs.accountUrl"
	for _, tc := range []struct {
		name  string
		set   []string
		wantS string // substring the error must contain
	}{
		{
			name:  "gcs+s3",
			set:   []string{"gcs.bucket=a", "s3.bucket=b"},
			wantS: mutuallyExclusive,
		},
		{
			name:  "gcs+abs",
			set:   []string{"gcs.bucket=a", "abs.container=c"},
			wantS: mutuallyExclusive,
		},
		{
			name:  "s3+abs",
			set:   []string{"s3.bucket=b", "abs.container=c"},
			wantS: mutuallyExclusive,
		},
		{
			name:  "all three",
			set:   []string{"gcs.bucket=a", "s3.bucket=b", "abs.container=c"},
			wantS: mutuallyExclusive,
		},
		{
			name:  "abs.accountUrl without abs.container",
			set:   []string{"abs.accountUrl=https://example.blob.core.windows.net"},
			wantS: absAuxRequiresContainer,
		},
		{
			name:  "abs.endpoint without abs.container",
			set:   []string{"abs.endpoint=http://azurite:10000/devstoreaccount1"},
			wantS: absAuxRequiresContainer,
		},
		{
			name:  "abs.insecureHttp without abs.container",
			set:   []string{"abs.insecureHttp=true"},
			wantS: absAuxRequiresContainer,
		},
		{
			// ABS aux flags wired via extraEnv are invisible to the chart-value
			// checks but the hub flags default from these env vars, so a lone
			// aux entry still log.Fatalf's the pod post-render.
			name:  "extraEnv SESSION_ABS_ACCOUNT_URL without abs.container",
			set:   []string{"extraEnv[0].name=SESSION_ABS_ACCOUNT_URL", "extraEnv[0].value=https://example.blob.core.windows.net"},
			wantS: absAuxRequiresContainer,
		},
		{
			name:  "extraEnv SESSION_ABS_ENDPOINT without abs.container",
			set:   []string{"extraEnv[0].name=SESSION_ABS_ENDPOINT", "extraEnv[0].value=http://azurite:10000/devstoreaccount1"},
			wantS: absAuxRequiresContainer,
		},
		{
			name:  "extraEnv SESSION_ABS_INSECURE_HTTP without abs.container",
			set:   []string{"extraEnv[0].name=SESSION_ABS_INSECURE_HTTP", "extraEnv[0].value=true"},
			wantS: absAuxRequiresContainer,
		},
		{
			// The aux entry coexists with a *non-ABS* backend: aux flags are
			// still meaningless without abs.container, so the render must fail
			// with the aux guard rather than render a CrashLoopBackOff pod.
			name:  "gcs.bucket + extraEnv SESSION_ABS_ACCOUNT_URL",
			set:   []string{"gcs.bucket=a", "extraEnv[0].name=SESSION_ABS_ACCOUNT_URL", "extraEnv[0].value=https://example.blob.core.windows.net"},
			wantS: absAuxRequiresContainer,
		},
		{
			name:  "s3.bucket + extraEnv SESSION_ABS_INSECURE_HTTP",
			set:   []string{"s3.bucket=b", "extraEnv[0].name=SESSION_ABS_INSECURE_HTTP", "extraEnv[0].value=true"},
			wantS: absAuxRequiresContainer,
		},
		{
			// A valueFrom-sourced aux entry carries a real value the render
			// cannot read: same as a non-empty `value`, so it counts.
			name:  "extraEnv SESSION_ABS_ENDPOINT valueFrom without abs.container",
			set:   []string{"extraEnv[0].name=SESSION_ABS_ENDPOINT", "extraEnv[0].valueFrom.secretKeyRef.name=abs-secret", "extraEnv[0].valueFrom.secretKeyRef.key=endpoint"},
			wantS: absAuxRequiresContainer,
		},
		{
			// The shape the hub log.Fatalf's on at startup ("--abs-container
			// requires --abs-account-url (or --abs-endpoint)..."): caught here
			// instead of as a CrashLoopBackOff pod.
			name:  "abs.container without accountUrl/endpoint",
			set:   []string{"abs.container=c"},
			wantS: absContainerRequiresLocator,
		},
		{
			// Only SESSION_ABS_ACCOUNT_URL / SESSION_ABS_ENDPOINT supply a
			// locator; other SESSION_ABS_* extraEnv names (no locator) must not
			// exempt the guard or the hub would still log.Fatalf at startup.
			name:  "abs.container with extraEnv SESSION_ABS_INSECURE_HTTP only",
			set:   []string{"abs.container=c", "extraEnv[0].name=SESSION_ABS_INSECURE_HTTP", "extraEnv[0].value=true"},
			wantS: absContainerRequiresLocator,
		},
		{
			name:  "abs.container with extraEnv SESSION_ABS_CONTAINER only",
			set:   []string{"abs.container=c", "extraEnv[0].name=SESSION_ABS_CONTAINER", "extraEnv[0].value=c"},
			wantS: absContainerRequiresLocator,
		},
		{
			// Same locator-guard crash class with the container itself wired
			// through extraEnv: no locator anywhere -> the hub log.Fatals
			// post-render, so the render must fail.
			name:  "extraEnv SESSION_ABS_CONTAINER without locator",
			set:   []string{"extraEnv[0].name=SESSION_ABS_CONTAINER", "extraEnv[0].value=c"},
			wantS: absContainerRequiresLocator,
		},
		{
			// An extraEnv entry with an explicitly empty value carries nothing
			// for the hub (it would see an empty locator and log.Fatalf), so it
			// must not exempt the locator guard.
			name:  "abs.container with extraEnv SESSION_ABS_ACCOUNT_URL empty value",
			set:   []string{"abs.container=c", "extraEnv[0].name=SESSION_ABS_ACCOUNT_URL", "extraEnv[0].value="},
			wantS: absContainerRequiresLocator,
		},
		{
			name:  "abs.container with extraEnv SESSION_ABS_ENDPOINT empty value",
			set:   []string{"abs.container=c", "extraEnv[0].name=SESSION_ABS_ENDPOINT", "extraEnv[0].value="},
			wantS: absContainerRequiresLocator,
		},
		{
			// extraEnv-wired backends count toward the exclusivity guard.
			name:  "gcs.bucket + extraEnv SESSION_ABS_CONTAINER",
			set:   []string{"gcs.bucket=a", "extraEnv[0].name=SESSION_ABS_CONTAINER", "extraEnv[0].value=c"},
			wantS: mutuallyExclusive,
		},
		{
			name:  "s3.bucket + extraEnv SESSION_GCS_BUCKET",
			set:   []string{"s3.bucket=b", "extraEnv[0].name=SESSION_GCS_BUCKET", "extraEnv[0].value=a"},
			wantS: mutuallyExclusive,
		},
		{
			name:  "extraEnv SESSION_GCS_BUCKET + extraEnv SESSION_S3_BUCKET",
			set:   []string{"extraEnv[0].name=SESSION_GCS_BUCKET", "extraEnv[0].value=a", "extraEnv[1].name=SESSION_S3_BUCKET", "extraEnv[1].value=b"},
			wantS: mutuallyExclusive,
		},
		{
			name:  "abs.container + extraEnv SESSION_S3_BUCKET",
			set:   []string{"abs.container=c", "abs.accountUrl=https://example.blob.core.windows.net", "extraEnv[0].name=SESSION_S3_BUCKET", "extraEnv[0].value=b"},
			wantS: mutuallyExclusive,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"template", "rel", ".", "--namespace", "session-system"}
			for _, kv := range tc.set {
				args = append(args, "--set", kv)
			}
			out, err := exec.Command(helm, args...).CombinedOutput()
			if err == nil {
				t.Fatalf("expected %v to fail the render, got:\n%s", tc.set, out)
			}
			if !strings.Contains(string(out), tc.wantS) {
				t.Errorf("expected render error containing %q for %v, got:\n%s", tc.wantS, tc.set, out)
			}
		})
	}
}

// TestSingleStoreBackendsRenderCleanly proves (issue #490) the render-time
// exclusivity guard does not regress the legitimate shapes: gcs-only, s3-only,
// abs-with-locator, the extraEnv escape hatch for abs.container, and the
// all-empty local DirStore fallback all render.
func TestSingleStoreBackendsRenderCleanly(t *testing.T) {
	for name, args := range map[string][]string{
		"gcs-only":          {"--set", "gcs.bucket=a"},
		"s3-only":           {"--set", "s3.bucket=b"},
		"abs-with-aux":      {"--set", "abs.accountUrl=https://example.blob.core.windows.net", "--set", "abs.container=c", "--set", "abs.endpoint=http://azurite:10000/devstoreaccount1"},
		"abs-insecure-http": {"--set", "abs.accountUrl=https://example.blob.core.windows.net", "--set", "abs.container=c", "--set", "abs.insecureHttp=true"},
		// abs.container without a chart-level locator fails the render unless
		// the locator itself (SESSION_ABS_ACCOUNT_URL / SESSION_ABS_ENDPOINT)
		// is supplied via extraEnv (the guard cannot see it).
		"abs-container-extraEnv-escape":          {"--set", "abs.container=c", "--set", "extraEnv[0].name=SESSION_ABS_ACCOUNT_URL", "--set", "extraEnv[0].value=https://example.blob.core.windows.net"},
		"abs-container-extraEnv-endpoint-escape": {"--set", "abs.container=c", "--set", "extraEnv[0].name=SESSION_ABS_ENDPOINT", "--set", "extraEnv[0].value=http://azurite:10000/devstoreaccount1"},
		// A valueFrom-sourced locator exempts the guard too (the value lives
		// in a secret the render cannot read).
		"abs-container-extraEnv-valueFrom-escape": {"--set", "abs.container=c", "--set", "extraEnv[0].name=SESSION_ABS_ACCOUNT_URL", "--set", "extraEnv[0].valueFrom.secretKeyRef.name=abs-secret", "--set", "extraEnv[0].valueFrom.secretKeyRef.key=account-url"},
		// The same backend via chart value AND extraEnv is one backend (env
		// duplicates/overrides the name), not an exclusivity violation.
		"gcs-chart-and-env-same-backend": {"--set", "gcs.bucket=a", "--set", "extraEnv[0].name=SESSION_GCS_BUCKET", "--set", "extraEnv[0].value=a"},
		// An env-only backend is a legitimate single-backend shape.
		"gcs-env-only": {"--set", "extraEnv[0].name=SESSION_GCS_BUCKET", "--set", "extraEnv[0].value=a"},
		// extraEnv aux entries alongside abs.container are legitimate aux
		// wiring, and an explicitly-empty aux entry carries nothing for the hub.
		"abs-container-extraEnv-aux":            {"--set", "abs.container=c", "--set", "abs.accountUrl=https://example.blob.core.windows.net", "--set", "extraEnv[0].name=SESSION_ABS_INSECURE_HTTP", "--set", "extraEnv[0].value=true"},
		"extraEnv-aux-empty-value-no-container": {"--set", "extraEnv[0].name=SESSION_ABS_ACCOUNT_URL", "--set", "extraEnv[0].value="},
		"extraEnv-insecure-empty-value":         {"--set", "abs.container=c", "--set", "abs.accountUrl=https://example.blob.core.windows.net", "--set", "extraEnv[0].name=SESSION_ABS_INSECURE_HTTP", "--set", "extraEnv[0].value="},
		"all-empty":                             nil,
	} {
		t.Run(name, func(t *testing.T) {
			out := renderChart(t, args...)
			if !strings.Contains(out, "kind: Deployment") {
				t.Errorf("%s render missing Deployment manifest, got:\n%s", name, out)
			}
		})
	}
}

// TestWorkloadRBACEnabled proves the opt-in issue #497 surface: with a
// deployWatch entry, exactly one deploy-watch Role + RoleBinding pair is
// rendered in the mapped namespace, granting only get/list/watch on apps
// deployments/statefulsets, and the hub args carry the encoded
// --k8s-deploy-watch flag.
func TestWorkloadRBACEnabled(t *testing.T) {
	out := renderChart(t,
		"--set", "deployWatch.k8s-agents.environment=prod",
		"--set", "deployWatch.k8s-agents.namespace=k8s-agents",
		"--set", "deployWatch.k8s-agents.kind=deployment",
		"--set", "deployWatch.k8s-agents.name=k8s-agents-hub",
	)
	roles, bindings := 0, 0
	for _, doc := range strings.Split(out, "---") {
		if !strings.Contains(doc, "name: session-hub-deploy-watch") {
			continue
		}
		if !strings.Contains(doc, "namespace: k8s-agents\n") {
			t.Errorf("deploy-watch pair must land in the mapped namespace, got:\n%s", doc)
		}
		switch {
		case strings.Contains(doc, "kind: RoleBinding"):
			bindings++
		case strings.Contains(doc, "kind: Role\n"):
			roles++
			if !strings.Contains(doc, `resources: ["deployments", "statefulsets"]`) {
				t.Errorf("deploy-watch Role must target apps deployments/statefulsets, got:\n%s", doc)
			}
			if !strings.Contains(doc, `verbs: ["get", "list", "watch"]`) {
				t.Errorf("deploy-watch Role must grant only get/list/watch, got:\n%s", doc)
			}
		}
	}
	if roles != 1 || bindings != 1 {
		t.Errorf("expected exactly 1 Role + 1 RoleBinding, got roles=%d bindings=%d:\n%s", roles, bindings, out)
	}
	if !strings.Contains(out, "--k8s-deploy-watch=") {
		t.Errorf("hub args missing --k8s-deploy-watch, got:\n%s", out)
	}
	if !strings.Contains(out, `"repo":"k8s-agents"`) || !strings.Contains(out, `"environment":"prod"`) ||
		!strings.Contains(out, `"namespace":"k8s-agents"`) || !strings.Contains(out, `"name":"k8s-agents-hub"`) {
		t.Errorf("--k8s-deploy-watch arg must carry the configured target, got:\n%s", out)
	}
}

// TestWorkloadRBACDisabledByDefault proves the feature is opt-in: default
// values render zero workload Roles and no --k8s-deploy-watch arg, so
// existing installs gain no informer or RBAC from an upgrade.
func TestWorkloadRBACDisabledByDefault(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "session-hub-deploy-watch") || strings.Contains(out, "--k8s-deploy-watch") {
		t.Errorf("default render must not contain the workload observer surface, got:\n%s", out)
	}
}

// TestWorkloadRBACDedupesNamespaces proves two deployWatch entries sharing
// a namespace render exactly one Role/RoleBinding pair per namespace (no
// duplicate manifests).
func TestWorkloadRBACDedupesNamespaces(t *testing.T) {
	out := renderChart(t,
		"--set", "deployWatch.a.environment=prod",
		"--set", "deployWatch.a.namespace=shared",
		"--set", "deployWatch.a.name=svc-a",
		"--set", "deployWatch.b.environment=prod",
		"--set", "deployWatch.b.namespace=shared",
		"--set", "deployWatch.b.name=svc-b",
	)
	roles, bindings := 0, 0
	for _, doc := range strings.Split(out, "---") {
		if !strings.Contains(doc, "name: session-hub-deploy-watch") {
			continue
		}
		if strings.Contains(doc, "kind: RoleBinding") {
			bindings++
		} else if strings.Contains(doc, "kind: Role\n") {
			roles++
		}
	}
	if roles != 1 || bindings != 1 {
		t.Errorf("expected exactly 1 Role + 1 RoleBinding for the shared namespace, got roles=%d bindings=%d:\n%s", roles, bindings, out)
	}
}

// TestNotifySlackWebhookDisabledByDefault proves the outbound Slack
// notifier (issue #504) is opt-in: default values render no
// SESSION_NOTIFY_SLACK_WEBHOOK_URL env, so existing installs gain no
// outbound traffic from an upgrade.
func TestNotifySlackWebhookDisabledByDefault(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "SESSION_NOTIFY_SLACK_WEBHOOK_URL") {
		t.Errorf("default render must not contain SESSION_NOTIFY_SLACK_WEBHOOK_URL, got:\n%s", out)
	}
}

// TestNotifySlackWebhookExistingSecret proves the webhook URL rides an
// existing Secret via secretKeyRef when notify.existingSecret is set.
func TestNotifySlackWebhookExistingSecret(t *testing.T) {
	out := renderChart(t, "--set", "notify.existingSecret=slack-hook")
	for _, want := range []string{
		"name: SESSION_NOTIFY_SLACK_WEBHOOK_URL",
		"secretKeyRef:",
		"name: slack-hook",
		"key: webhook-url",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("notify existingSecret render missing %q, got:\n%s", want, out)
		}
	}
}

// TestNotifySlackWebhookInlineURLFallback proves the inline
// notify.slackWebhookUrl renders as a plain env value, and loses to
// existingSecret when both are set (the URL is a secret).
func TestNotifySlackWebhookInlineURLFallback(t *testing.T) {
	out := renderChart(t, "--set", "notify.slackWebhookUrl=https://hooks.example/x")
	for _, want := range []string{
		"name: SESSION_NOTIFY_SLACK_WEBHOOK_URL",
		`value: "https://hooks.example/x"`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("notify inline URL render missing %q, got:\n%s", want, out)
		}
	}
	out = renderChart(t,
		"--set", "notify.slackWebhookUrl=https://hooks.example/x",
		"--set", "notify.existingSecret=slack-hook",
	)
	if strings.Contains(out, "hooks.example") {
		t.Errorf("inline URL must not render when existingSecret is set, got:\n%s", out)
	}
	if !strings.Contains(out, "name: slack-hook") {
		t.Errorf("existingSecret should win when both set, got:\n%s", out)
	}
}

// TestNotifyFilters pins issue #544: SESSION_NOTIFY_FILTERS renders as a plain
// env only when notify.filters is set — on the main Deployment for role=all,
// on the ingestor Deployment (the single writer) in the split topology, and
// never on web replicas. Unset keeps the binary's built-in default allowlist.
func TestNotifyFilters(t *testing.T) {
	// Default render: no SESSION_NOTIFY_FILTERS (built-in default preserved).
	out := renderChart(t)
	if strings.Contains(out, "SESSION_NOTIFY_FILTERS") {
		t.Errorf("default render must not contain SESSION_NOTIFY_FILTERS, got:\n%s", out)
	}

	// role=all (ingestor disabled): the allowlist lands on the main Deployment.
	out = renderChart(t, "--set", "notify.filters=needs-attention")
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	if !strings.Contains(hub, "name: SESSION_NOTIFY_FILTERS") || !strings.Contains(hub, `value: "needs-attention"`) {
		t.Errorf("role=all Deployment missing SESSION_NOTIFY_FILTERS, got:\n%s", hub)
	}

	// Split topology: the allowlist moves to the ingestor Deployment only.
	out = renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://hub@db:5432/sessions?sslmode=disable",
		"--set", "hub.ingestor.enabled=true",
		"--set", "notify.filters=needs-attention",
	)
	hub = ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")
	if !strings.Contains(ing, "name: SESSION_NOTIFY_FILTERS") || !strings.Contains(ing, `value: "needs-attention"`) {
		t.Errorf("ingestor Deployment missing SESSION_NOTIFY_FILTERS, got:\n%s", ing)
	}
	if strings.Contains(hub, "SESSION_NOTIFY_FILTERS") {
		t.Errorf("web replica must not carry SESSION_NOTIFY_FILTERS (the ingestor runs the notifier), got:\n%s", hub)
	}
}

// TestSlackBotTokenSplitPlacement pins issue #534: in the split topology the
// Bot Token / App Token / channel / allowlist / webInternalUrl wiring lands on
// the ingestor Deployment only — the web replica runs no notifier and no
// command listener — while the shared dispatch bearer renders on both tiers,
// and the webhook fallback keeps rendering untouched.
func TestSlackBotTokenSplitPlacement(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://hub@db:5432/sessions?sslmode=disable",
		"--set", "hub.ingestor.enabled=true",
		"--set", "notify.slackWebhookUrl=https://hooks.example/x",
		"--set", "notify.slack.botTokenSecret=slack-bot",
		"--set", "notify.slack.channel=C123",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", `notify.slack.allowedUsers=U1\,U2`,
		"--set", "service.internalPort=8788",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "webInternalDispatchTokenSecret=dispatch-token",
	)
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")

	for _, want := range []string{
		"name: SESSION_NOTIFY_SLACK_BOT_TOKEN",
		"name: slack-bot",
		"key: bot-token",
		"name: SESSION_NOTIFY_SLACK_CHANNEL",
		`value: "C123"`,
		"name: SLACK_APP_TOKEN",
		"name: slack-app",
		"key: app-token",
		// Review #538: the listener's own channel binding (SLACK_CHANNEL)
		// rides alongside the App Token, defaulting to the notifier channel.
		"name: SLACK_CHANNEL",
		"name: SLACK_ALLOWED_USERS",
		`value: "U1,U2"`,
		"name: SESSION_HUB_WEB_INTERNAL_URL",
		`value: "http://session-hub-web:8788"`,
		// Review #538: the shared dispatch bearer renders on the ingestor.
		"name: SESSION_INTERNAL_DISPATCH_TOKEN",
		"name: dispatch-token",
		"key: token",
	} {
		if !strings.Contains(ing, want) {
			t.Errorf("ingestor Deployment missing %q, got:\n%s", want, ing)
		}
	}
	// The web replica carries none of the notifier/listener vars, but it does
	// carry its side of the shared dispatch bearer (the /internal/sessions
	// routes only serve when SESSION_INTERNAL_DISPATCH_TOKEN is set). The
	// legacy webhook notifier still belongs to the ingestor.
	if !strings.Contains(hub, "name: SESSION_INTERNAL_DISPATCH_TOKEN") || !strings.Contains(hub, "name: dispatch-token") {
		t.Errorf("web Deployment missing the shared dispatch bearer, got:\n%s", hub)
	}
	for _, banned := range []string{
		"SESSION_NOTIFY_SLACK_BOT_TOKEN",
		"SESSION_NOTIFY_SLACK_CHANNEL",
		"SLACK_APP_TOKEN",
		"name: SLACK_CHANNEL",
		"SLACK_ALLOWED_USERS",
		"SESSION_HUB_WEB_INTERNAL_URL",
		"SESSION_NOTIFY_SLACK_WEBHOOK_URL",
		"SESSION_NOTIFY_FILTERS",
	} {
		if strings.Contains(hub, banned) {
			t.Errorf("web Deployment must not carry %q (the ingestor owns it), got:\n%s", banned, hub)
		}
	}
	// Fallback unchanged: the webhook URL still renders on the ingestor when
	// the new values are also set.
	if !strings.Contains(ing, `value: "https://hooks.example/x"`) {
		t.Errorf("webhook fallback must still render on the ingestor, got:\n%s", ing)
	}

	// role=all (ingestor disabled): the wiring lands on the main Deployment.
	out = renderChart(t,
		"--set", "notify.slack.botTokenSecret=slack-bot",
		"--set", "notify.slack.channel=C123",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", "service.internalPort=8788",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "webInternalDispatchTokenSecret=dispatch-token",
	)
	hub = ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	for _, want := range []string{
		"name: SESSION_NOTIFY_SLACK_BOT_TOKEN",
		"name: SESSION_NOTIFY_SLACK_CHANNEL",
		"name: SLACK_APP_TOKEN",
		"name: SLACK_CHANNEL",
		"name: SLACK_ALLOWED_USERS",
		"name: SESSION_INTERNAL_DISPATCH_TOKEN",
	} {
		if !strings.Contains(hub, want) {
			t.Errorf("role=all Deployment missing %q, got:\n%s", want, hub)
		}
	}
	// webInternalUrl is ingestor-only wiring; role=all dispatches in-process.
	if strings.Contains(out, "SESSION_HUB_WEB_INTERNAL_URL") {
		t.Errorf("webInternalUrl must not render without the ingestor, got:\n%s", out)
	}

	// Disabled by default: unset values render none of the new env vars.
	out = renderChart(t)
	for _, banned := range []string{
		"SESSION_NOTIFY_SLACK_BOT_TOKEN",
		"SESSION_NOTIFY_SLACK_CHANNEL",
		"SLACK_APP_TOKEN",
		"name: SLACK_CHANNEL",
		"SLACK_ALLOWED_USERS",
		"SESSION_HUB_WEB_INTERNAL_URL",
		"SESSION_INTERNAL_DISPATCH_TOKEN",
		"SESSION_NOTIFY_FILTERS",
	} {
		if strings.Contains(out, banned) {
			t.Errorf("default render must not contain %q, got:\n%s", banned, out)
		}
	}
}

// TestSlackListenerChannelBinding pins the #538 review fix: SLACK_CHANNEL
// (the Go --slack-channel binding) renders alongside SLACK_APP_TOKEN, defaults
// to notify.slack.channel, and notify.slack.listenerChannel overrides it.
func TestSlackListenerChannelBinding(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	base := []string{
		"--set", "notify.slack.channel=C123",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.allowedUsers=U1",
	}
	// Without listenerChannel, SLACK_CHANNEL falls back to the notify channel.
	cmdArgs := append([]string{"template", "k8s-agents", ".", "--namespace", "session-system"}, base...)
	out, err := exec.Command(helm, cmdArgs...).Output()
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "name: SLACK_CHANNEL") || !strings.Contains(string(out), `value: "C123"`) {
		t.Errorf("SLACK_CHANNEL should default to notify.slack.channel, got:\n%s", out)
	}
	// notify.slack.listenerChannel overrides the binding.
	cmdArgs = append(cmdArgs, "--set", "notify.slack.listenerChannel=C999")
	out, err = exec.Command(helm, cmdArgs...).Output()
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "name: SLACK_CHANNEL") || !strings.Contains(string(out), `value: "C999"`) {
		t.Errorf("listenerChannel should override SLACK_CHANNEL, got:\n%s", out)
	}
	// No App Token → no SLACK_CHANNEL (the binding is listener-only).
	out, err = exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "notify.slack.botTokenSecret=slack-bot",
		"--set", "notify.slack.channel=C123").Output()
	if err != nil {
		t.Fatalf("helm template: %v\n%s", err, out)
	}
	if strings.Contains(string(out), "name: SLACK_CHANNEL") {
		t.Errorf("SLACK_CHANNEL must not render without appTokenSecret, got:\n%s", out)
	}
}

// TestSlackGuardBotTokenRequiresChannel proves the render refuses
// notify.slack.botTokenSecret without notify.slack.channel instead of
// shipping a Bot Token notifier with no chat.postMessage target (issue #534).
func TestSlackGuardBotTokenRequiresChannel(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "notify.slack.botTokenSecret=slack-bot").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with botTokenSecret and no channel to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "notify.slack.botTokenSecret requires notify.slack.channel") {
		t.Errorf("expected bot-token/channel guard error, got:\n%s", out)
	}
}

// TestSlackGuardAppTokenRequiresAllowedUsers proves the render refuses
// notify.slack.appTokenSecret without notify.slack.allowedUsers: the Socket
// Mode listener is fail-closed and rejects every command without an allowlist
// (issue #534), so a half-configured listener must not ship.
func TestSlackGuardAppTokenRequiresAllowedUsers(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "notify.slack.appTokenSecret=slack-app").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with appTokenSecret and no allowedUsers to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "notify.slack.appTokenSecret requires notify.slack.allowedUsers") {
		t.Errorf("expected app-token/allowedUsers guard error, got:\n%s", out)
	}
}

// TestSlackGuardAppTokenRequiresChannel proves the render refuses
// notify.slack.appTokenSecret without a channel: the Go listener binds its
// channel to SLACK_CHANNEL and stays fully inert (no log, no error) without
// one, so the half-configured listener must not ship (#538 review fix).
func TestSlackGuardAppTokenRequiresChannel(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.allowedUsers=U1").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with appTokenSecret, allowedUsers and no channel to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "notify.slack.appTokenSecret requires notify.slack.channel") {
		t.Errorf("expected app-token/channel guard error, got:\n%s", out)
	}
	// listenerChannel alone satisfies the guard.
	out, err = exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", "notify.slack.listenerChannel=C999").CombinedOutput()
	if err != nil {
		t.Fatalf("listenerChannel alone should satisfy the appTokenSecret guard: %v\n%s", err, out)
	}
}

// TestNetworkPolicyWebInternalUrlAutoIncludesReleaseNamespace proves the
// ingestor→web dispatch path (webInternalUrl) is not silently dropped when
// networkPolicy.enabled=true: the web pods' internal-ingress rule auto-
// includes the release namespace, where the ingestor Deployment runs
// (#538 review fix, mirroring the sandboxNamespace auto-include).
func TestNetworkPolicyWebInternalUrlAutoIncludesReleaseNamespace(t *testing.T) {
	out := renderChart(t,
		"--set", "networkPolicy.enabled=true",
		"--set", "networkPolicy.publicIngressNamespaces={envoy-gateway-system}",
		"--set", "hub.ingestor.enabled=true",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://hub@db:5432/sessions?sslmode=disable",
		"--set", "service.internalPort=8788",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "webInternalDispatchTokenSecret=dispatch",
	)
	block := networkPolicyBlock(t, out)
	if !strings.Contains(block, "kubernetes.io/metadata.name: session-system") {
		t.Errorf("webInternalUrl should auto-include the release namespace in the internal rule, got:\n%s", block)
	}
	if !strings.Contains(block, "port: 8788") {
		t.Errorf("expected internal port 8788 in the NetworkPolicy, got:\n%s", block)
	}
	// Without webInternalUrl the release namespace must NOT be auto-included
	// (behavior stays untouched for installs that do not use the dispatch).
	out = renderChart(t,
		"--set", "networkPolicy.enabled=true",
		"--set", "hub.ingestor.enabled=true",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://hub@db:5432/sessions?sslmode=disable",
		"--set", "service.internalPort=8788",
	)
	block = networkPolicyBlock(t, out)
	if strings.Contains(block, "kubernetes.io/metadata.name: session-system") {
		t.Errorf("release namespace should not be auto-included without webInternalUrl, got:\n%s", block)
	}
}

// TestSlackGuardChannelRequiresTokenSecret proves the symmetric render guard:
// notify.slack.channel with neither botTokenSecret nor appTokenSecret ships a
// SESSION_NOTIFY_SLACK_CHANNEL no notifier can consume (the Go side rejects a
// channel without a bot token), so the render must fail like the sibling
// half-configuration guards (#538 review fix).
func TestSlackGuardChannelRequiresTokenSecret(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "notify.slack.channel=C123").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with channel and no token secret to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "notify.slack.channel requires notify.slack.botTokenSecret") {
		t.Errorf("expected channel/token-secret guard error, got:\n%s", out)
	}
	// botTokenSecret with the channel is the valid pairing (no guard).
	out, err = exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "notify.slack.botTokenSecret=slack-bot",
		"--set", "notify.slack.channel=C123").CombinedOutput()
	if err != nil {
		t.Fatalf("botTokenSecret + channel should render cleanly: %v\n%s", err, out)
	}
	// appTokenSecret + channel is also valid (the listener falls back to the
	// notify channel), even without a bot token.
	_, err = exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", "notify.slack.channel=C123").CombinedOutput()
	if err != nil {
		t.Fatalf("appTokenSecret + channel should render cleanly: %v", err)
	}
}

// TestWebInternalUrlGuardRequiresDispatchToken proves the render refuses
// webInternalUrl without webInternalDispatchTokenSecret: SESSION_HUB_WEB_INTERNAL_URL
// alone makes every ingestor→web dispatch fail (the DispatchClient bearer and
// the web tier's authorizeInternalDispatch must match), so the half wiring
// must not ship (#538 review fix).
func TestWebInternalUrlGuardRequiresDispatchToken(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "service.internalPort=8788",
		"--set", "webInternalUrl=http://session-hub-web:8788").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with webInternalUrl and no dispatch secret to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "webInternalUrl requires webInternalDispatchTokenSecret") {
		t.Errorf("expected webInternalUrl/dispatch-token guard error, got:\n%s", out)
	}
}

// TestWebInternalUrlGuardRequiresInternalPort proves the #538 re-review fix:
// webInternalUrl targets the web tier's *internal* listener, which only exists
// when service.internalPort is set — without it every ingestor dispatch fails
// (the public listener 404s /internal/*) and the NetworkPolicy internal-ingress
// auto-include would fall back to the public service port, so the render
// must fail like the sibling half-configuration guards.
func TestWebInternalUrlGuardRequiresInternalPort(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "service.internalPort=8788",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "webInternalDispatchTokenSecret=dispatch").CombinedOutput()
	if err != nil {
		t.Fatalf("webInternalUrl with internalPort + dispatch secret should render cleanly: %v\n%s", err, out)
	}
	out, err = exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "webInternalDispatchTokenSecret=dispatch").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with webInternalUrl and no internalPort to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "webInternalUrl requires service.internalPort") {
		t.Errorf("expected webInternalUrl/internalPort guard error, got:\n%s", out)
	}
}

// TestAuthzEnvDefaultsAbsent pins issue #585: with default values the render
// carries none of the repo-scope authorization env
// (SESSION_AUTH_REPO_SCOPE / SESSION_AUTH_ADMIN_USERS /
// SESSION_AUTH_REPO_CACHE_TTL / SLACK_USER_MAP / SLACK_REACTION_ACTIONS),
// so existing installs upgrade byte-identically.
func TestAuthzEnvDefaultsAbsent(t *testing.T) {
	out := renderChart(t)
	for _, banned := range []string{
		"SESSION_AUTH_REPO_SCOPE",
		"SESSION_AUTH_ADMIN_USERS",
		"SESSION_AUTH_REPO_CACHE_TTL",
		"SLACK_USER_MAP",
		"SLACK_REACTION_ACTIONS",
	} {
		if strings.Contains(out, banned) {
			t.Errorf("default render must not contain %q, got:\n%s", banned, out)
		}
	}
}

// TestAuthzEnvRepoScope proves the issue #585 wiring: auth.repoScope=true
// (with the required auth.mode=proxy-headers) renders SESSION_AUTH_REPO_SCOPE
// on the hub Deployment, auth.adminUsers joins to SESSION_AUTH_ADMIN_USERS,
// and notify.slack.userMap renders SLACK_USER_MAP alongside the listener env.
func TestAuthzEnvRepoScope(t *testing.T) {
	out := renderChart(t,
		"--set", "auth.mode=proxy-headers",
		"--set", "auth.repoScope=true",
		"--set", "wakeup.githubAppSecretName=gh-app",
		"--set", "sandbox.githubApp.appId=42",
		"--set", "sandbox.githubApp.installationId=7",
		"--set", `auth.adminUsers={alice,root}`,
		"--set", "auth.repoCacheTTL=10m",
		"--set", "notify.slack.botTokenSecret=slack-bot",
		"--set", "notify.slack.channel=C123",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", `notify.slack.userMap=U1:alice\,U2:bob`,
	)
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	for _, want := range []string{
		"name: SESSION_AUTH_REPO_SCOPE",
		"name: SESSION_AUTH_ADMIN_USERS",
		`value: "alice,root"`,
		"name: SESSION_AUTH_REPO_CACHE_TTL",
		`value: "10m"`,
		"name: SLACK_USER_MAP",
		`value: "U1:alice,U2:bob"`,
	} {
		if !strings.Contains(hub, want) {
			t.Errorf("hub Deployment missing %q, got:\n%s", want, hub)
		}
	}
	// SESSION_AUTH_REPO_SCOPE renders the literal "true" on the same env list.
	if !strings.Contains(hub, "name: SESSION_AUTH_REPO_SCOPE\n              value: \"true\"") {
		t.Errorf("SESSION_AUTH_REPO_SCOPE must render value \"true\", got:\n%s", hub)
	}
}

// TestAuthzEnvOptionalVarsOnlyWhenSet proves the issue #585 conditionals:
// adminUsers and repoCacheTTL render nothing when unset (even with repoScope
// on), and SLACK_USER_MAP renders only with notify.slack.userMap set.
func TestAuthzEnvOptionalVarsOnlyWhenSet(t *testing.T) {
	out := renderChart(t,
		"--set", "auth.mode=proxy-headers",
		"--set", "auth.repoScope=true",
		"--set", "wakeup.githubAppSecretName=gh-app",
		"--set", "sandbox.githubApp.appId=42",
		"--set", "sandbox.githubApp.installationId=7",
	)
	for _, banned := range []string{
		"SESSION_AUTH_ADMIN_USERS",
		"SESSION_AUTH_REPO_CACHE_TTL",
		"SLACK_USER_MAP",
		"SLACK_REACTION_ACTIONS",
	} {
		if strings.Contains(out, banned) {
			t.Errorf("unset optional values must not render %q, got:\n%s", banned, out)
		}
	}
	if !strings.Contains(out, "name: SESSION_AUTH_REPO_SCOPE") {
		t.Errorf("auth.repoScope=true must render SESSION_AUTH_REPO_SCOPE, got:\n%s", out)
	}
	// A listener without userMap stays untouched: SLACK_ALLOWED_USERS yes,
	// SLACK_USER_MAP no.
	out = renderChart(t,
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.channel=C123",
		"--set", "notify.slack.allowedUsers=U1",
	)
	if !strings.Contains(out, "name: SLACK_ALLOWED_USERS") || strings.Contains(out, "SLACK_USER_MAP") {
		t.Errorf("notify.slack.userMap unset must not render SLACK_USER_MAP, got:\n%s", out)
	}
	// #608 review nit: SLACK_USER_MAP is gated on appTokenSecret in both
	// deployments — without the app token no Socket Mode listener runs, and
	// the env would be dead weight on a listener-less pod.
	out = renderChart(t, "--set", "notify.slack.userMap=U1:alice")
	if strings.Contains(out, "SLACK_USER_MAP") {
		t.Errorf("notify.slack.userMap without appTokenSecret must not render SLACK_USER_MAP, got:\n%s", out)
	}
}

// TestSlackUserMapSplitPlacement pins the issue #585 role gating: in the split
// topology the Slack member-ID → GitHub-login map lands on the ingestor
// Deployment (where the Socket Mode listener runs, i.e. with appTokenSecret)
// and the web replica carries none of the listener wiring. Note (issue #627):
// with auth.repoScope the map feeds real per-user enforcement on the
// ingestor (it renders SESSION_AUTH_REPO_SCOPE + cache TTL there).
func TestSlackUserMapSplitPlacement(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://hub@db:5432/sessions?sslmode=disable",
		"--set", "hub.ingestor.enabled=true",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.channel=C123",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", "notify.slack.userMap=U1:alice",
		"--set", "service.internalPort=8788",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "webInternalDispatchTokenSecret=dispatch-token",
	)
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	if !strings.Contains(ing, "name: SLACK_USER_MAP") || !strings.Contains(ing, `value: "U1:alice"`) {
		t.Errorf("ingestor Deployment missing SLACK_USER_MAP (the listener runs there), got:\n%s", ing)
	}
	if strings.Contains(hub, "SLACK_USER_MAP") {
		t.Errorf("web replica must not carry SLACK_USER_MAP (no listener), got:\n%s", hub)
	}
}

// TestSlackReactionActions pins the issue #657 pass-through:
// notify.slack.reactionActions renders SLACK_REACTION_ACTIONS only alongside
// appTokenSecret (the Socket Mode listener's env, matching the userMap
// gating from the #608 review), with the value quoted verbatim.
func TestSlackReactionActions(t *testing.T) {
	// Without appTokenSecret no listener runs, so the env is dead weight
	// and must not render (dead-weight guard, matching userMap gating).
	out := renderChart(t, "--set", "notify.slack.reactionActions=+1=create-issue")
	if strings.Contains(out, "SLACK_REACTION_ACTIONS") {
		t.Errorf("notify.slack.reactionActions without appTokenSecret must not render SLACK_REACTION_ACTIONS, got:\n%s", out)
	}
	// With appTokenSecret set it renders on the main Deployment.
	out = renderChart(t,
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.channel=C123",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", `notify.slack.reactionActions=+1=create-issue\,x=request-feedback`,
	)
	if !strings.Contains(out, "name: SLACK_REACTION_ACTIONS") ||
		!strings.Contains(out, `value: "+1=create-issue,x=request-feedback"`) {
		t.Errorf("appTokenSecret + reactionActions must render quoted SLACK_REACTION_ACTIONS, got:\n%s", out)
	}
}

// TestSlackReactionActionsSplitPlacement pins the issue #657 role gating:
// like SLACK_USER_MAP, SLACK_REACTION_ACTIONS lands on the ingestor
// Deployment (where the Socket Mode listener runs in the split topology)
// and the web replica carries none of the listener wiring.
func TestSlackReactionActionsSplitPlacement(t *testing.T) {
	out := renderChart(t,
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://hub@db:5432/sessions?sslmode=disable",
		"--set", "hub.ingestor.enabled=true",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.channel=C123",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", "notify.slack.reactionActions=+1=create-issue",
		"--set", "service.internalPort=8788",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "webInternalDispatchTokenSecret=dispatch-token",
	)
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	if !strings.Contains(ing, "name: SLACK_REACTION_ACTIONS") || !strings.Contains(ing, `value: "+1=create-issue"`) {
		t.Errorf("ingestor Deployment missing SLACK_REACTION_ACTIONS (the listener runs there), got:\n%s", ing)
	}
	if strings.Contains(hub, "SLACK_REACTION_ACTIONS") {
		t.Errorf("web replica must not carry SLACK_REACTION_ACTIONS (no listener), got:\n%s", hub)
	}
}

// TestRepoScopeRequiresProxyHeaders proves the issue #585 render-time guard:
// auth.repoScope=true with auth.mode=none (the default) fails the render with
// a clear error instead of shipping a pod the Go hub would refuse to start.
func TestRepoScopeRequiresProxyHeaders(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "auth.repoScope=true").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with auth.repoScope=true and auth.mode=none to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "auth.repoScope=true requires auth.mode=proxy-headers") {
		t.Errorf("expected the repoScope/proxy-headers guard error, got:\n%s", out)
	}
}

// TestRepoScopeSupportedWithIngestor proves the issue #627 change: repo scope
// on the split topology renders (the former #608 refusal is gone) and the
// ingestor Deployment — where the Socket Mode listener runs — carries
// SESSION_AUTH_REPO_SCOPE and, when set, SESSION_AUTH_REPO_CACHE_TTL.
func TestRepoScopeSupportedWithIngestor(t *testing.T) {
	out := renderChart(t,
		"--set", "auth.mode=proxy-headers",
		"--set", "auth.repoScope=true",
		"--set", "auth.repoCacheTTL=10m",
		"--set", "hub.ingestor.enabled=true",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://x",
		"--set", "wakeup.githubAppSecretName=gh-app",
		"--set", "sandbox.githubApp.appId=42",
		"--set", "sandbox.githubApp.installationId=7",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "service.internalPort=8788",
		"--set", "webInternalDispatchTokenSecret=dispatch",
	)
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")
	for _, want := range []string{
		"name: SESSION_AUTH_REPO_SCOPE",
		"name: SESSION_AUTH_REPO_CACHE_TTL",
		`value: "10m"`,
	} {
		if !strings.Contains(ing, want) {
			t.Errorf("ingestor Deployment missing %q, got:\n%s", want, ing)
		}
	}
	if !strings.Contains(ing, "name: SESSION_AUTH_REPO_SCOPE\n              value: \"true\"") {
		t.Errorf("ingestor SESSION_AUTH_REPO_SCOPE must render value \"true\", got:\n%s", ing)
	}
	// SESSION_AUTH_ADMIN_USERS is deliberately not wired on the ingestor
	// (admin gating applies to browser/cluster-wide surfaces only).
	if strings.Contains(ing, "SESSION_AUTH_ADMIN_USERS") {
		t.Errorf("ingestor Deployment must not carry SESSION_AUTH_ADMIN_USERS, got:\n%s", ing)
	}
	// Without wakeup.githubAppSecretName the split-topology render still fails
	// (the token-provider guard is topology-agnostic).
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out2, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "auth.mode=proxy-headers",
		"--set", "auth.repoScope=true",
		"--set", "hub.ingestor.enabled=true",
		"--set", "postgres.enabled=true",
		"--set", "postgres.url=postgres://x",
		"--set", "webInternalUrl=http://session-hub-web:8788",
		"--set", "service.internalPort=8788",
		"--set", "webInternalDispatchTokenSecret=dispatch").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with auth.repoScope=true and no wakeup.githubAppSecretName to fail, got:\n%s", out2)
	}
	if !strings.Contains(string(out2), "auth.repoScope=true requires wakeup.githubAppSecretName") {
		t.Errorf("expected the repoScope/githubAppSecretName guard error, got:\n%s", out2)
	}
}

// TestRepoScopeRequiresGithubAppSecret proves the #608 review guard: the Go
// hub refuses to boot --auth-repo-scope=true without the GitHub App
// installation token provider, which this chart only wires from
// wakeup.githubAppSecretName — so the render must fail that combination too
// instead of shipping a crash-looping pod (sibling of the autoRerun.kinds
// githubAppSecretName guard).
func TestRepoScopeRequiresGithubAppSecret(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	out, err := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"--set", "auth.mode=proxy-headers",
		"--set", "auth.repoScope=true").CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with auth.repoScope=true and no wakeup.githubAppSecretName to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "auth.repoScope=true requires wakeup.githubAppSecretName") {
		t.Errorf("expected the repoScope/githubAppSecretName guard error, got:\n%s", out)
	}
	// With the App secret wired, the same render succeeds.
	ok := renderChart(t,
		"--set", "auth.mode=proxy-headers",
		"--set", "auth.repoScope=true",
		"--set", "wakeup.githubAppSecretName=gh-app",
		"--set", "sandbox.githubApp.appId=42",
		"--set", "sandbox.githubApp.installationId=7",
	)
	if !strings.Contains(ok, "name: SESSION_AUTH_REPO_SCOPE") {
		t.Errorf("repoScope render with githubAppSecretName must carry SESSION_AUTH_REPO_SCOPE, got:\n%s", ok)
	}
}

// TestRepoScopeSlackListenerRequiresUserMap proves the #608 re-review guard:
// a single-process repoScope deployment with the Socket Mode listener
// (notify.slack.appTokenSecret) but no notify.slack.userMap would render
// cleanly yet have the hub deny every inbound Slack command (the repo-scope
// authorizer needs a GitHub-login mapping per sender; it only logs a startup
// WARNING). The render must fail that combination instead.
func TestRepoScopeSlackListenerRequiresUserMap(t *testing.T) {
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	base := []string{
		"--set", "auth.mode=proxy-headers",
		"--set", "auth.repoScope=true",
		"--set", "wakeup.githubAppSecretName=gh-app",
		"--set", "sandbox.githubApp.appId=42",
		"--set", "sandbox.githubApp.installationId=7",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", "notify.slack.channel=C1",
	}
	out, err := exec.Command(helm, append([]string{"template", "k8s-agents", ".", "--namespace", "session-system"}, base...)...).CombinedOutput()
	if err == nil {
		t.Fatalf("expected render with auth.repoScope=true and a Socket Mode listener without notify.slack.userMap to fail, got:\n%s", out)
	}
	if !strings.Contains(string(out), "notify.slack.appTokenSecret requires notify.slack.userMap") {
		t.Errorf("expected the repoScope/Slack listener userMap guard error, got:\n%s", out)
	}
	// With userMap set, the same render succeeds and carries SLACK_USER_MAP.
	ok := renderChart(t, append(base, "--set", "notify.slack.userMap=U1:alice")...)
	if !strings.Contains(ok, "name: SESSION_AUTH_REPO_SCOPE") || !strings.Contains(ok, "name: SLACK_USER_MAP") {
		t.Errorf("repoScope + listener + userMap render must carry SESSION_AUTH_REPO_SCOPE and SLACK_USER_MAP, got:\n%s", ok)
	}
	// repoScope off keeps the listener working without a userMap (no regression).
	off := renderChart(t,
		"--set", "auth.mode=proxy-headers",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.allowedUsers=U1",
		"--set", "notify.slack.channel=C1",
	)
	if strings.Contains(off, "name: SLACK_USER_MAP") {
		t.Errorf("listener without userMap and repoScope off must render without SLACK_USER_MAP, got:\n%s", off)
	}
}

// TestUsersListSatisfiesSlackListenerGuards proves the #852 review fix: the
// two pre-existing fail-closed Socket Mode listener guards (appTokenSecret
// requires an allowlist; repoScope requires a GitHub-login mapping) consult
// the resolved users: union, so a users:-only onboarding renders instead of
// hard-failing — while the guards still fail closed when both surfaces are
// empty.
func TestUsersListSatisfiesSlackListenerGuards(t *testing.T) {
	// Guard 1: users-only allowlist feeds SLACK_ALLOWED_USERS, so the
	// appTokenSecret/allowedUsers guard must pass without the flat field.
	out := renderChartValues(t, `
auth:
  mode: proxy-headers
users:
  - github: alice
    slack: U0123ABC
notify:
  slack:
    appTokenSecret: slack-app
    channel: C123
`)
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	if !strings.Contains(hub, "name: SLACK_ALLOWED_USERS") || !strings.Contains(hub, `value: "U0123ABC"`) {
		t.Errorf("users-only listener render must carry SLACK_ALLOWED_USERS=U0123ABC, got:\n%s", hub)
	}

	// Guard 2: users-only userMap satisfies the repoScope guard; SLACK_USER_MAP
	// must render the users[].slack→users[].github pair.
	scoped := renderChartValues(t, `
auth:
  mode: proxy-headers
  repoScope: true
wakeup:
  githubAppSecretName: gh-app
sandbox:
  githubApp:
    appId: 42
    installationId: 7
users:
  - github: alice
    slack: U0123ABC
notify:
  slack:
    appTokenSecret: slack-app
    channel: C123
    allowedUsers: U1
`)
	if !strings.Contains(scoped, "name: SESSION_AUTH_REPO_SCOPE") || !strings.Contains(scoped, `value: "U0123ABC:alice"`) {
		t.Errorf("users-only repoScope listener render must carry SESSION_AUTH_REPO_SCOPE and SLACK_USER_MAP=U0123ABC:alice, got:\n%s", scoped)
	}

	// Both surfaces empty still fails closed on each guard.
	expectChartRenderFail(t, `
auth:
  mode: proxy-headers
notify:
  slack:
    appTokenSecret: slack-app
    channel: C123
`, "notify.slack.appTokenSecret requires notify.slack.allowedUsers")
	expectChartRenderFail(t, `
auth:
  mode: proxy-headers
  repoScope: true
wakeup:
  githubAppSecretName: gh-app
notify:
  slack:
    appTokenSecret: slack-app
    channel: C123
    allowedUsers: U1
`, "notify.slack.appTokenSecret requires notify.slack.userMap")
}

// TestNotifyFiltersCommentTokens pins issue #847: the notify.filters comment in
// values.yaml must enumerate the full notify.DefaultFilterTokens set. Operators
// pinning an explicit allowlist copy this list, so a stale comment silently
// opts them out of newer event classes (wave_wrapup, release_created, ...).
func TestNotifyFiltersCommentTokens(t *testing.T) {
	data, err := os.ReadFile("values.yaml")
	if err != nil {
		t.Fatalf("read values.yaml: %v", err)
	}
	content := string(data)
	start := strings.Index(content, "# Recognized tokens:")
	if start == -1 {
		t.Fatalf("values.yaml missing the \"# Recognized tokens:\" comment")
	}
	// Scan to the end of the comment run for drift: every token must appear
	// inside the comment block following "Recognized tokens:".
	var block strings.Builder
	for _, line := range strings.Split(content[start:], "\n") {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "#") {
			break
		}
		block.WriteString(strings.ToLower(line))
		block.WriteString(" ")
	}
	comment := block.String()
	for _, tok := range notify.DefaultFilterTokens {
		if !strings.Contains(comment, tok) {
			t.Errorf("values.yaml notify.filters comment is stale: missing token %q "+
				"(mirror notify.DefaultFilterTokens / docs/OPERATIONS.md), comment:\n%s", tok, comment)
		}
	}
	if !strings.Contains(comment, "docs/operations.md") {
		t.Errorf("values.yaml notify.filters comment should point at docs/OPERATIONS.md "+
			"as the authoritative token list, comment:\n%s", comment)
	}
}

// renderChartValues renders the chart via `helm template` with an inline
// extra values file (so list-of-maps values like the issue #852 users:
// surface stay readable), plus any extra helm args. Skips without helm.
func renderChartValues(t *testing.T, extraValues string, extraArgs ...string) string {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	path := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(path, []byte(extraValues), 0o600); err != nil {
		t.Fatalf("write values file: %v", err)
	}
	args := append([]string{"-f", path}, extraArgs...)
	return renderChartWithArgs(t, helm, args...)
}

// expectChartRenderFail renders with the inline values file and requires the
// render to fail with a message containing want.
func expectChartRenderFail(t *testing.T, extraValues string, want string) {
	t.Helper()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm not found on PATH; skipping chart render test")
	}
	path := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(path, []byte(extraValues), 0o600); err != nil {
		t.Fatalf("write values file: %v", err)
	}
	cmd := exec.Command(helm, "template", "k8s-agents", ".", "--namespace", "session-system",
		"-f", path)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected render to fail (want %q), got:\n%s", want, out)
	}
	if !strings.Contains(string(out), want) {
		t.Errorf("expected render error containing %q, got:\n%s", want, out)
	}
}

func renderChartWithArgs(t *testing.T, helm string, args ...string) string {
	t.Helper()
	cmd := exec.Command(helm, append([]string{
		"template", "k8s-agents", ".", "--namespace", "session-system",
	}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	return string(out)
}

// TestUsersListEmptyDefaultUnchanged pins the issue #852 backwards
// compatibility: the default (empty users:) render carries none of the
// derived auth/Slack env, and an explicitly empty users: list with flat
// fields set renders exactly what the flat fields alone produce today.
func TestUsersListEmptyDefaultUnchanged(t *testing.T) {
	out := renderChart(t)
	for _, banned := range []string{
		"SESSION_AUTH_ALLOWED_USERS",
		"SESSION_AUTH_ADMIN_USERS",
		"SLACK_ALLOWED_USERS",
		"SLACK_USER_MAP",
	} {
		if strings.Contains(out, banned) {
			t.Errorf("default render must not contain %q, got:\n%s", banned, out)
		}
	}
	// An explicitly empty users: list must not disturb the flat renders.
	values := "users: []\n"
	base := renderChartValues(t, values,
		"--set", "auth.mode=proxy-headers",
		"--set", "auth.allowedUsers={alice,root}",
		"--set", "auth.adminUsers={root}",
		"--set", "notify.slack.appTokenSecret=slack-app",
		"--set", "notify.slack.channel=C123",
		"--set", `notify.slack.allowedUsers=U1\,U2`,
		"--set", `notify.slack.userMap=U1:alice\,U2:bob`,
	)
	for _, want := range []string{
		`value: "alice,root"`,
		`value: "U1,U2"`,
		`value: "U1:alice,U2:bob"`,
	} {
		if !strings.Contains(base, want) {
			t.Errorf("empty users: render missing flat-field value %q, got:\n%s", want, base)
		}
	}
}

// TestUsersListOnlyRender proves the unified users: list alone feeds all four
// derived env renders on the single-process Deployment:
// SESSION_AUTH_ALLOWED_USERS (users[].github), SESSION_AUTH_ADMIN_USERS
// (users[] with admin: true), SLACK_ALLOWED_USERS (users[].slack), and
// SLACK_USER_MAP (users[].slack→users[].github pairs).
func TestUsersListOnlyRender(t *testing.T) {
	out := renderChartValues(t, `
auth:
  mode: proxy-headers
users:
  - github: alice
    slack: U0123ABC
  - github: bob
    slack: U0456DEF
    admin: true
notify:
  slack:
    appTokenSecret: slack-app
    channel: C123
    allowedUsers: U1
`)
	hub := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	for _, want := range []string{
		"name: SESSION_AUTH_ALLOWED_USERS",
		`value: "alice,bob"`,
		"name: SESSION_AUTH_ADMIN_USERS",
		`value: "bob"`,
		"name: SLACK_ALLOWED_USERS",
		`value: "U1,U0123ABC,U0456DEF"`,
		"name: SLACK_USER_MAP",
		`value: "U0123ABC:alice,U0456DEF:bob"`,
	} {
		if !strings.Contains(hub, want) {
			t.Errorf("hub Deployment missing %q, got:\n%s", want, hub)
		}
	}
}

// TestUsersListMergeWithFlatFields proves the issue #852 merge on the split
// topology: users[] unions with the flat fields into the four derived envs,
// identical duplicate SLACK_USER_MAP pairs dedupe, and every existing render
// gate/placement stays put — SESSION_AUTH_* only on the web Deployment,
// SLACK_* only on the ingestor Deployment (where the listener runs), and
// SESSION_AUTH_ADMIN_USERS never on the ingestor.
func TestUsersListMergeWithFlatFields(t *testing.T) {
	out := renderChartValues(t, `
postgres:
  enabled: true
  url: postgres://hub@db:5432/sessions?sslmode=disable
hub:
  ingestor:
    enabled: true
service:
  internalPort: 8788
webInternalUrl: http://session-hub-web:8788
webInternalDispatchTokenSecret: dispatch-token
auth:
  mode: proxy-headers
  allowedUsers: [carol]
  adminUsers: [root]
notify:
  slack:
    appTokenSecret: slack-app
    channel: C123
    allowedUsers: U9,U1
    userMap: U1:alice,U9:root
users:
  - github: alice
    slack: U1
  - github: bob
    slack: U0456DEF
    admin: true
`)
	web := ingestorDoc(t, out, "Deployment", "name: session-hub\n")
	ing := ingestorDoc(t, out, "Deployment", "name: session-hub-ingestor\n")
	// Web Deployment: unioned GitHub allowlist + admin list.
	for _, want := range []string{
		"name: SESSION_AUTH_ALLOWED_USERS",
		`value: "carol,alice,bob"`,
		"name: SESSION_AUTH_ADMIN_USERS",
		`value: "root,bob"`,
	} {
		if !strings.Contains(web, want) {
			t.Errorf("web Deployment missing %q, got:\n%s", want, web)
		}
	}
	if strings.Contains(web, "SLACK_USER_MAP") || strings.Contains(web, "SLACK_ALLOWED_USERS") {
		t.Errorf("web replica must not carry SLACK_* listener env, got:\n%s", web)
	}
	// Ingestor Deployment: unioned Slack surfaces, identical pair U1:alice
	// deduped, and SESSION_AUTH_ADMIN_USERS still deliberately unwired here.
	for _, want := range []string{
		"name: SLACK_ALLOWED_USERS",
		`value: "U9,U1,U0456DEF"`,
		"name: SLACK_USER_MAP",
		`value: "U1:alice,U9:root,U0456DEF:bob"`,
	} {
		if !strings.Contains(ing, want) {
			t.Errorf("ingestor Deployment missing %q, got:\n%s", want, ing)
		}
	}
	if strings.Contains(ing, "SESSION_AUTH_ADMIN_USERS") {
		t.Errorf("ingestor Deployment must not carry SESSION_AUTH_ADMIN_USERS, got:\n%s", ing)
	}
}

// TestUsersListRenderGuards pins the issue #852 render-time validation: each
// malformed entry or ambiguous overlap fails `helm template` with a message
// naming the offending users[N] index and the fix.
func TestUsersListRenderGuards(t *testing.T) {
	cases := []struct{ name, values, want string }{
		{"nonMapEntry", "users:\n  - alice\n", "users[0]: each entry must be a map"},
		{"missingGithub", "users:\n  - slack: U1\n", "users[0]: `github` is required"},
		{"emptyGithub", "users:\n  - github: \"\"\n", "users[0]: `github` is required"},
		{"emptySlack", "users:\n  - github: a\n    slack: \"\"\n", "users[0]: `slack` must be a non-empty"},
		{"nonStringSlack", "users:\n  - github: a\n    slack: 5\n", "users[0]: `slack` must be a non-empty"},
		{"nonBoolAdmin", "users:\n  - github: a\n    admin: \"true\"\n", "users[0]: `admin` must be a boolean"},
		{"duplicateLogins", "users:\n  - github: a\n  - github: a\n", "users[1]: GitHub login \"a\" appears more than once in users:"},
		{"overlapFlatAllowed", "auth:\n  allowedUsers: [alice]\nusers:\n  - github: alice\n", "users[0]: GitHub login \"alice\" is already listed in auth.allowedUsers"},
		{"adminOverlapFlat", "auth:\n  adminUsers: [bob]\nusers:\n  - github: bob\n    admin: true\n", "users[0]: GitHub login \"bob\" is admin:true in users: and also listed in auth.adminUsers"},
		{"adminDisagreesFlat", "auth:\n  adminUsers: [bob]\nusers:\n  - github: bob\n", "users[0]: GitHub login \"bob\" is listed in auth.adminUsers but not flagged admin:true"},
		{"slackIdTwoLogins", "users:\n  - github: a\n    slack: U1\n  - github: b\n    slack: U1\n", "users[1]: Slack member ID \"U1\" is mapped to two different GitHub logins"},
		{"slackIdConflictsUserMap", "notify:\n  slack:\n    userMap: U1:eve\nusers:\n  - github: alice\n    slack: U1\n", "users[0]: Slack member ID \"U1\" is mapped to GitHub login \"eve\" by notify.slack.userMap"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectChartRenderFail(t, tc.values, tc.want)
		})
	}
}

// TestOauth2ProxyDisabledByDefault pins the issue #853 opt-in guarantee:
// with oauth2Proxy.enabled unset (default), the render carries no
// oauth2-proxy Deployment/Service at all and the hub NetworkPolicy gains no
// oauth2-proxy ingress rule — byte-identical to the pre-#853 chart.
func TestOauth2ProxyDisabledByDefault(t *testing.T) {
	out := renderChart(t)
	if strings.Contains(out, "oauth2-proxy") {
		t.Errorf("default render must not mention oauth2-proxy, got:\n%s", out)
	}
	np := networkPolicyBlock(t, renderChart(t, "--set", "networkPolicy.enabled=true"))
	if strings.Contains(np, "component: oauth2-proxy") {
		t.Errorf("hub NetworkPolicy must not admit oauth2-proxy pods when the component is disabled, got:\n%s", np)
	}
	// Explicitly disabling must be identical to leaving it unset.
	off := renderChartValues(t, "oauth2Proxy:\n  enabled: false\n")
	if strings.Contains(off, "oauth2-proxy") {
		t.Errorf("oauth2Proxy.enabled=false render must not mention oauth2-proxy, got:\n%s", off)
	}
}

// TestOauth2ProxyEnabledTopology proves the opt-in render: the bundled
// oauth2-proxy Deployment + ClusterIP Service carry the expected args, the
// credentials wire exclusively through secretKeyRef env (never inline), and
// with networkPolicy.enabled=true the hub NetworkPolicy gains one
// podSelector-scoped ingress rule for the oauth2-proxy pods on service.port.
func TestOauth2ProxyEnabledTopology(t *testing.T) {
	out := renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: oauth2-creds
  githubOrg: myorg
networkPolicy:
  enabled: true
`)
	dep := ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	_ = ingestorDoc(t, out, "Service", "name: session-hub-oauth2-proxy\n")

	// Dedicated identity: never the hub's selector labels.
	if strings.Contains(dep, "app.kubernetes.io/name: session-hub\n") {
		t.Errorf("oauth2-proxy must not reuse the hub name selector label, got:\n%s", dep)
	}
	for _, want := range []string{
		"app.kubernetes.io/component: oauth2-proxy",
		// Pinned image default (issue #861): v7.8.1.
		"oauth2-proxy:v7.8.1",
		"--provider=github",
		"--pass-user-headers=true",
		"--proxy-websockets=true",
		// oauth2-proxy binds loopback (127.0.0.1:4180) unless told otherwise:
		// pin the explicit bind so probes and the Service reach the listener.
		"--http-address=0.0.0.0:4180",
		"--email-domain=*",
		"--skip-auth-route=POST=^/webhooks/github$",
		"--github-org=myorg",
		"--upstream=http://session-hub:8787",
		// TLS/SSE hardening flags (issue #861) render unconditionally.
		"--reverse-proxy=true",
		"--pass-host-header=true",
		"--flush-interval=100ms",
		"--cookie-httponly=true",
		"--cookie-samesite=lax",
		"--skip-provider-button=true",
		"path: /ping",
		"readOnlyRootFilesystem: true",
		"runAsNonRoot: true",
		"type: RuntimeDefault",
		"- ALL",
	} {
		if !strings.Contains(dep, want) {
			t.Errorf("oauth2-proxy Deployment missing %q, got:\n%s", want, dep)
		}
	}
	// No publicUrl: neither the redirect URL nor --cookie-secure renders.
	if strings.Contains(dep, "--redirect-url") || strings.Contains(dep, "--cookie-secure=true") {
		t.Errorf("without publicUrl the render must carry no --redirect-url/--cookie-secure, got:\n%s", dep)
	}
	// Credentials only via secretKeyRef env from the existing Secret.
	for _, want := range []string{
		"name: OAUTH2_PROXY_CLIENT_ID",
		"name: OAUTH2_PROXY_CLIENT_SECRET",
		"name: OAUTH2_PROXY_COOKIE_SECRET",
		"name: oauth2-creds",
		"key: client-id",
		"key: client-secret",
		"key: cookie-secret",
	} {
		if !strings.Contains(dep, want) {
			t.Errorf("oauth2-proxy Deployment missing %q, got:\n%s", want, dep)
		}
	}
	if strings.Contains(dep, "--client-id=") || strings.Contains(dep, "--client-secret=") || strings.Contains(dep, "--cookie-secret=") {
		t.Errorf("oauth2-proxy credentials must never be inline args, got:\n%s", dep)
	}
	// --provider=github builds no OIDC verifier; an issuer URL would imply
	// a trust relationship GitHub does not have.
	if strings.Contains(dep, "--oidc-issuer-url") {
		t.Errorf("oauth2-proxy must not pass --oidc-issuer-url with --provider=github, got:\n%s", dep)
	}
	// NetworkPolicy: hub policy admits the oauth2-proxy pods (podSelector on
	// the component labels, same release namespace) on service.port.
	np := networkPolicyBlock(t, out)
	if !strings.Contains(np, "component: oauth2-proxy") {
		t.Errorf("hub NetworkPolicy must admit oauth2-proxy pods when networkPolicy.enabled + oauth2Proxy.enabled, got:\n%s", np)
	}
	if !strings.Contains(np, "podSelector:") {
		t.Errorf("oauth2-proxy ingress rule must be podSelector-based, got:\n%s", np)
	}
}

// TestOauth2ProxyResources pins the issue #860 right-sized defaults: the
// enabled render carries explicit requests/limits on the oauth2-proxy
// container (no BestEffort QoS, no GKE Autopilot 500m/2Gi platform-default
// charge profile), an operator override renders through verbatim, and
// oauth2Proxy.resources={} renders no resources block at all.
func TestOauth2ProxyResources(t *testing.T) {
	base := `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: oauth2-creds
  githubOrg: myorg
`
	out := renderChartValues(t, base)
	dep := ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	for _, want := range []string{
		"resources:",
		"requests:",
		"cpu: 100m",
		"memory: 128Mi",
		"limits:",
		"cpu: 250m",
		"memory: 256Mi",
	} {
		if !strings.Contains(dep, want) {
			t.Errorf("oauth2-proxy Deployment missing default resources %q, got:\n%s", want, dep)
		}
	}

	// Operator override renders through: the custom map fully replaces the
	// template defaults (defaults are hasKey-guarded, not coalesced).
	over := renderChartValues(t, base+`
  resources:
    requests:
      cpu: 50m
      memory: 64Mi
    limits:
      cpu: 125m
      memory: 96Mi
`)
	odep := ingestorDoc(t, over, "Deployment", "name: session-hub-oauth2-proxy\n")
	if !strings.Contains(odep, "cpu: 50m") || !strings.Contains(odep, "memory: 64Mi") ||
		!strings.Contains(odep, "cpu: 125m") || !strings.Contains(odep, "memory: 96Mi") {
		t.Errorf("oauth2-proxy resources override must render through, got:\n%s", odep)
	}
	for _, stale := range []string{"cpu: 100m", "memory: 128Mi", "cpu: 250m", "memory: 256Mi"} {
		if strings.Contains(odep, stale) {
			t.Errorf("oauth2-proxy resources override must replace defaults, but %q still rendered, got:\n%s", stale, odep)
		}
	}

	// {} renders no resources block: the template default is hasKey-guarded,
	// so an explicitly empty map means "opt out" (a values.yaml default map
	// would be deep-merged back in by Helm coalesce and could never be
	// removed).
	none := renderChartValues(t, base, "--set-json", "oauth2Proxy.resources={}")
	ndep := ingestorDoc(t, none, "Deployment", "name: session-hub-oauth2-proxy\n")
	if strings.Contains(ndep, "resources:") {
		t.Errorf("oauth2Proxy.resources={} must render no resources block, got:\n%s", ndep)
	}

	// Disabled default render stays byte-identical: the resources defaults
	// are scoped to the enabled block, so the disabled render gains nothing.
	disabled := renderChartValues(t, strings.Replace(base, "enabled: true", "enabled: false", 1))
	for _, leak := range []string{"oauth2-proxy", "cpu: 100m", "memory: 128Mi"} {
		if strings.Contains(disabled, leak) {
			t.Errorf("disabled default render must not carry %q, got:\n%s", leak, disabled)
		}
	}
}

// TestOauth2ProxyUserGateDerivation pins the fail-closed user gate:
// --github-org from oauth2Proxy.githubOrg, or a --github-user allowlist
// (one flag per login — oauth2-proxy matches logins literally) derived from
// users:[].github merged with auth.allowedUsers; a render with neither
// source fails.
func TestOauth2ProxyUserGateDerivation(t *testing.T) {
	// Org gate wins as the explicit source.
	out := renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: acme
users:
  - github: alice
`)
	if dep := ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n"); !strings.Contains(dep, "--github-org=acme") || strings.Contains(dep, "--github-user") {
		t.Errorf("expected --github-org=acme and no --github-user, got:\n%s", dep)
	}
	// No org: derive the --github-user allowlist from users: + auth.allowedUsers.
	out = renderChartValues(t, `
auth:
  mode: proxy-headers
  allowedUsers: [root]
oauth2Proxy:
  enabled: true
  existingSecret: creds
users:
  - github: alice
  - github: bob
`)
	dep := ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	for _, want := range []string{
		"- --github-user=root\n",
		"- --github-user=alice\n",
		"- --github-user=bob\n",
	} {
		if !strings.Contains(dep, want) {
			t.Errorf("expected %q (one --github-user flag per login), got:\n%s", want, dep)
		}
	}
	// The allowlist must not be rendered as a single regex alternation.
	if strings.Contains(dep, "--github-user=(") {
		t.Errorf("--github-user must be per-login flags, not an alternation regex, got:\n%s", dep)
	}
	// auth.allowedUsers alone is enough.
	out = renderChartValues(t, `
auth:
  mode: proxy-headers
  allowedUsers: [solo]
oauth2Proxy:
  enabled: true
  existingSecret: creds
`)
	dep = ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	if !strings.Contains(dep, "- --github-user=solo\n") {
		t.Errorf("expected --github-user=solo, got:\n%s", dep)
	}
	// Neither source: fail closed.
	expectChartRenderFail(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
`, "requires a user gate")
}

// TestOauth2ProxyRequiresProxyHeadersMode pins the issue #859 pairing guard:
// oauth2Proxy.enabled with the chart-default auth.mode=none is a half-wired
// posture (proxy injects identity the hub never reads), so the render fails
// with a message pointing at auth.mode=proxy-headers. With the mode set, the
// same values render cleanly.
func TestOauth2ProxyRequiresProxyHeadersMode(t *testing.T) {
	// Default auth.mode=none: fail with an actionable message.
	expectChartRenderFail(t, `
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: myorg
`, "auth.mode=proxy-headers")
	// The paired posture renders the bundled proxy.
	out := renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: myorg
`)
	if dep := ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n"); !strings.Contains(dep, "--github-org=myorg") {
		t.Errorf("oauth2Proxy.enabled + auth.mode=proxy-headers must render the proxy, got:\n%s", dep)
	}
}

// TestOauth2ProxyTlsSseFlags pins the issue #861 hardening wiring: with
// publicUrl set, the redirect URL follows the public origin (trailing
// slash trimmed) and --cookie-secure pairs with an https origin only;
// oauth2Proxy.extraArgs appends verbatim after the computed args.
func TestOauth2ProxyTlsSseFlags(t *testing.T) {
	// https publicUrl: redirect URL + Secure cookie.
	out := renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: acme
publicUrl: https://agents.example.com
`)
	dep := ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	for _, want := range []string{
		"--redirect-url=https://agents.example.com/oauth2/callback",
		"--cookie-secure=true",
	} {
		if !strings.Contains(dep, want) {
			t.Errorf("expected %q for https publicUrl, got:\n%s", want, dep)
		}
	}
	// Trailing slash trims cleanly: exactly one //oauth2/callback segment.
	out = renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: acme
publicUrl: https://agents.example.com/
`)
	dep = ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	if !strings.Contains(dep, "--redirect-url=https://agents.example.com/oauth2/callback\n") {
		t.Errorf("trailing-slash publicUrl must trim before /oauth2/callback, got:\n%s", dep)
	}
	if strings.Contains(dep, "//oauth2/callback") {
		t.Errorf("double slash leaked into --redirect-url, got:\n%s", dep)
	}
	// Uppercase scheme: the hub normalizes with url.Parse (lowercased
	// scheme), so the secure-cookie check must be case-insensitive; the
	// redirect-url keeps the operator's spelling.
	out = renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: acme
publicUrl: HTTPS://agents.example.com
`)
	dep = ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	if !strings.Contains(dep, "--redirect-url=HTTPS://agents.example.com/oauth2/callback") {
		t.Errorf("expected --redirect-url preserving original scheme casing, got:\n%s", dep)
	}
	if !strings.Contains(dep, "--cookie-secure=true") {
		t.Errorf("uppercase-scheme https publicUrl must still force --cookie-secure, got:\n%s", dep)
	}
	// http publicUrl: redirect URL follows the origin, but no --cookie-secure
	// (the Secure cookie would be dropped on http); proxy default stands.
	out = renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: acme
publicUrl: http://agents.example.local
`)
	dep = ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	if !strings.Contains(dep, "--redirect-url=http://agents.example.local/oauth2/callback") {
		t.Errorf("expected --redirect-url for http publicUrl, got:\n%s", dep)
	}
	if strings.Contains(dep, "--cookie-secure") {
		t.Errorf("http publicUrl must not force --cookie-secure, got:\n%s", dep)
	}
	// Empty publicUrl (default): neither flag (also covered by
	// TestOauth2ProxyEnabledTopology, pinned here explicitly).
	out = renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: acme
publicUrl: ""
`)
	dep = ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	if strings.Contains(dep, "--redirect-url") || strings.Contains(dep, "--cookie-secure") {
		t.Errorf("empty publicUrl must render neither --redirect-url nor --cookie-secure, got:\n%s", dep)
	}
	// extraArgs appends verbatim after the computed args.
	out = renderChartValues(t, `
auth:
  mode: proxy-headers
oauth2Proxy:
  enabled: true
  existingSecret: creds
  githubOrg: acme
  extraArgs:
    - --ssl-insecure=true
    - --banner=browser
`)
	dep = ingestorDoc(t, out, "Deployment", "name: session-hub-oauth2-proxy\n")
	for _, want := range []string{
		"- --ssl-insecure=true\n",
		"- --banner=browser\n",
	} {
		if !strings.Contains(dep, want) {
			t.Errorf("expected extraArgs entry %q appended verbatim, got:\n%s", want, dep)
		}
	}
	upIdx := strings.Index(dep, "--upstream=")
	skipIdx := strings.Index(dep, "--skip-provider-button=true")
	if upIdx < 0 || skipIdx < 0 || skipIdx < upIdx {
		t.Errorf("expected extra args after the computed args, got:\n%s", dep)
	}
}

// TestOauth2ProxyEnabledRequiresExistingSecret pins the render-time guard:
// enabling the component without the credentials Secret fails with a
// message naming oauth2Proxy.existingSecret.
func TestOauth2ProxyEnabledRequiresExistingSecret(t *testing.T) {
	expectChartRenderFail(t, `
oauth2Proxy:
  enabled: true
users:
  - github: alice
`, "oauth2Proxy.existingSecret")
}
