package hub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// ---------- Maintainer-approval fast path (issue #898, gar v0.15.0
// automergeOnMaintainerApproval) ----------

func boolPtrTest(v bool) *bool { return &v }

// maintainerPolicy builds the fast-path policy shape used by these tests:
// tight caps (the fast path must bypass them) plus a blocked glob.
func maintainerPolicy(t *testing.T) *AutomergePolicy {
	t.Helper()
	return &AutomergePolicy{
		MaxChangedFiles:               intPtrTest(10),
		MaxChangedLines:               intPtrTest(5000),
		BlockedPaths:                  []string{".github/**"},
		AutomergeOnMaintainerApproval: boolPtrTest(true),
	}
}

// maintainerPR is an open, mergeable, non-draft PR owned by "alice", over
// both policy caps and touching a blocked path, WITHOUT the opt-in label —
// every gate the fast path must bypass.
func maintainerPR() *PullInfo {
	return &PullInfo{
		Number: 52, Title: "Fast-path PR", State: "open",
		HTMLURL:      "https://github.com/o/r/pull/52",
		Author:       "alice",
		HeadSHA:      "sha-current",
		Mergeable:    boolPtrTest(true),
		ChangedFiles: 12, Additions: 6000, Deletions: 1,
	}
}

func maintainerReview(login, assoc, commitID, body string) PullReview {
	rv := PullReview{ID: 7, State: "APPROVED", CommitID: commitID, Body: body}
	rv.User.Login = login
	rv.AuthorAssociation = assoc
	return rv
}

func TestAutomergeVerdictMaintainerApprovalFastPath(t *testing.T) {
	t.Parallel()

	qualifying := maintainerReview("bob", "MEMBER", "sha-current", "lgtm")

	seedReviews := func(w *TaskWatcher, reviews ...PullReview) {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.reviewsData["o/r#52"] = reviews
	}

	// A PR record the verdict can evaluate with a nil file list: an open,
	// mergeable, non-draft PR (so the fast-path invariants hold) carrying no
	// policy block label. ChangedFiles=1 with a one-record file list keeps
	// the blocked-path check from failing closed on a truncated page; the
	// over-cap variants below override ChangedFiles (a cap gate needs no
	// file list).
	maintainerPRNoFiles := func(mutators ...func(*PullInfo)) *PullInfo {
		pr := &PullInfo{
			Number: 52, Title: "No-files PR", State: "open",
			HTMLURL:      "https://github.com/o/r/pull/52",
			Author:       "alice",
			HeadSHA:      "sha-current",
			Mergeable:    boolPtrTest(true),
			ChangedFiles: 1, Additions: 9, Deletions: 1,
		}
		for _, m := range mutators {
			m(pr)
		}
		return pr
	}

	tests := []struct {
		name    string
		pr      *PullInfo
		reviews []PullReview
		// wantFastPath: the qualifying review flipped the verdict to
		// "eligible" (fast path active), not the normal label/caps path.
		wantFastPath bool
	}{
		{
			name:         "qualifying approval bypasses label/caps/blocked-path gates",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{qualifying},
			wantFastPath: true,
		},
		{
			name:         "stale commit_id does not qualify",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{maintainerReview("bob", "MEMBER", "sha-old", "lgtm")},
			wantFastPath: false,
		},
		{
			name:         "CONTRIBUTOR does not qualify",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{maintainerReview("bob", "CONTRIBUTOR", "sha-current", "lgtm")},
			wantFastPath: false,
		},
		{
			name:         "NONE does not qualify",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{maintainerReview("bob", "NONE", "sha-current", "lgtm")},
			wantFastPath: false,
		},
		{
			name:         "empty association (legacy blob) does not qualify",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{maintainerReview("bob", "", "sha-current", "lgtm")},
			wantFastPath: false,
		},
		{
			name:         "bot reviewer rejected",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{maintainerReview("deploy[bot]", "MEMBER", "sha-current", "lgtm")},
			wantFastPath: false,
		},
		{
			name:         "merge-bot body prefix rejected",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{maintainerReview("bob", "MEMBER", "sha-current", "Approved by merge-bot: auto")},
			wantFastPath: false,
		},
		{
			name:         "author approving their own PR rejected",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{maintainerReview("alice", "MEMBER", "sha-current", "lgtm")},
			wantFastPath: false,
		},
		{
			name:         "missing PR author fails closed",
			pr:           maintainerPRNoFiles(func(p *PullInfo) { p.Author = "" }),
			reviews:      []PullReview{qualifying},
			wantFastPath: false,
		},
		{
			name: "non-approved review among many does not qualify",
			pr:   maintainerPRNoFiles(),
			reviews: []PullReview{
				func() PullReview {
					r := maintainerReview("bob", "MEMBER", "sha-current", "changes please")
					r.State = "COMMENTED"
					return r
				}(),
				maintainerReview("carol", "NONE", "sha-current", "x"),
			},
			wantFastPath: false,
		},
		{
			name:         "any qualifying review among many wins",
			pr:           maintainerPRNoFiles(),
			reviews:      []PullReview{maintainerReview("bob", "NONE", "sha-current", "x"), maintainerReview("carol", "OWNER", "sha-current", "lgtm")},
			wantFastPath: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, w, _ := newLifecycleEnv(t)
			seedVerdictCache(w, maintainerPolicy(t),
				[]PullFileDetail{{Filename: ".github/workflows/ci.yml", Additions: 6001}}, tc.pr)
			seedReviews(w, tc.reviews...)
			v, reason := w.automergeVerdict("o/r", 52)
			if tc.wantFastPath {
				// No opt-in label, over both caps, blocked-path hit: the
				// only way to "eligible" is the fast path.
				if v != "eligible" || reason != "" {
					t.Fatalf("verdict = (%q, %q), want (eligible, \"\") via fast path", v, reason)
				}
				return
			}
			// Not qualifying: the fast path must stay inert and the
			// verdict falls back to the normal gates (no opt-in label,
			// over both caps, blocked-path hit — the label leads the
			// ordered trail).
			if v != "blocked" || reason != "missing automerge label" {
				t.Fatalf("verdict = (%q, %q), want (blocked, missing automerge label) fallback", v, reason)
			}
		})
	}

	// OWNER/MEMBER/COLLABORATOR each qualify on their own.
	for _, assoc := range []string{"OWNER", "MEMBER", "COLLABORATOR"} {
		_, w, _ := newLifecycleEnv(t)
		seedVerdictCache(w, maintainerPolicy(t),
			[]PullFileDetail{{Filename: ".github/workflows/ci.yml", Additions: 6001}}, maintainerPRNoFiles())
		seedReviews(w, maintainerReview("bob", assoc, "sha-current", "lgtm"))
		if v, _ := w.automergeVerdict("o/r", 52); v != "eligible" {
			t.Fatalf("association %s: verdict = %q, want eligible", assoc, v)
		}
	}
}

func TestMaintainerApprovalFastPathInvariants(t *testing.T) {
	t.Parallel()

	rv := maintainerReview("bob", "MEMBER", "sha-current", "lgtm")

	// A policy block label blocks the verdict outright, even when the
	// maintainer approval would otherwise fast-path: gar refuses to merge,
	// so the hub verdict must not read "eligible".
	t.Run("block label blocks the verdict despite a qualifying approval", func(t *testing.T) {
		t.Parallel()
		_, w, _ := newLifecycleEnv(t)
		policy := maintainerPolicy(t)
		policy.BlockLabels = []string{"needs-human"}
		pr := maintainerPR()
		pr.Labels = []string{"NEEDS-HUMAN"}
		seedVerdictCache(w, policy,
			[]PullFileDetail{{Filename: ".github/workflows/ci.yml", Additions: 6001}}, pr)
		w.mu.Lock()
		w.reviewsData["o/r#52"] = []PullReview{rv}
		w.mu.Unlock()
		if v, reason := w.automergeVerdict("o/r", 52); v != "blocked" || reason != "block label: needs-human" {
			t.Fatalf("verdict = (%q, %q), want (blocked, block label: needs-human)", v, reason)
		}
	})

	tests := []struct {
		name    string
		policy  func(*AutomergePolicy)
		pr      func(*PullInfo)
		reviews []PullReview
		want    bool
	}{
		{
			name:    "all invariants hold",
			policy:  func(*AutomergePolicy) {},
			pr:      func(*PullInfo) {},
			reviews: []PullReview{rv},
			want:    true,
		},
		{
			name:    "policy key absent fails closed",
			policy:  func(p *AutomergePolicy) { p.AutomergeOnMaintainerApproval = nil },
			pr:      func(*PullInfo) {},
			reviews: []PullReview{rv},
		},
		{
			name:    "policy key false fails closed",
			policy:  func(p *AutomergePolicy) { p.AutomergeOnMaintainerApproval = boolPtrTest(false) },
			pr:      func(*PullInfo) {},
			reviews: []PullReview{rv},
		},
		{
			name:    "draft PR blocks the fast path",
			policy:  func(*AutomergePolicy) {},
			pr:      func(p *PullInfo) { p.Draft = true },
			reviews: []PullReview{rv},
		},
		{
			name:    "closed PR blocks the fast path",
			policy:  func(*AutomergePolicy) {},
			pr:      func(p *PullInfo) { p.State = "closed" },
			reviews: []PullReview{rv},
		},
		{
			name: "block label present blocks the fast path (case-insensitive)",
			policy: func(p *AutomergePolicy) {
				p.BlockLabels = []string{"needs-human"}
			},
			pr:      func(p *PullInfo) { p.Labels = []string{"Bug", "NEEDS-HUMAN"} },
			reviews: []PullReview{rv},
		},
		{
			name:    "unknown mergeability fails closed",
			policy:  func(*AutomergePolicy) {},
			pr:      func(p *PullInfo) { p.Mergeable = nil },
			reviews: []PullReview{rv},
		},
		{
			name:    "conflicted PR (mergeable=false) blocks the fast path",
			policy:  func(*AutomergePolicy) {},
			pr:      func(p *PullInfo) { p.Mergeable = boolPtrTest(false) },
			reviews: []PullReview{rv},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			policy := maintainerPolicy(t)
			tc.policy(policy)
			pr := maintainerPR()
			tc.pr(pr)
			if got := maintainerApprovalFastPathActive(policy, pr, tc.reviews); got != tc.want {
				t.Fatalf("maintainerApprovalFastPathActive = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestBoardPolicyMaintainerApprovedChip pins the BoardPolicy exposure: the
// chip is stamped on the card build path when the fast path is active, and
// the key stays out of the serialized shape otherwise.
func TestBoardPolicyMaintainerApprovedChip(t *testing.T) {
	t.Parallel()

	policy := maintainerPolicy(t)
	reviews := []PullReview{maintainerReview("bob", "MEMBER", "sha-current", "lgtm")}

	// The fast path is active: the eligible/maintainer-approval verdict is
	// stamped (the card's detail comparison stays nil — the fast path
	// bypasses the gates and, as before issue #967, no BoardPolicy detail is
	// exposed alongside it).
	cards := boardViewFromCards([]*taskCard{{
		repo:      "o/r",
		prNumber:  52,
		pr:        maintainerPR(),
		prFiles:   []PullFileDetail{{Filename: ".github/workflows/ci.yml", Additions: 6001}},
		prReviews: reviews,
		policy:    policy,
	}})
	if len(cards) != 1 {
		t.Fatalf("cards = %+v, want one card", cards)
	}
	// Issue #967: the fast-path pass now rides alongside the actuals-vs-
	// limits detail (the card exposes it), with the eligible verdict and
	// the maintainer-approval pass reason stamped on the card.
	if cards[0].Policy == nil {
		t.Fatal("Policy = nil, want the detail comparison alongside the fast path")
	}
	if cards[0].Policy.AutomergeState != "eligible" || cards[0].Policy.AutomergeFastPath != "maintainer-approval" {
		t.Fatalf("verdict stamp = (%q, %q), want (eligible, maintainer-approval)",
			cards[0].Policy.AutomergeState, cards[0].Policy.AutomergeFastPath)
	}
	if len(cards[0].Policy.AutomergeReasons) != 0 {
		t.Fatalf("AutomergeReasons = %v, want none on the fast-path pass", cards[0].Policy.AutomergeReasons)
	}

	// Inert fast path: the key is omitted so legacy consumers see no change.
	inactive := boardViewFromCards([]*taskCard{{
		repo:      "o/r",
		prNumber:  52,
		pr:        maintainerPR(),
		prFiles:   []PullFileDetail{{Filename: "a.go"}},
		prReviews: nil,
		policy:    policy,
	}})
	if len(inactive) != 1 || inactive[0].Policy == nil {
		t.Fatalf("inactive cards = %+v, want one card with a policy", inactive)
	}
	if inactive[0].Policy.MaintainerApproved {
		t.Fatal("Policy.MaintainerApproved = true without a qualifying review")
	}
	b, err := json.Marshal(inactive[0].Policy)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(b), "maintainer_approved") {
		t.Fatalf("BoardPolicy JSON = %s, want maintainer_approved omitted when inactive", b)
	}
	// Issue #967: the inert PR's verdict is stamped on the card — no
	// opt-in label, over both caps, blocked-path hit.
	if inactive[0].Policy.AutomergeState != "blocked" {
		t.Fatalf("AutomergeState = %q, want blocked", inactive[0].Policy.AutomergeState)
	}
	if got := inactive[0].Policy.AutomergeReasons; len(got) == 0 || got[0] != "missing automerge label" {
		t.Fatalf("AutomergeReasons = %v, want the missing-label lead", got)
	}
}

// TestLegacyBlobsFailClosed pins that cached payloads predating the #898
// fields still decode and never enable the fast path: a review without
// author_association, a PR record without user/mergeable, and a policy
// without the new keys.
func TestLegacyBlobsFailClosed(t *testing.T) {
	t.Parallel()

	var rv PullReview
	if err := json.Unmarshal([]byte(`{"id":7,"state":"APPROVED","body":"lgtm","commit_id":"sha-current","user":{"login":"bob"}}`), &rv); err != nil {
		t.Fatalf("decode legacy review: %v", err)
	}
	if rv.AuthorAssociation != "" {
		t.Fatalf("AuthorAssociation = %q, want \"\" for a legacy blob", rv.AuthorAssociation)
	}
	if maintainerApprovalQualifies(maintainerPR(), rv) {
		t.Fatal("legacy review (no author_association) qualifies; want fail closed")
	}

	var pr PullInfo
	if err := json.Unmarshal([]byte(`{"number":52,"state":"open","head_sha":"sha-current","labels":[]}`), &pr); err != nil {
		t.Fatalf("decode legacy PR record: %v", err)
	}
	if pr.Author != "" || pr.Mergeable != nil {
		t.Fatalf("legacy PullInfo = %+v, want empty Author and nil Mergeable", pr)
	}
	if maintainerApprovalFastPathActive(maintainerPolicy(t), &pr,
		[]PullReview{maintainerReview("bob", "MEMBER", "sha-current", "lgtm")}) {
		t.Fatal("legacy PR record enables the fast path; want fail closed")
	}

	var policy AutomergePolicy
	if err := json.Unmarshal([]byte(`{"maxChangedFiles":10,"blockedPaths":[".github/**"]}`), &policy); err != nil {
		t.Fatalf("decode legacy policy: %v", err)
	}
	if policy.AutomergeOnMaintainerApproval != nil || len(policy.BlockLabels) != 0 {
		t.Fatalf("legacy policy = %+v, want nil fast-path key and no block labels", policy)
	}
	if maintainerApprovalFastPathActive(&policy, maintainerPR(),
		[]PullReview{maintainerReview("bob", "MEMBER", "sha-current", "lgtm")}) {
		t.Fatal("legacy policy enables the fast path; want fail closed")
	}
}

// TestFetchPullDecodesFastPathInputs pins that FetchPull carries the fast-
// path inputs from the pulls payload it already fetches: user.login, draft,
// and mergeable (null while GitHub computes it).
func TestFetchPullDecodesFastPathInputs(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"number":52,"state":"open","user":{"login":"alice"},` +
			`"draft":true,"mergeable":null,"head":{"ref":"bot/x","sha":"sha-current"}}`))
	}))
	defer server.Close()

	info, _, notModified, err := (&GitHubBoardFetcher{BaseURL: server.URL}).FetchPull(context.Background(), "o/r", 52, "")
	if err != nil || notModified || info == nil {
		t.Fatalf("FetchPull = (%+v, %v, %v, %v)", info, notModified, err, err)
	}
	if info.Author != "alice" {
		t.Fatalf("Author = %q, want alice", info.Author)
	}
	if !info.Draft {
		t.Fatal("Draft = false, want true")
	}
	if info.Mergeable != nil {
		t.Fatalf("Mergeable = %+v, want nil (GitHub null verdict)", *info.Mergeable)
	}

	server2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"number":52,"state":"open","user":{"login":"alice"},"draft":false,"mergeable":true}`))
	}))
	defer server2.Close()
	info2, _, _, err := (&GitHubBoardFetcher{BaseURL: server2.URL}).FetchPull(context.Background(), "o/r", 52, "")
	if err != nil || info2 == nil {
		t.Fatalf("FetchPull err = %v", err)
	}
	if info2.Mergeable == nil || !*info2.Mergeable {
		t.Fatalf("Mergeable = %+v, want true", info2.Mergeable)
	}
}

// TestFetchAutomergePolicyFastPathKeys pins the new policy keys in both
// FetchAutomergePolicy decode branches, including the empty-policy presence
// guard: a policy carrying ONLY automergeOnMaintainerApproval (or only
// blockLabels) is present, not absent.
func TestFetchAutomergePolicyFastPathKeys(t *testing.T) {
	t.Parallel()

	bodies := []string{
		`{"automergeOnMaintainerApproval":true}`,
		`{"blockLabels":["needs-human"]}`,
		`{"maxChangedFiles":10,"automergeOnMaintainerApproval":true,"blockLabels":["needs-human","do-not-merge"]}`,
	}
	for _, body := range bodies {
		for _, branch := range []string{"base64", "raw"} {
			var handler http.HandlerFunc
			if branch == "base64" {
				handler = func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.Write([]byte(`{"type":"file","encoding":"base64","content":` +
						jsonStringForTest(base64.StdEncoding.EncodeToString([]byte(body))) + `}`))
				}
			} else {
				handler = func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.Write([]byte(body))
				}
			}
			server := httptest.NewServer(handler)
			policy, _, _, err := (&GitHubBoardFetcher{BaseURL: server.URL}).FetchAutomergePolicy(context.Background(), "o/r", "")
			server.Close()
			if err != nil {
				t.Fatalf("FetchAutomergePolicy (%s, %s) err = %v", branch, body, err)
			}
			if policy == nil {
				t.Fatalf("FetchAutomergePolicy (%s, %s) = nil, want present", branch, body)
			}
			var want FastPathPolicyWant
			if err := json.Unmarshal([]byte(body), &want); err != nil {
				t.Fatalf("decode expectation: %v", err)
			}
			if want.On != nil && (policy.AutomergeOnMaintainerApproval == nil || *policy.AutomergeOnMaintainerApproval != *want.On) {
				t.Fatalf("policy (%s, %s) = %+v, want automergeOnMaintainerApproval=%v", branch, body, policy, *want.On)
			}
			if len(want.Block) != len(policy.BlockLabels) {
				t.Fatalf("policy (%s, %s) = %+v, want blockLabels=%v", branch, body, policy, want.Block)
			}
		}
	}
}

type FastPathPolicyWant struct {
	On    *bool    `json:"automergeOnMaintainerApproval"`
	Block []string `json:"blockLabels"`
}

// TestWebhookReviewDecodesAuthorAssociation pins the webhook-side wiring:
// the pull_request_review payload's author_association lands on the cached
// PullReview, so the fast path can see it without a second fetch.
func TestWebhookReviewDecodesAuthorAssociation(t *testing.T) {
	t.Parallel()

	var rv GitHubWebhookReview
	payload := `{"action":"submitted","id":7,"state":"approved","commit_id":"sha-current",` +
		`"user":{"login":"bob"},"author_association":"MEMBER",` +
		`"pull_request":{"number":52},"repository":{"full_name":"o/r"}}`
	if err := json.Unmarshal([]byte(payload), &rv); err != nil {
		t.Fatalf("decode webhook review: %v", err)
	}
	if rv.AuthorAssociation != "MEMBER" || rv.User.Login != "bob" {
		t.Fatalf("webhook review = %+v, want MEMBER/bob", rv)
	}
}
