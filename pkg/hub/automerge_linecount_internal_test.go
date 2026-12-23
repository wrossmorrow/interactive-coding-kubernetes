package hub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// ---------- gar v0.15.0 line-counting policy keys (issue #897) ----------

func lcBoolPtr(b bool) *bool          { return &b }
func lcStrPtrs(s ...string) *[]string { return &s }

// goFixturePatch is a fixture unified-diff patch for pkg/x.go: one context
// line, two code lines added, one code line removed, plus comment/blank
// lines that comment-insensitive counting must skip.
const goFixturePatch = "@@ -1,4 +1,7 @@\n package main\n-\n+// A new comment.\n+import \"fmt\"\n+\n-// Old comment.\n+func main() {\n"

func TestCountNonCommentPatchLines(t *testing.T) {
	t.Parallel()

	// .go: "//" comments and blank lines are skipped; the two "+import" /
	// "+func main" lines and the "-" content line count. Wait — the "-"
	// line is blank (skipped), so exactly two lines count.
	if got := countNonCommentPatchLines("pkg/x.go", goFixturePatch); got != 2 {
		t.Fatalf("countNonCommentPatchLines(.go fixture) = %d, want 2", got)
	}

	// .py: "#" comments skipped.
	py := "@@ -1 +1 @@\n-x = 1\n-# comment\n+y = 2\n+  # indented comment\n+\n"
	if got := countNonCommentPatchLines("pkg/y.py", py); got != 2 {
		t.Fatalf("countNonCommentPatchLines(.py fixture) = %d, want 2", got)
	}

	// Block comments count only when closed on the same line; multiline
	// openers are counted (fail closed).
	blockGo := "@@ -1 +1 @@\n+/* closed */\n+/* open\n+x := 1\n"
	if got := countNonCommentPatchLines("pkg/z.go", blockGo); got != 2 {
		t.Fatalf("countNonCommentPatchLines(.go block fixtures) = %d, want 2", got)
	}
	blockHTML := "@@ -1 +1 @@\n+<!-- closed -->\n+<!-- open\n"
	if got := countNonCommentPatchLines("pkg/z.html", blockHTML); got != 1 {
		t.Fatalf("countNonCommentPatchLines(.html block fixtures) = %d, want 1", got)
	}

	// No hunk header: nothing counts (diff metadata precedes "@@").
	if got := countNonCommentPatchLines("pkg/x.go", "diff --git a/x b/x\n+not a hunk\n"); got != 0 {
		t.Fatalf("countNonCommentPatchLines(no hunk) = %d, want 0", got)
	}
}

func TestFetchPullFilesCompactDetail(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/pulls/52/files") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`[` +
			`{"filename":"pkg/x.go","additions":3,"deletions":1,"patch":` +
			jsonStringForTest(goFixturePatch) + `},` +
			`{"filename":"new_test.go","previous_filename":"old_test.go","additions":2,"deletions":0},` +
			`{"filename":"img.png","additions":0,"deletions":1}` +
			`]`))
	}))
	defer server.Close()

	fetcher := &GitHubBoardFetcher{BaseURL: server.URL}
	out, _, notModified, err := fetcher.FetchPullFiles(context.Background(), "o/r", 52, "")
	if err != nil {
		t.Fatalf("FetchPullFiles err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if len(out) != 3 {
		t.Fatalf("files = %+v, want 3 records", out)
	}
	if out[0].Filename != "pkg/x.go" || !out[0].HasPatch || out[0].NonCommentLines != 2 ||
		out[0].Additions != 3 || out[0].Deletions != 1 {
		t.Fatalf("patched file record = %+v, want HasPatch with 2 non-comment lines", out[0])
	}
	if out[1].PreviousFilename != "old_test.go" || out[1].HasPatch {
		t.Fatalf("renamed file record = %+v, want previous_filename captured, no patch", out[1])
	}
	if out[2].HasPatch {
		t.Fatalf("binary file record = %+v, want HasPatch=false", out[2])
	}
	// The compact record must never carry the raw patch text.
	b, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal records: %v", err)
	}
	if strings.Contains(string(b), "package main") {
		t.Fatal("persisted file records carry raw patch text")
	}
}

// TestFetchAutomergePolicyNewKeysOnlyPresent pins the empty-policy guard: a
// policy file carrying only the gar v0.15.0 opt-in keys is present, not
// absent — in both the base64 file-contents branch and the raw-body
// fallback branch.
func TestFetchAutomergePolicyNewKeysOnlyPresent(t *testing.T) {
	t.Parallel()

	newKeysBody := `{"excludeTestsInChangedLines":true,"ignoreCommentsInChangedLines":true}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Query().Get("branch") {
		case "raw":
			w.Write([]byte(newKeysBody))
		default:
			w.Write([]byte(`{"type":"file","encoding":"base64","content":` +
				jsonStringForTest(base64.StdEncoding.EncodeToString([]byte(newKeysBody))) + `}`))
		}
	}))
	defer server.Close()
	fetcher := &GitHubBoardFetcher{BaseURL: server.URL}

	policy, _, _, err := fetcher.FetchAutomergePolicy(context.Background(), "o/r", "")
	if err != nil {
		t.Fatalf("FetchAutomergePolicy (base64 branch) err = %v", err)
	}
	if policy == nil {
		t.Fatal("policy = nil; a policy with only the new opt-in keys must be present")
	}
	if policy.ExcludeTestsInChangedLines == nil || !*policy.ExcludeTestsInChangedLines ||
		policy.IgnoreCommentsInChangedLines == nil || !*policy.IgnoreCommentsInChangedLines {
		t.Fatalf("policy = %+v, want both new keys decoded", policy)
	}

	// A policy with neither new keys nor legacy keys is still absent.
	emptyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"type":"file","encoding":"base64","content":` +
			jsonStringForTest(base64.StdEncoding.EncodeToString([]byte(`{"dryRun":true}`))) + `}`))
	}))
	defer emptyServer.Close()
	p, _, _, err := (&GitHubBoardFetcher{BaseURL: emptyServer.URL}).FetchAutomergePolicy(context.Background(), "o/r", "")
	if err != nil {
		t.Fatalf("FetchAutomergePolicy (empty policy) err = %v", err)
	}
	if p != nil {
		t.Fatalf("policy = %+v, want nil for a policy without any gate keys", p)
	}

	// Raw-body fallback branch: decode the new keys, presence-aware.
	rawServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(newKeysBody))
	}))
	defer rawServer.Close()
	rp, _, _, err := (&GitHubBoardFetcher{BaseURL: rawServer.URL}).FetchAutomergePolicy(context.Background(), "o/r", "")
	if err != nil {
		t.Fatalf("FetchAutomergePolicy (raw branch) err = %v", err)
	}
	if rp == nil || rp.ExcludeTestsInChangedLines == nil || !*rp.ExcludeTestsInChangedLines {
		t.Fatalf("policy (raw branch) = %+v, want new keys decoded", rp)
	}
}

func TestWithinPolicyLineCounting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		policy         *AutomergePolicy
		additions      int
		deletions      int
		files          []PullFileDetail
		changedFiles   int // pr.ChangedFiles; 0 means len(files)
		wantWithin     bool
		wantCounted    int // expected BoardPolicy.CountedLines (0 = unset)
		wantBlockedHit bool
	}{
		{
			name: "excludeTests on excludes test lines",
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
			},
			additions:   560,
			deletions:   10,
			files:       []PullFileDetail{{Filename: "pkg/x.go", Additions: 60, Deletions: 10}, {Filename: "pkg/x_test.go", Additions: 500}},
			wantWithin:  true,
			wantCounted: 70,
		},
		{
			name:        "excludeTests off falls back to the raw PR sum",
			policy:      &AutomergePolicy{MaxChangedLines: intPtrTest(100)},
			additions:   560,
			deletions:   10,
			files:       []PullFileDetail{{Filename: "pkg/x.go", Additions: 60, Deletions: 10}, {Filename: "pkg/x_test.go", Additions: 500}},
			wantWithin:  false,
			wantCounted: 0, // unset when no exclusion applies
		},
		{
			name: "test file that hits blockedPaths still reports the hit",
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
				BlockedPaths:               []string{"**/*_test.go"},
			},
			additions:   560,
			deletions:   10,
			files:       []PullFileDetail{{Filename: "pkg/x_test.go", Additions: 500}},
			wantWithin:  true,
			wantCounted: 0,
			// No non-test file remains, so the line sum is 0.
			wantBlockedHit: true,
		},
		{
			name: "rename with non-test previous_filename fails closed",
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
			},
			additions:   200,
			deletions:   0,
			files:       []PullFileDetail{{Filename: "pkg/x_test.go", PreviousFilename: "pkg/x.go", Additions: 200}},
			wantWithin:  false,
			wantCounted: 200,
		},
		{
			name: "rename from a test path to a test path is exempt",
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
			},
			additions:   50,
			deletions:   0,
			files:       []PullFileDetail{{Filename: "pkg/a_test.go", PreviousFilename: "pkg/b_test.go", Additions: 50}},
			wantWithin:  true,
			wantCounted: 0,
		},
		{
			name: "testPathPatterns nil uses the built-in globs",
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
			},
			additions:   500,
			deletions:   0,
			files:       []PullFileDetail{{Filename: "pkg/x_test.go", Additions: 500}},
			wantWithin:  true,
			wantCounted: 0,
		},
		{
			name: "testPathPatterns explicit empty excludes nothing",
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
				TestPathPatterns:           lcStrPtrs(),
			},
			additions:   500,
			deletions:   0,
			files:       []PullFileDetail{{Filename: "pkg/x_test.go", Additions: 500}},
			wantWithin:  false,
			wantCounted: 500,
		},
		{
			name: "testPathPatterns wholesale-replaces the built-ins",
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
				TestPathPatterns:           lcStrPtrs("**/specs/**"),
			},
			additions:   320,
			deletions:   0,
			files:       []PullFileDetail{{Filename: "pkg/x_test.go", Additions: 200}, {Filename: "specs/y.py", Additions: 120}},
			wantWithin:  false,
			wantCounted: 200,
			// Only specs/y.py is exempt now: the built-in *_test.go glob no
			// longer applies, so pkg/x_test.go's 200 lines count and blow
			// the 100-line cap.
		},
		{
			name: "ignoreComments substitutes non-comment counts",
			policy: &AutomergePolicy{
				MaxChangedLines:              intPtrTest(20),
				IgnoreCommentsInChangedLines: lcBoolPtr(true),
			},
			additions:   100,
			deletions:   0,
			files:       []PullFileDetail{{Filename: "pkg/x.go", Additions: 50, Deletions: 50, HasPatch: true, NonCommentLines: 10}},
			wantWithin:  true,
			wantCounted: 10,
		},
		{
			name: "ignoreComments falls back to raw counts without a patch",
			policy: &AutomergePolicy{
				MaxChangedLines:              intPtrTest(20),
				IgnoreCommentsInChangedLines: lcBoolPtr(true),
			},
			additions:   100,
			deletions:   0,
			files:       []PullFileDetail{{Filename: "img.png", Additions: 0, Deletions: 100}},
			wantWithin:  false,
			wantCounted: 100,
		},
		{
			name: "legacy NoCounts rows fall back to the raw PR sum",
			policy: &AutomergePolicy{
				MaxChangedLines:              intPtrTest(100),
				ExcludeTestsInChangedLines:   lcBoolPtr(true),
				IgnoreCommentsInChangedLines: lcBoolPtr(true),
			},
			additions:   90,
			deletions:   5,
			files:       []PullFileDetail{{Filename: "pkg/x_test.go", NoCounts: true}},
			wantWithin:  true,
			wantCounted: 95,
		},
		{
			name: "truncated files list falls back to the raw PR sum",
			// /pulls/{n}/files caps at 100 records; a 100-record list from a
			// 250-file PR is a strict undercount, so the counted sum must not
			// pass the cap while the raw sum exceeds it.
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
			},
			additions:    900,
			deletions:    10,
			files:        []PullFileDetail{{Filename: "pkg/x_test.go", Additions: 800}, {Filename: "pkg/x.go", Additions: 100}},
			changedFiles: 250,
			wantWithin:   false,
			wantCounted:  910,
		},
		{
			name: "complete files list at the cap uses counted lines",
			policy: &AutomergePolicy{
				MaxChangedLines:            intPtrTest(100),
				ExcludeTestsInChangedLines: lcBoolPtr(true),
			},
			additions:    560,
			deletions:    10,
			files:        []PullFileDetail{{Filename: "pkg/x.go", Additions: 60, Deletions: 10}, {Filename: "pkg/x_test.go", Additions: 500}},
			changedFiles: 2,
			wantWithin:   true,
			wantCounted:  70,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			changedFiles := tc.changedFiles
			if changedFiles == 0 {
				changedFiles = len(tc.files)
			}
			pr := &PullInfo{Number: 52, ChangedFiles: changedFiles, Additions: tc.additions, Deletions: tc.deletions}
			bp := withinPolicy(tc.policy, pr, tc.files)
			if bp == nil {
				t.Fatal("withinPolicy = nil")
			}
			if bp.WithinLines != tc.wantWithin {
				t.Fatalf("WithinLines = %v, want %v", bp.WithinLines, tc.wantWithin)
			}
			if bp.CountedLines != tc.wantCounted {
				t.Fatalf("CountedLines = %d, want %d", bp.CountedLines, tc.wantCounted)
			}
			if tc.wantBlockedHit && len(bp.BlockedPathHits) == 0 {
				t.Fatal("BlockedPathHits = empty, want the blocked-path hit on the test file")
			}
		})
	}
}

// TestWithinPolicyLegacyFilesEnvelopeDecode pins cache compatibility: a
// legacy prCacheEnvelope "files" payload of plain path strings decodes to
// NoCounts records (no per-file counts), and the line comparison then falls
// back to the raw PR additions+deletions.
func TestWithinPolicyLegacyFilesEnvelopeDecode(t *testing.T) {
	t.Parallel()

	var env prCacheEnvelope
	if err := json.Unmarshal([]byte(`{"files":["pkg/x_test.go","pkg/x.go"]}`), &env); err != nil {
		t.Fatalf("legacy envelope decode: %v", err)
	}
	if len(env.Files) != 2 || !env.Files[0].NoCounts || env.Files[0].Filename != "pkg/x_test.go" {
		t.Fatalf("legacy decode = %+v, want two NoCounts records", env.Files)
	}

	// New-shape payloads decode with per-file counts intact.
	var env2 prCacheEnvelope
	if err := json.Unmarshal([]byte(`{"files":[{"filename":"pkg/x.go","additions":3,"deletions":1,"has_patch":true,"non_comment_lines":2}]}`), &env2); err != nil {
		t.Fatalf("new-shape envelope decode: %v", err)
	}
	if len(env2.Files) != 1 || env2.Files[0].NoCounts || !env2.Files[0].HasPatch || env2.Files[0].NonCommentLines != 2 {
		t.Fatalf("new-shape decode = %+v", env2.Files)
	}

	// with legacy rows the verdict uses the raw PR sum, not the (zero)
	// per-file counts.
	policy := &AutomergePolicy{
		MaxChangedLines:            intPtrTest(100),
		ExcludeTestsInChangedLines: lcBoolPtr(true),
	}
	pr := &PullInfo{Number: 52, Additions: 90, Deletions: 5}
	bp := withinPolicy(policy, pr, env.Files)
	if bp == nil || !bp.WithinLines || bp.CountedLines != 95 {
		t.Fatalf("withinPolicy(legacy) = %+v, want within with CountedLines=95", bp)
	}
}

// TestAutomergeVerdictCountsExcludedLines pins that the lifecycle verdict
// and the board share withinPolicy's counted-lines semantics: an over-cap
// verdict reports the counted lines, and a PR whose test/comment lines push
// the raw sum over the cap but whose counted lines fit is eligible.
func TestAutomergeVerdictCountsExcludedLines(t *testing.T) {
	t.Parallel()

	excludeBoth := func(maxLines int) *AutomergePolicy {
		return &AutomergePolicy{
			MaxChangedLines:              intPtrTest(maxLines),
			ExcludeTestsInChangedLines:   lcBoolPtr(true),
			IgnoreCommentsInChangedLines: lcBoolPtr(true),
		}
	}
	countedPR := func() *PullInfo {
		return &PullInfo{Number: 52, Title: "Verdict PR", State: "open",
			HTMLURL: "https://github.com/o/r/pull/52", Labels: []string{boardAutomergeLabel},
			ChangedFiles: 2, Additions: 560, Deletions: 10}
	}
	countedFiles := []PullFileDetail{
		{Filename: "pkg/x.go", Additions: 60, Deletions: 10},
		{Filename: "pkg/x_test.go", Additions: 500},
	}

	_, w, _ := newLifecycleEnv(t)
	seedVerdictCache(w, excludeBoth(100), countedFiles, countedPR())
	if v, reason := w.automergeVerdict("o/r", 52); v != "eligible" || reason != "" {
		t.Fatalf("verdict = (%q, %q), want eligible: counted lines (70) fit under the 100 cap", v, reason)
	}

	// Same inputs, tighter cap: the reason must report the COUNTED lines.
	seedVerdictCache(w, excludeBoth(50), countedFiles, countedPR())
	if v, reason := w.automergeVerdict("o/r", 52); v != "blocked" || reason != "over max_changed_lines (70 > 50)" {
		t.Fatalf("verdict = (%q, %q), want blocked with counted-line reason", v, reason)
	}
}

// TestBoardPolicyCountedLinesOmitted pins that CountedLines stays out of
// the serialized shape when no exclusion applies (existing consumers and
// cached JSON see no change).
func TestBoardPolicyCountedLinesOmitted(t *testing.T) {
	t.Parallel()
	b, err := json.Marshal(BoardPolicy{Present: true, WithinFiles: true, WithinLines: true, BlockedPathHits: []string{}})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(b), "counted_lines") {
		t.Fatalf("BoardPolicy JSON = %s, want counted_lines omitted when unused", b)
	}
	if strings.Contains(string(b), "blocked_paths_truncated") {
		t.Fatalf("BoardPolicy JSON = %s, want blocked_paths_truncated omitted when unused", b)
	}
}

// TestWithinPolicyBlockedPathsTruncationAndRenames pins the fail-closed
// blocked-path evaluation:
//   - with non-empty policy.BlockedPaths and a file list shorter than
//     pr.ChangedFiles (the /pulls/{n}/files 100-record cap), the
//     BlockedPathsTruncated marker is stamped so verdict/UI consumers
//     treat the outcome as unknown rather than clean;
//   - renames out of a blocked path hit via previous_filename, mirroring
//     pullFileIsTestFile's fail-closed rename handling.
func TestWithinPolicyBlockedPathsTruncationAndRenames(t *testing.T) {
	t.Parallel()

	truncPolicy := &AutomergePolicy{BlockedPaths: []string{".github/**"}}
	truncFiles := make([]PullFileDetail, 100)
	for i := range truncFiles {
		truncFiles[i] = PullFileDetail{Filename: fmt.Sprintf("pkg/f%d.go", i)}
	}

	// Truncated list with no visible hits: the flag must be stamped.
	bp := withinPolicy(truncPolicy, &PullInfo{Number: 52, ChangedFiles: 250}, truncFiles)
	if bp == nil || !bp.BlockedPathsTruncated || len(bp.BlockedPathHits) != 0 {
		t.Fatalf("withinPolicy(truncated) = %+v, want the truncated flag with no visible hits", bp)
	}

	// A complete list never sets the flag.
	bp = withinPolicy(truncPolicy, &PullInfo{Number: 52, ChangedFiles: 100}, truncFiles)
	if bp == nil || bp.BlockedPathsTruncated {
		t.Fatalf("withinPolicy(complete) = %+v, want no truncation flag", bp)
	}

	// No blocked paths configured: truncation is irrelevant.
	bp = withinPolicy(&AutomergePolicy{}, &PullInfo{Number: 52, ChangedFiles: 250}, truncFiles)
	if bp == nil || bp.BlockedPathsTruncated {
		t.Fatalf("withinPolicy(no blocked paths) = %+v, want no truncation flag", bp)
	}

	// Rename out of a blocked path: the previous (blocked) path is the hit.
	bp = withinPolicy(truncPolicy, &PullInfo{Number: 52, ChangedFiles: 1},
		[]PullFileDetail{{Filename: "docs/ci.yml", PreviousFilename: ".github/workflows/ci.yml"}})
	if bp == nil || len(bp.BlockedPathHits) != 1 || bp.BlockedPathHits[0] != ".github/workflows/ci.yml" {
		t.Fatalf("rename-away hits = %+v, want the blocked previous path", bp)
	}

	// Rename into a blocked path: the new path is the hit.
	bp = withinPolicy(truncPolicy, &PullInfo{Number: 52, ChangedFiles: 1},
		[]PullFileDetail{{Filename: ".github/workflows/ci.yml", PreviousFilename: "docs/ci.yml"}})
	if bp == nil || len(bp.BlockedPathHits) != 1 || bp.BlockedPathHits[0] != ".github/workflows/ci.yml" {
		t.Fatalf("rename-into hits = %+v, want the blocked new path", bp)
	}
}

// TestAutomergeVerdictFailsClosedOnTruncatedFiles pins that a PR whose file
// list was truncated by the /pulls/{n}/files 100-record cap does not report
// a clean verdict while blockedPaths is configured: the verdict is blocked
// with the incomplete-check reason instead of eligible.
func TestAutomergeVerdictFailsClosedOnTruncatedFiles(t *testing.T) {
	t.Parallel()

	_, w, _ := newLifecycleEnv(t)
	pr := &PullInfo{Number: 52, Title: "Big PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Labels: []string{boardAutomergeLabel},
		ChangedFiles: 250, Additions: 10, Deletions: 0}
	files := make([]PullFileDetail, 100)
	for i := range files {
		files[i] = PullFileDetail{Filename: fmt.Sprintf("pkg/f%d.go", i)}
	}
	seedVerdictCache(w, &AutomergePolicy{BlockedPaths: []string{".github/**"}}, files, pr)

	v, reason := w.automergeVerdict("o/r", 52)
	if v != "blocked" || !strings.Contains(reason, "truncated") {
		t.Fatalf("verdict = (%q, %q), want blocked with the truncated-list reason", v, reason)
	}

	// A visible hit still wins: the reason names the blocked path.
	files[99] = PullFileDetail{Filename: ".github/workflows/ci.yml"}
	seedVerdictCache(w, &AutomergePolicy{BlockedPaths: []string{".github/**"}}, files, pr)
	v, reason = w.automergeVerdict("o/r", 52)
	if v != "blocked" || !strings.Contains(reason, ".github/**") {
		t.Fatalf("verdict = (%q, %q), want blocked naming the blocked-path pattern", v, reason)
	}
}

func intPtrTest(v int) *int { return &v }

func jsonStringForTest(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
