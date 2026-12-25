package hub

// Release-watch arming from the board cut handlers (issue #960): the tag-only
// cut (POST /api/board/tags) and the dispatch-mode cut
// (POST /api/board/workflow-dispatches) arm the same post-cut verifier the
// release path arms, so a tag-only or dispatch-mode cut made from an audit
// session under --release-watch surfaces a RELEASE FAILED / RELEASE
// INCOMPLETE verdict instead of silently skipping verification. These tests
// run the real handlers over the internal package so the armed registry,
// the ledger stamp (Kind/Tag, issue #933 parity), and the in-flight dedup
// ("Also create GitHub Release" tag-then-release double arming) are all
// observable.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// cutWatchGH is the minimal GitHub fake for the cut handlers: the tag flow
// (repo default branch, commit sha, ref create), the workflow dispatch POST,
// and the releases POST for the tag-then-release double-arming test.
type cutWatchGH struct {
	tagCalls      int
	dispatchCalls int
	releaseCalls  int
	// dispatchInputs records the inputs object of every workflow dispatch
	// POST body, so tests can assert the dispatched payload matches the
	// hub's normalization decision (issue #972).
	dispatchInputs []map[string]string
}

func (g *cutWatchGH) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/repos/o/r":
		_ = json.NewEncoder(w).Encode(map[string]any{"default_branch": "main"})
	case "/repos/o/r/commits/main":
		_ = json.NewEncoder(w).Encode(map[string]any{"sha": "0123456789abcdef0123456789abcdef01234567"})
	case "/repos/o/r/git/refs":
		g.tagCalls++
		var body struct {
			Ref string `json:"ref"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"ref": body.Ref})
	case "/repos/o/r/actions/workflows/release.yml/dispatches":
		g.dispatchCalls++
		var body struct {
			Inputs map[string]string `json:"inputs"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		g.dispatchInputs = append(g.dispatchInputs, body.Inputs)
		w.WriteHeader(http.StatusNoContent)
	case "/repos/o/r/releases":
		g.releaseCalls++
		var body struct {
			TagName string `json:"tag_name"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":       1,
			"tag_name": body.TagName,
			"html_url": "https://example.invalid/o/r/releases/tag/" + body.TagName,
		})
	default:
		http.NotFound(w, r)
	}
}

// newCutWatchServer builds a Server with the release watch on, an hour-long
// timing window (the watch arms but never settles or times out during the
// test), a wired MemoryJobStore, and the fake GitHub above. The session
// metadata the watch delivery path needs is seeded by the caller through
// releaseWatchFixture's session when relevant.
func newCutWatchServer(t *testing.T, gh *cutWatchGH) *Server {
	t.Helper()
	srv, _, _ := newTaskSubmitServer(t, gh)
	srv.auth = normalizeAuthConfig(AuthConfig{Mode: AuthModeProxyHeaders})
	srv.releaseWatch = true
	srv.releaseWatchTiming = releaseWatchTiming{
		grace:   time.Hour, // no settle path: only the registry state is asserted
		quiet:   time.Hour,
		timeout: time.Hour,
		poll:    time.Millisecond,
	}
	jobs := state.NewMemoryJobStore()
	t.Cleanup(func() { _ = jobs.Close() })
	srv.jobs = jobs
	return srv
}

// postBoardCutJSON POSTs a JSON body to the board handler with a
// proxy-headers user identity and returns the recorder.
func postBoardCutJSON(t *testing.T, srv *Server, path string, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	b, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(b))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Access-Token", "ghp_test_token")
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	return rec
}

// retireReleaseWatches marks every armed watch delivered so its goroutine
// unwinds promptly, then waits for the wait group.
func retireReleaseWatches(t *testing.T, srv *Server) {
	t.Helper()
	srv.releaseWatchMu.Lock()
	for _, w := range srv.releaseWatches {
		w.deliverd = true
	}
	srv.releaseWatchMu.Unlock()
	waitReleaseWatches(t, srv)
}

// TestReleaseWatchArmedByBoardTagAction: a session_id on the tag POST arms
// the watch for (repo, tag) with the flag on; with the flag off or an empty
// session id nothing is armed.
func TestReleaseWatchArmedByBoardTagAction(t *testing.T) {
	t.Parallel()

	// Flag on + session id: the watch arms for the cut tag.
	gh := &cutWatchGH{}
	srv := newCutWatchServer(t, gh)
	rec := postBoardCutJSON(t, srv, "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": releaseWatchTag, "session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	srv.releaseWatchMu.Lock()
	w, ok := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	n := len(srv.releaseWatches)
	srv.releaseWatchMu.Unlock()
	if !ok {
		t.Fatal("tag POST with session_id did not arm a release watch")
	}
	if n != 1 {
		t.Fatalf("armed watches = %d, want exactly 1", n)
	}
	if w.sessionID != releaseWatchSession || w.tag != releaseWatchTag || w.repo != releaseWatchRepo {
		t.Fatalf("watch = %+v, want repo=%s tag=%s session=%s", w, releaseWatchRepo, releaseWatchTag, releaseWatchSession)
	}
	retireReleaseWatches(t, srv)

	// Flag off: the tag POST succeeds but arms nothing.
	gh2 := &cutWatchGH{}
	srvOff := newCutWatchServer(t, gh2)
	srvOff.releaseWatch = false
	rec = postBoardCutJSON(t, srvOff, "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": releaseWatchTag, "session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("flag-off status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if n := len(srvOff.releaseWatches); n != 0 {
		t.Fatalf("flag-off armed watches = %d, want 0", n)
	}

	// Flag on but empty session id: arms nothing (inert).
	gh3 := &cutWatchGH{}
	srvNoSession := newCutWatchServer(t, gh3)
	rec = postBoardCutJSON(t, srvNoSession, "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": releaseWatchTag,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("no-session status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if n := len(srvNoSession.releaseWatches); n != 0 {
		t.Fatalf("no-session armed watches = %d, want 0", n)
	}
}

// TestReleaseWatchBoardWorkflowDispatchStampsAndArms: a dispatch carrying the
// release.yml contract's "version" input records the ledger row with
// Kind=release and the tag on ExternalRef.Tag (CutRelease dispatch parity,
// issue #933); the watch arms with that tag for a non-dry-run session cut; a
// dry run never arms; a dispatch without a version input keeps Kind=other,
// records no tag, and arms nothing — including a whitespace-only version
// input, which trims to empty and stamps nothing (issue #969).
func TestReleaseWatchBoardWorkflowDispatchStampsAndArms(t *testing.T) {
	t.Parallel()

	jobsOf := func(t *testing.T, srv *Server, kinds []state.JobKind) []state.Job {
		t.Helper()
		jobs, err := srv.jobs.ListJobsByRepoKinds(context.Background(), releaseWatchRepo, kinds, time.Time{}, 50)
		if err != nil {
			t.Fatal(err)
		}
		return jobs
	}

	// Version input + session id, dry_run false: stamps Kind=release with the
	// tag and arms the watch with that tag.
	gh := &cutWatchGH{}
	srv := newCutWatchServer(t, gh)
	rec := postBoardCutJSON(t, srv, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"version": releaseWatchTag, "dry_run": "false"},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if gh.dispatchCalls != 1 {
		t.Fatalf("dispatch calls = %d, want 1", gh.dispatchCalls)
	}
	releaseRows := jobsOf(t, srv, []state.JobKind{state.JobKindRelease})
	if len(releaseRows) != 1 {
		t.Fatalf("release-kind rows = %d, want 1 (stamped Kind=%v)", len(releaseRows), func() any {
			other := jobsOf(t, srv, []state.JobKind{state.JobKindOther})
			if len(other) == 1 {
				return other[0].Kind
			}
			return nil
		}())
	}
	if got := releaseRows[0].ExternalRef; got == nil || got.Tag != releaseWatchTag {
		t.Fatalf("ledger row ExternalRef = %+v, want Tag=%s", releaseRows[0].ExternalRef, releaseWatchTag)
	}
	srv.releaseWatchMu.Lock()
	w, ok := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	n := len(srv.releaseWatches)
	srv.releaseWatchMu.Unlock()
	if !ok || n != 1 {
		t.Fatalf("armed watches = %d (found=%v), want exactly 1 for the version cut", n, ok)
	}
	if w.sessionID != releaseWatchSession || w.tag != releaseWatchTag {
		t.Fatalf("watch = %+v, want session=%s tag=%s", w, releaseWatchSession, releaseWatchTag)
	}
	retireReleaseWatches(t, srv)

	// Dry run: the row still stamps (it is a release cut) but nothing arms.
	gh2 := &cutWatchGH{}
	srvDry := newCutWatchServer(t, gh2)
	rec = postBoardCutJSON(t, srvDry, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"version": releaseWatchTag, "dry_run": "true"},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("dry-run status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if rows := jobsOf(t, srvDry, []state.JobKind{state.JobKindRelease}); len(rows) != 1 {
		t.Fatalf("dry-run release rows = %d, want 1", len(rows))
	}
	if n := len(srvDry.releaseWatches); n != 0 {
		t.Fatalf("dry-run armed watches = %d, want 0", n)
	}

	// No version input: Kind=other, no tag, and nothing arms even with a
	// session id.
	gh3 := &cutWatchGH{}
	srvPlain := newCutWatchServer(t, gh3)
	rec = postBoardCutJSON(t, srvPlain, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"dry_run": "false"},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("no-version status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	other := jobsOf(t, srvPlain, []state.JobKind{state.JobKindOther})
	if len(other) != 1 {
		t.Fatalf("other-kind rows = %d, want 1", len(other))
	}
	if got := other[0].ExternalRef; got == nil || got.Tag != "" {
		t.Fatalf("non-version row ExternalRef = %+v, want no Tag", other[0].ExternalRef)
	}
	if n := len(jobsOf(t, srvPlain, []state.JobKind{state.JobKindRelease})); n != 0 {
		t.Fatalf("non-version release-kind rows = %d, want 0", n)
	}
	if n := len(srvPlain.releaseWatches); n != 0 {
		t.Fatalf("non-version armed watches = %d, want 0", n)
	}

	// Whitespace-only version input: trims to empty, so the row keeps
	// Kind=other with no tag and nothing arms (issue #969 tidy).
	gh4 := &cutWatchGH{}
	srvBlank := newCutWatchServer(t, gh4)
	rec = postBoardCutJSON(t, srvBlank, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"version": "   ", "dry_run": "false"},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("whitespace-version status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	otherBlank := jobsOf(t, srvBlank, []state.JobKind{state.JobKindOther})
	if len(otherBlank) != 1 {
		t.Fatalf("whitespace-version other-kind rows = %d, want 1", len(otherBlank))
	}
	if got := otherBlank[0].ExternalRef; got == nil || got.Tag != "" {
		t.Fatalf("whitespace-version row ExternalRef = %+v, want no Tag", otherBlank[0].ExternalRef)
	}
	if n := len(jobsOf(t, srvBlank, []state.JobKind{state.JobKindRelease})); n != 0 {
		t.Fatalf("whitespace-version release-kind rows = %d, want 0", n)
	}
	if n := len(srvBlank.releaseWatches); n != 0 {
		t.Fatalf("whitespace-version armed watches = %d, want 0", n)
	}
	// Dispatched payload normalization (issue #972): the whitespace-only
	// version dispatches as "" — a release.yml guard on an empty version
	// refuses the cut instead of cutting a whitespace tag.
	if len(gh4.dispatchInputs) != 1 {
		t.Fatalf("recorded dispatch payloads = %d, want 1", len(gh4.dispatchInputs))
	}
	if got := gh4.dispatchInputs[0]["version"]; got != "" {
		t.Fatalf("dispatched version = %q, want empty string", got)
	}
	if got := gh4.dispatchInputs[0]["dry_run"]; got != "false" {
		t.Fatalf("dispatched dry_run = %q, want false", got)
	}
}

// TestReleaseWatchBoardWorkflowDispatchNormalizesPayload: the release-cut
// inputs are trimmed once and written back before dispatch, so release.yml
// receives exactly what the hub stamps and arms for (issue #972): a padded
// version dispatches as the trimmed tag (ledger stamp and watch follow the
// trimmed value), and a padded " true" dry_run dispatches as "true" so a
// string-comparing workflow and the hub agree it is a dry run — nothing
// arms. Both keys are trimmed on every dispatch whenever present, so a
// dispatch without a version input keeps everything except dry_run verbatim.
func TestReleaseWatchBoardWorkflowDispatchNormalizesPayload(t *testing.T) {
	t.Parallel()

	// Padded version + padded " true" dry_run: the payload carries the
	// trimmed values, the row stamps Kind=release for the trimmed tag, and
	// the padded dry run arms nothing (hub and workflow read the same gate).
	gh := &cutWatchGH{}
	srv := newCutWatchServer(t, gh)
	rec := postBoardCutJSON(t, srv, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"version": "  " + releaseWatchTag + "  ", "dry_run": " true "},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if len(gh.dispatchInputs) != 1 {
		t.Fatalf("recorded dispatch payloads = %d, want 1", len(gh.dispatchInputs))
	}
	if got := gh.dispatchInputs[0]["version"]; got != releaseWatchTag {
		t.Fatalf("dispatched version = %q, want trimmed %q", got, releaseWatchTag)
	}
	if got := gh.dispatchInputs[0]["dry_run"]; got != "true" {
		t.Fatalf("dispatched dry_run = %q, want trimmed %q", got, "true")
	}
	jobs, err := srv.jobs.ListJobsByRepoKinds(context.Background(), releaseWatchRepo, []state.JobKind{state.JobKindRelease}, time.Time{}, 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("release-kind rows = %d, want 1", len(jobs))
	}
	if got := jobs[0].ExternalRef; got == nil || got.Tag != releaseWatchTag {
		t.Fatalf("ledger row ExternalRef = %+v, want Tag=%s", jobs[0].ExternalRef, releaseWatchTag)
	}
	if n := len(srv.releaseWatches); n != 0 {
		t.Fatalf("padded dry-run armed watches = %d, want 0", n)
	}

	// Padded version with dry_run false: the payload and the armed watch
	// both carry the trimmed tag (tag-scoped settle corroboration).
	gh2 := &cutWatchGH{}
	srv2 := newCutWatchServer(t, gh2)
	rec = postBoardCutJSON(t, srv2, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"version": " " + releaseWatchTag + " ", "dry_run": "false"},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if len(gh2.dispatchInputs) != 1 || gh2.dispatchInputs[0]["version"] != releaseWatchTag {
		t.Fatalf("dispatch payloads = %+v, want version=%q", gh2.dispatchInputs, releaseWatchTag)
	}
	srv2.releaseWatchMu.Lock()
	w, ok := srv2.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	n := len(srv2.releaseWatches)
	srv2.releaseWatchMu.Unlock()
	if !ok || n != 1 {
		t.Fatalf("armed watches = %d (found=%v), want exactly 1 for the trimmed-tag cut", n, ok)
	}
	if w.tag != releaseWatchTag {
		t.Fatalf("watch tag = %q, want trimmed %q", w.tag, releaseWatchTag)
	}
	retireReleaseWatches(t, srv2)

	// Whitespace-only version: dispatches as "" so a release.yml guard on an
	// empty version refuses the cut; the row keeps Kind=other.
	gh3 := &cutWatchGH{}
	srv3 := newCutWatchServer(t, gh3)
	rec = postBoardCutJSON(t, srv3, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"version": "   ", "dry_run": " false "},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if len(gh3.dispatchInputs) != 1 {
		t.Fatalf("recorded dispatch payloads = %d, want 1", len(gh3.dispatchInputs))
	}
	if got := gh3.dispatchInputs[0]["version"]; got != "" {
		t.Fatalf("dispatched version = %q, want empty string", got)
	}
	if got := gh3.dispatchInputs[0]["dry_run"]; got != "false" {
		t.Fatalf("dispatched dry_run = %q, want trimmed %q", got, "false")
	}
	if n := len(srv3.releaseWatches); n != 0 {
		t.Fatalf("whitespace-version armed watches = %d, want 0", n)
	}

	// Non-release dispatch (no version input): everything except dry_run
	// stays verbatim — dry_run is still trimmed (normalization touches only
	// the two known release-cut keys, on every dispatch).
	gh4 := &cutWatchGH{}
	srv4 := newCutWatchServer(t, gh4)
	rec = postBoardCutJSON(t, srv4, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs": map[string]string{"note": "  keep me padded  ", "dry_run": " false "},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if len(gh4.dispatchInputs) != 1 {
		t.Fatalf("recorded dispatch payloads = %d, want 1", len(gh4.dispatchInputs))
	}
	if got := gh4.dispatchInputs[0]["note"]; got != "  keep me padded  " {
		t.Fatalf("dispatched note = %q, want the caller's verbatim value", got)
	}
	if got := gh4.dispatchInputs[0]["dry_run"]; got != "false" {
		t.Fatalf("dispatched dry_run = %q, want trimmed %q", got, "false")
	}
}

// TestReleaseWatchTagThenReleaseDoubleArming: the "Also create GitHub
// Release" flow POSTs /api/board/tags (which now arms) then
// /api/board/releases (whose publishReleaseCreated arming dedups against the
// still-running watch): exactly one watch is delivered for the cut.
func TestReleaseWatchTagThenReleaseDoubleArming(t *testing.T) {
	t.Parallel()
	gh := &cutWatchGH{}
	srv := newCutWatchServer(t, gh)

	rec := postBoardCutJSON(t, srv, "/api/board/tags", map[string]any{
		"repo": "o/r", "tag_name": releaseWatchTag, "session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("tag status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	srv.releaseWatchMu.Lock()
	w, ok := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	srv.releaseWatchMu.Unlock()
	if !ok {
		t.Fatal("tag POST did not arm the watch before the release follow-up")
	}
	armedAt := w.cutAt

	// The release follow-up POST succeeds and its arming dedups against the
	// still-running watch: the registry entry is untouched.
	rec = postBoardCutJSON(t, srv, "/api/board/releases", map[string]any{
		"repo": "o/r", "tag_name": releaseWatchTag, "session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("release status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	srv.releaseWatchMu.Lock()
	w2, ok := srv.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	n := len(srv.releaseWatches)
	srv.releaseWatchMu.Unlock()
	if !ok || n != 1 {
		t.Fatalf("armed watches after the release follow-up = %d (found=%v), want exactly 1", n, ok)
	}
	if w2 != w {
		t.Fatal("release follow-up replaced the in-flight watch instead of deduping")
	}
	if !w2.cutAt.Equal(armedAt) {
		t.Fatalf("watch cutAt moved (%v -> %v): the deduped arming must not re-arm", armedAt, w2.cutAt)
	}
	retireReleaseWatches(t, srv)
}
