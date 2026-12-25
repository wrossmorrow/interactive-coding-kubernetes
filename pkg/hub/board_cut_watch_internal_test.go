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
	// dispatchInputs captures the inputs body of the last workflow dispatch,
	// so tests can assert what release.yml actually receives (padded version
	// inputs are trimmed back into the payload before dispatch — issue #969
	// review).
	dispatchInputs map[string]string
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
		g.dispatchInputs = body.Inputs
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
// input, which trims to empty and stamps nothing (issue #969). A padded
// version is trimmed into the dispatched payload so release.yml cuts the
// same tag the watch polls, a whitespace-only version is dispatched as an
// empty string (never verbatim whitespace), and a padded " true" dry_run is
// dispatched pre-trimmed and never arms.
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
	// The write-back is unconditional: the dispatched payload carries the
	// empty trimmed value, not the verbatim whitespace, so release.yml never
	// receives a whitespace "tag" the ledger row does not track.
	if got, ok := gh4.dispatchInputs["version"]; !ok || got != "" {
		t.Fatalf("whitespace-version dispatched input = %q (present=%v), want empty string", got, ok)
	}
	if n := len(jobsOf(t, srvBlank, []state.JobKind{state.JobKindRelease})); n != 0 {
		t.Fatalf("whitespace-version release-kind rows = %d, want 0", n)
	}
	if n := len(srvBlank.releaseWatches); n != 0 {
		t.Fatalf("whitespace-version armed watches = %d, want 0", n)
	}

	// Padded version, non-dry-run: the dispatched payload carries the trimmed
	// cut tag (so release.yml cuts the same tag the watch polls) and the watch
	// arms with the trimmed tag.
	gh5 := &cutWatchGH{}
	srvPad := newCutWatchServer(t, gh5)
	rec = postBoardCutJSON(t, srvPad, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"version": "  " + releaseWatchTag + "  ", "dry_run": "false"},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("padded-version status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if got := gh5.dispatchInputs["version"]; got != releaseWatchTag {
		t.Fatalf("dispatched version input = %q, want trimmed %q", got, releaseWatchTag)
	}
	padRows := jobsOf(t, srvPad, []state.JobKind{state.JobKindRelease})
	if len(padRows) != 1 || padRows[0].ExternalRef == nil || padRows[0].ExternalRef.Tag != releaseWatchTag {
		t.Fatalf("padded-version release rows = %+v, want one row Tag=%s", padRows, releaseWatchTag)
	}
	srvPad.releaseWatchMu.Lock()
	pw, padOK := srvPad.releaseWatches[releaseWatchRepo+"@"+releaseWatchTag]
	srvPad.releaseWatchMu.Unlock()
	if !padOK {
		t.Fatal("padded-version cut did not arm a release watch for the trimmed tag")
	}
	if pw.tag != releaseWatchTag {
		t.Fatalf("padded-version watch tag = %q, want %q", pw.tag, releaseWatchTag)
	}
	retireReleaseWatches(t, srvPad)

	// Padded " true" dry_run: the trimmed comparison treats it as a dry run,
	// so nothing arms — and the write-back dispatches "true" rather than the
	// padded original, so a string-comparing release.yml cannot mistake it
	// for a real cut either.
	gh6 := &cutWatchGH{}
	srvPadDry := newCutWatchServer(t, gh6)
	rec = postBoardCutJSON(t, srvPadDry, "/api/board/workflow-dispatches", map[string]any{
		"repo": "o/r", "workflow": "release.yml", "ref": "main",
		"inputs":     map[string]string{"version": releaseWatchTag, "dry_run": " true"},
		"session_id": releaseWatchSession,
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("padded-dry-run status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if got := gh6.dispatchInputs["dry_run"]; got != "true" {
		t.Fatalf("dispatched dry_run input = %q, want trimmed %q", got, "true")
	}
	if n := len(srvPadDry.releaseWatches); n != 0 {
		t.Fatalf("padded dry-run armed watches = %d, want 0", n)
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
