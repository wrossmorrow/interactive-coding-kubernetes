package hub

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestBoardQueryRepoUnreadableFailClosed (issue #710) proves the repo=
// query parameter cannot bypass the fail-closed repo-scope authz filter: a
// restricted user asking for a repo they cannot read still gets zero of that
// repo's cards, while their readable repo filters normally.
func TestBoardQueryRepoUnreadableFailClosed(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, base := newAuthzTestServer(t, authz)
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-a", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice", IssueNumber: 11,
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-b", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/b", Author: "bob", IssueNumber: 12,
	})

	var resp struct {
		Cards []struct {
			Repo string `json:"repo"`
		} `json:"cards"`
		TotalCards int  `json:"total_cards"`
		HasMore    bool `json:"has_more"`
	}

	// repo=<unreadable repo>: the repo-scope filter already dropped bob's
	// session, so the narrowed board is empty and never leaks o/b.
	code, body := authzGet(t, base, "/api/board?repo=o/b", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/board?repo=o/b status = %d (%s)", code, body)
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Cards) != 0 || resp.TotalCards != 0 {
		t.Fatalf("unreadable repo= board = %+v, want zero cards", resp)
	}

	// repo=<readable repo> works normally.
	code, body = authzGet(t, base, "/api/board?repo=o/a", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/board?repo=o/a status = %d (%s)", code, body)
	}
	resp = struct {
		Cards []struct {
			Repo string `json:"repo"`
		} `json:"cards"`
		TotalCards int  `json:"total_cards"`
		HasMore    bool `json:"has_more"`
	}{}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Cards) != 1 || resp.Cards[0].Repo != "o/a" || resp.TotalCards != 1 {
		t.Fatalf("readable repo= board = %+v, want one o/a card", resp)
	}
}

// TestBoardQueryReposAuthzNoLeak (issue #750) proves the top-level repos
// list is derived from the visibleBoardCards-filtered card set: with
// enforcement on and a viewer readable on only one repo, repos excludes
// the unreadable repo and the body never mentions it — the repos list is
// computed strictly before the repo/state/pagination narrowing, so no
// query param can widen it either.
func TestBoardQueryReposAuthzNoLeak(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/a", PermRead)
	s, base := newAuthzTestServer(t, authz)
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-a", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/a", Author: "alice", IssueNumber: 11,
	})
	authzSeed(t, s, sessions.Metadata{
		SessionID: "s-b", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive,
		Repo: "o/b", Author: "bob", IssueNumber: 12,
	})

	var resp struct {
		Repos []string `json:"repos"`
	}

	// Plain board: repos carries only the readable repo.
	code, body := authzGet(t, base, "/api/board", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/board status = %d (%s)", code, body)
	}
	resp = struct {
		Repos []string `json:"repos"`
	}{}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Repos) != 1 || resp.Repos[0] != "o/a" {
		t.Fatalf("repos = %v, want exactly [o/a]", resp.Repos)
	}
	if strings.Contains(body, "o/b") {
		t.Fatalf("board body leaks unreadable repo o/b: %s", body)
	}

	// Same under narrowing query params: repos stays the readable set.
	code, body = authzGet(t, base, "/api/board?repo=o/a&state=open&limit=1", "alice")
	if code != http.StatusOK {
		t.Fatalf("GET /api/board?repo=o/a&... status = %d (%s)", code, body)
	}
	resp = struct {
		Repos []string `json:"repos"`
	}{}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Repos) != 1 || resp.Repos[0] != "o/a" {
		t.Fatalf("filtered repos = %v, want exactly [o/a]", resp.Repos)
	}
	if strings.Contains(body, "o/b") {
		t.Fatalf("filtered board body leaks unreadable repo o/b: %s", body)
	}
}
