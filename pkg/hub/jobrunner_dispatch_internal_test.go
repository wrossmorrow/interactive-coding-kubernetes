package hub

// Issue #926: the queued ledger row GitHubActionsRunner.Dispatch writes
// carries the dispatch ref on ExternalRef.Ref. Issue #933: the release tag
// the dispatch cuts rides on ExternalRef.Tag — distinct from Ref, which
// keeps its git-ref meaning. Both are recorded because workflow_dispatch
// answers 204 with no run object and the row starts run-id-less.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func TestDispatchRecordsSpecRefOnLedgerRow(t *testing.T) {
	t.Parallel()
	gh := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent) // the exact workflow_dispatch answer
	}))
	defer gh.Close()

	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	jobs := state.NewMemoryJobStore()
	srv := NewServer(Config{
		Store:            store,
		GitHubAPIBaseURL: gh.URL,
		Jobs:             jobs,
	})
	runner := &GitHubActionsRunner{srv: srv, token: "tok"}

	cases := []struct {
		name, specRef, wantRef string
		specTag, wantTag       string
	}{
		{"versioned tag ref", "v1.2.3", "v1.2.3", "", ""},
		{"branch ref", "main", "main", "", ""},
		{"empty ref stays empty", "", "", "", ""},
		{"dispatch-cut tag rides on Tag", "main", "main", "v1.2.3", "v1.2.3"},
		{"empty tag stays empty", "main", "main", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			row, err := runner.Dispatch(context.Background(), JobSpec{
				Repo:     "o/r",
				Kind:     state.JobKindRelease,
				Workflow: "release.yml",
				Ref:      c.specRef,
				Tag:      c.specTag,
			})
			if err != nil {
				t.Fatalf("Dispatch: %v", err)
			}
			if row == nil || row.ExternalRef == nil {
				t.Fatalf("Dispatch returned row = %+v, want a queued ledger row", row)
			}
			if row.ExternalRef.Ref != c.wantRef {
				t.Errorf("ledger row ExternalRef.Ref = %q, want %q", row.ExternalRef.Ref, c.wantRef)
			}
			if row.ExternalRef.Tag != c.wantTag {
				t.Errorf("ledger row ExternalRef.Tag = %q, want %q", row.ExternalRef.Tag, c.wantTag)
			}
			if row.ExternalRef.RunID != "" || row.Status != state.JobStatusQueued {
				t.Errorf("ledger row = run %q status %q, want empty run id / queued", row.ExternalRef.RunID, row.Status)
			}
		})
	}
}
