package hub

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// TestTrimReleaseStatusToFitFlagHeadroom pins the flag-headroom reserve in
// the get_release_status trim-to-fit pass (review feedback on #938):
// jobs_tag_matched / *_truncated flags are added after the loop's fit
// check, so the loop must only stop once the payload fits with reserve to
// spare — otherwise a near-boundary response is pushed over the 16 KiB cap
// by the flags and mcpJSONResult hard-errors instead of shedding rows.
func TestTrimReleaseStatusToFitFlagHeadroom(t *testing.T) {
	t.Parallel()

	t.Run("single near-cap row sheds entirely under the reserve", func(t *testing.T) {
		t.Parallel()
		// Build a single job row whose pre-flag marshal lands within the
		// reserve window (cap-64, cap]: the pre-fix fit check (<= cap) would
		// break there, then the flags push the marshal over the cap.
		const probeSummary = 1
		probe, err := json.Marshal(map[string]any{"jobs": []mcpReleaseJob{{
			Kind: state.JobKindRelease, Summary: strings.Repeat("s", probeSummary), TagMatched: true,
		}}})
		if err != nil {
			t.Fatal(err)
		}
		fixed := len(probe) - probeSummary // overhead excluding the summary bytes
		summaryLen := mcpMaxResponseBytes - 40 - fixed
		if summaryLen <= 0 {
			t.Fatalf("test setup: row overhead %d exceeds cap", fixed)
		}
		pre, err := json.Marshal(map[string]any{"jobs": []mcpReleaseJob{{
			Kind: state.JobKindRelease, Summary: strings.Repeat("s", summaryLen), TagMatched: true,
		}}})
		if err != nil {
			t.Fatal(err)
		}
		if len(pre) <= mcpMaxResponseBytes-64 || len(pre) > mcpMaxResponseBytes {
			t.Fatalf("test setup: pre-flag marshal %d bytes not in reserve window (%d, %d]", len(pre), mcpMaxResponseBytes-64, mcpMaxResponseBytes)
		}

		out := map[string]any{"jobs": []mcpReleaseJob{{
			Kind: state.JobKindRelease, Summary: strings.Repeat("s", summaryLen), TagMatched: true,
		}}}
		trimReleaseStatusToFit(out)
		if _, ok := out["jobs"]; ok {
			t.Fatalf("near-cap single row must be shed entirely: %s", trimTestDump(t, out))
		}
		for _, k := range []string{"jobs_truncated", "jobs_tag_matched"} {
			if _, ok := out[k]; ok {
				t.Errorf("flag %q must not be emitted when jobs is shed: %s", k, trimTestDump(t, out))
			}
		}
	})

	t.Run("multi-row trim stops with flag reserve intact", func(t *testing.T) {
		t.Parallel()
		// Oversized jobs payload: the loop sheds rows until the pre-flag
		// payload fits under cap-64, leaving room for jobs_truncated and
		// jobs_tag_matched so the final marshal still fits the cap.
		rows := make([]mcpReleaseJob, 0, 12)
		for i := 0; i < 12; i++ {
			rows = append(rows, mcpReleaseJob{
				Kind: state.JobKindRelease, Status: state.JobStatusSucceeded,
				Summary: strings.Repeat("s", 1800), TagMatched: i%2 == 0,
			})
		}
		out := map[string]any{"jobs": rows}
		trimReleaseStatusToFit(out)
		b, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		if len(b) > mcpMaxResponseBytes-64 {
			t.Errorf("post-trim payload %d bytes lacks the 64-byte flag reserve (cap %d)", len(b), mcpMaxResponseBytes)
		}
		if len(b) > mcpMaxResponseBytes {
			t.Errorf("post-trim payload with flags %d bytes exceeds the cap", len(b))
		}
		jobList, ok := out["jobs"].([]mcpReleaseJob)
		if !ok || len(jobList) == 0 || len(jobList) == 12 {
			t.Fatalf("expected trimmed non-empty jobs: %s", trimTestDump(t, out))
		}
		if out["jobs_truncated"] != true {
			t.Errorf("jobs_truncated flag missing on shed rows: %s", trimTestDump(t, out))
		}
		want := 0
		for _, j := range jobList {
			if j.TagMatched {
				want++
			}
		}
		if out["jobs_tag_matched"] != want {
			t.Errorf("jobs_tag_matched = %v, want %d (surviving tag-matched rows): %s", out["jobs_tag_matched"], want, trimTestDump(t, out))
		}
	})
}

func trimTestDump(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if len(b) > 200 {
		return string(b[:200]) + "..."
	}
	return string(b)
}
