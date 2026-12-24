package sessions

import (
	"encoding/json"
	"testing"
)

// TestPodRequestsJSONContract pins the wire format the hub and the archive
// sink share for the issue #913 costing fields: snake_case keys, omitempty
// so pre-#913 records round-trip byte-identically when the fields are unset.
func TestPodRequestsJSONContract(t *testing.T) {
	t.Parallel()
	b := []byte(`{"cpu_millis":2050,"mem_bytes":4589934592,"ephemeral_bytes":8589934592}`)
	var pr PodRequests
	if err := json.Unmarshal(b, &pr); err != nil {
		t.Fatal(err)
	}
	if pr.CPUMillis != 2050 || pr.MemBytes != 4589934592 || pr.EphemeralBytes != 8589934592 {
		t.Fatalf("PodRequests = %+v, want the wire values", pr)
	}
	out, err := json.Marshal(&pr)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != string(b) {
		t.Fatalf("re-marshal = %s, want %s", out, b)
	}

	// omitempty: unset fields never appear on the wire, so archives and
	// metadata rows from before #913 stay shape-stable.
	meta := Metadata{SessionID: "s"}
	out, err = json.Marshal(&meta)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"pod_requests", "active_sec", "resumed_at"} {
		if got := string(out); !jsonHasNoKey(got, key) {
			t.Fatalf("metadata JSON %s unexpectedly contains %q", got, key)
		}
	}
}

func jsonHasNoKey(js, key string) bool {
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(js), &m); err != nil {
		return false
	}
	_, ok := m[key]
	return !ok
}
