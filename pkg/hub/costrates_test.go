package hub_test

import (
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Cost-rates settings API tests (issue #872, Phase 3 PR 3.1). Reuses the
// shared newRoleTestServer seed: alice (admin), bob (member), carol
// (readonly) — all bootstrap provenance.

// newRoleTestServerWithSettings mirrors newRoleTestServer with an injected
// state.SettingsStore (the injected-store persistence path under test).
func newRoleTestServerWithSettings(t *testing.T, settings state.SettingsStore) (*hub.Server, *state.MemoryUserStore) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	users := state.NewMemoryUserStore()
	for _, tc := range []struct {
		login string
		role  state.UserRole
	}{
		{"alice", state.UserRoleAdmin},
		{"bob", state.UserRoleMember},
		{"carol", state.UserRoleReadOnly},
	} {
		if _, err := users.CreateUser(t.Context(), &state.User{GitHubLogin: tc.login, Role: tc.role, AddedBy: "bootstrap"}); err != nil {
			t.Fatal(err)
		}
	}
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{
		Store:                 store,
		Spawner:               spawner,
		Users:                 users,
		Settings:              settings,
		Auth:                  hub.AuthConfig{Mode: "proxy-headers"},
		InternalDispatchToken: "dispatch-role-test-token",
	})
	return srv, users
}

func costRatesGet(t *testing.T, h http.Handler, user string) *httptest.ResponseRecorder {
	t.Helper()
	return doAdminUsers(t, h, http.MethodGet, "/api/settings/cost-rates", user, "")
}

func costRatesPut(t *testing.T, h http.Handler, user, body string) *httptest.ResponseRecorder {
	t.Helper()
	return doAdminUsers(t, h, http.MethodPut, "/api/settings/cost-rates", user, body)
}

// TestCostRatesReadGate pins the read surface: any authenticated caller
// (admin, member, readonly) reads the effective rate table; unauthenticated
// callers never reach the handler.
func TestCostRatesReadGate(t *testing.T) {
	t.Parallel()
	srv, _ := newRoleTestServer(t)
	h := srv.Routes()

	for _, user := range []string{"alice", "bob", "carol"} {
		rec := costRatesGet(t, h, user)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/settings/cost-rates as %q status = %d, want 200 (body=%s)", user, rec.Code, rec.Body.String())
		}
		var out struct {
			Success   bool          `json:"success"`
			CostRates hub.CostRates `json:"cost_rates"`
			Defaults  hub.CostRates `json:"defaults"`
			IsDefault bool          `json:"is_default"`
			UpdatedBy string        `json:"updated_by"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if !out.Success || !out.IsDefault {
			t.Fatalf("GET as %q payload = %+v, want success + is_default", user, out)
		}
		// Unconfigured store serves the sensible defaults.
		def := hub.DefaultCostRates()
		if !reflect.DeepEqual(out.CostRates.Compute, def.Compute) {
			t.Fatalf("GET as %q compute rates = %+v, want defaults %+v", user, out.CostRates.Compute, def.Compute)
		}
		if r := out.CostRates.Models[hub.DefaultModelRateKey]; r != def.Models[hub.DefaultModelRateKey] {
			t.Fatalf("GET as %q default model rates = %+v, want %+v", user, r, def.Models[hub.DefaultModelRateKey])
		}
	}
	if rec := costRatesGet(t, h, ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("GET /api/settings/cost-rates unauthenticated status = %d, want 401", rec.Code)
	}
}

// TestCostRatesWriteGate pins the strict admin gate on PUT: member,
// readonly, unknown, and unauthenticated callers get 403; only the
// store-resolved admin writes. A successful write round-trips through GET
// and records the admin's login as updated_by.
func TestCostRatesWriteGate(t *testing.T) {
	t.Parallel()
	srv, _ := newRoleTestServer(t)
	h := srv.Routes()

	custom := `{"models":{"model-alpha":{"input":1,"output":2,"cacheRead":0.1,"cacheWrite":1.25},"default":{"input":3,"output":15,"cacheRead":0.3,"cacheWrite":3.75}},"compute":{"cpuPerHour":0.1,"gbPerHour":0.01}}`
	for _, user := range []string{"bob", "carol", "dave"} {
		if rec := costRatesPut(t, h, user, custom); rec.Code != http.StatusForbidden {
			t.Fatalf("PUT /api/settings/cost-rates as %q status = %d, want 403 (body=%s)", user, rec.Code, rec.Body.String())
		}
	}
	if rec := costRatesPut(t, h, "", custom); rec.Code != http.StatusUnauthorized {
		t.Fatalf("PUT /api/settings/cost-rates unauthenticated status = %d, want 401", rec.Code)
	}
	// Malformed JSON from an admin is a 400, not a panic or 500.
	if rec := costRatesPut(t, h, "alice", `{`); rec.Code != http.StatusBadRequest {
		t.Fatalf("PUT malformed status = %d, want 400", rec.Code)
	}
	// Negative rates are rejected (400) and not persisted.
	if rec := costRatesPut(t, h, "alice", `{"compute":{"cpuPerHour":-1}}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("PUT negative rate status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
	}

	if rec := costRatesPut(t, h, "alice", custom); rec.Code != http.StatusOK {
		t.Fatalf("PUT as alice status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	rec := costRatesGet(t, h, "bob")
	var out struct {
		CostRates hub.CostRates `json:"cost_rates"`
		IsDefault bool          `json:"is_default"`
		UpdatedBy string        `json:"updated_by"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.IsDefault || out.UpdatedBy != "alice" {
		t.Fatalf("GET after PUT = %+v, want stored table with updated_by alice", out)
	}
	if r := out.CostRates.Models["model-alpha"]; r.Output != 2 || r.CacheWrite != 1.25 {
		t.Fatalf("GET after PUT model-alpha rates = %+v, want the submitted table", r)
	}
	if out.CostRates.Compute.CPUPerHour != 0.1 || out.CostRates.Compute.GBPerHour != 0.01 {
		t.Fatalf("GET after PUT compute rates = %+v, want 0.1/0.01", out.CostRates.Compute)
	}
}

// TestCostRatesNormalizeDefault pins the normalization: a stored table
// without the reserved "default" model key gains the default rates, so no
// session can price at $0 by accident; keys are trimmed.
func TestCostRatesNormalizeDefault(t *testing.T) {
	t.Parallel()
	srv, _ := newRoleTestServer(t)
	h := srv.Routes()

	rec := costRatesPut(t, h, "alice", `{"models":{" model-x ":{"input":2}},"compute":{"cpuPerHour":0}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	var out struct {
		CostRates hub.CostRates `json:"cost_rates"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	def := hub.DefaultCostRates()
	if _, ok := out.CostRates.Models[hub.DefaultModelRateKey]; !ok {
		t.Fatalf("normalized models missing %q: %+v", hub.DefaultModelRateKey, out.CostRates.Models)
	}
	if out.CostRates.Models[hub.DefaultModelRateKey] != def.Models[hub.DefaultModelRateKey] {
		t.Fatalf("injected default rates = %+v, want %+v", out.CostRates.Models[hub.DefaultModelRateKey], def.Models[hub.DefaultModelRateKey])
	}
	if _, ok := out.CostRates.Models["model-x"]; !ok {
		t.Fatalf("normalized models missing trimmed key model-x: %+v", out.CostRates.Models)
	}
}

// TestCostRatesLegacyBackwardCompat pins the issue #914 backward
// compatibility: a stored cost_rates table predating the reservation fields
// (no ephemeralGbPerHour / defaultPodRequests keys) unmarshals to the zero
// defaults, and Normalize keeps a nil defaultPodRequests map nil.
func TestCostRatesLegacyBackwardCompat(t *testing.T) {
	t.Parallel()
	var rates hub.CostRates
	legacy := `{"models":{"default":{"input":3,"output":15}},"compute":{"cpuPerHour":0.05,"gbPerHour":0.005}}`
	if err := json.Unmarshal([]byte(legacy), &rates); err != nil {
		t.Fatal(err)
	}
	if rates.Compute.EphemeralGBPerHour != 0 || rates.Compute.DefaultPodRequests != nil {
		t.Fatalf("legacy table = %+v, want zero ephemeral rate and nil defaultPodRequests", rates.Compute)
	}
	norm := rates.Normalize()
	if norm.Compute.DefaultPodRequests != nil {
		t.Fatalf("Normalize materialized a defaultPodRequests map: %+v", norm.Compute.DefaultPodRequests)
	}
	if err := norm.Validate(); err != nil {
		t.Fatalf("Validate on the normalized legacy table: %v", err)
	}
}

// TestCostRatesReservationFields exercises the issue #914 reservation fields
// end to end: an admin PUT with ephemeralGbPerHour + per-kind
// defaultPodRequests round-trips through the settings store with trimmed
// kind keys, and invalid values are rejected with 400.
func TestCostRatesReservationFields(t *testing.T) {
	t.Parallel()
	srv, _ := newRoleTestServer(t)
	h := srv.Routes()

	put := `{"models":{"default":{"input":3,"output":15}},"compute":{"cpuPerHour":0.1,"gbPerHour":0.01,"ephemeralGbPerHour":0.02,"defaultPodRequests":{" write-branch ":{"cpu_millis":2000,"mem_bytes":4294967296,"ephemeral_bytes":8589934592},"default":{"cpu_millis":1000,"mem_bytes":2147483648,"ephemeral_bytes":4294967296}}}}`
	if rec := costRatesPut(t, h, "alice", put); rec.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	rec := costRatesGet(t, h, "bob")
	var out struct {
		CostRates hub.CostRates `json:"cost_rates"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.CostRates.Compute.EphemeralGBPerHour != 0.02 {
		t.Fatalf("GET ephemeralGbPerHour = %v, want 0.02", out.CostRates.Compute.EphemeralGBPerHour)
	}
	wb, ok := out.CostRates.Compute.DefaultPodRequests["write-branch"]
	if !ok || wb.CPUMillis != 2000 || wb.MemBytes != 4294967296 || wb.EphemeralBytes != 8589934592 {
		t.Fatalf("GET defaultPodRequests[write-branch] = %+v (ok=%v), want the trimmed-key entry", wb, ok)
	}
	if _, ok := out.CostRates.Compute.DefaultPodRequests[hub.DefaultPodRequestsKindKey]; !ok {
		t.Fatalf("GET defaultPodRequests missing reserved default key: %+v", out.CostRates.Compute.DefaultPodRequests)
	}

	// Negative ephemeral rate and negative request values are rejected.
	for _, body := range []string{
		`{"compute":{"cpuPerHour":0,"gbPerHour":0,"ephemeralGbPerHour":-1}}`,
		`{"compute":{"cpuPerHour":0,"gbPerHour":0,"defaultPodRequests":{"write-branch":{"cpu_millis":-1}}}}`,
		`{"compute":{"cpuPerHour":0,"gbPerHour":0,"defaultPodRequests":{"  ":{"cpu_millis":1}}}}`,
	} {
		if rec := costRatesPut(t, h, "alice", body); rec.Code != http.StatusBadRequest {
			t.Fatalf("PUT %s status = %d, want 400 (body=%s)", body, rec.Code, rec.Body.String())
		}
	}

	// Validate/Normalize directly: NaN ephemeral rate is rejected, kind keys
	// are trimmed, and nil maps stay nil.
	nan := hub.CostRates{Compute: hub.ComputeRates{EphemeralGBPerHour: math.NaN()}}
	if err := nan.Validate(); err == nil {
		t.Fatal("Validate accepted a NaN ephemeralGbPerHour")
	}
	norm := hub.CostRates{Compute: hub.ComputeRates{
		DefaultPodRequests: map[string]sessions.PodRequests{" review ": {CPUMillis: 500}},
	}}.Normalize()
	if _, ok := norm.Compute.DefaultPodRequests["review"]; !ok {
		t.Fatalf("Normalize did not trim the kind key: %+v", norm.Compute.DefaultPodRequests)
	}
	if err := norm.Validate(); err != nil {
		t.Fatalf("Validate on the trimmed table: %v", err)
	}
}

// TestCostRatesConfiguredStoreRoundTrip pins the injected-store path: a
// caller-supplied state.SettingsStore receives the persisted table under
// the "cost_rates" key with the admin login as updated_by.
func TestCostRatesConfiguredStoreRoundTrip(t *testing.T) {
	t.Parallel()
	settings := state.NewMemorySettingsStore()
	srv, _ := newRoleTestServerWithSettings(t, settings)
	h := srv.Routes()

	if rec := costRatesPut(t, h, "alice", `{"models":{},"compute":{"cpuPerHour":0.25,"gbPerHour":0.02}}`); rec.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	setting, err := settings.GetSetting(t.Context(), hub.SettingKeyCostRates)
	if err != nil {
		t.Fatalf("GetSetting: %v", err)
	}
	if setting.UpdatedBy != "alice" {
		t.Fatalf("updated_by = %q, want alice", setting.UpdatedBy)
	}
	var rates hub.CostRates
	if err := json.Unmarshal(setting.Value, &rates); err != nil {
		t.Fatal(err)
	}
	if rates.Compute.CPUPerHour != 0.25 || rates.Compute.GBPerHour != 0.02 {
		t.Fatalf("persisted compute rates = %+v, want 0.25/0.02", rates.Compute)
	}
	if _, ok := rates.Models[hub.DefaultModelRateKey]; !ok {
		t.Fatalf("persisted models missing default key: %+v", rates.Models)
	}
}
