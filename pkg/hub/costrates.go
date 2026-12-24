// coercerates: hub-wide cost-estimation rate table (issue #872, Users &
// Settings Phase 3 PR 3.1 of docs/notes/users-and-settings.md). The rate
// table lives in hub_settings under the "cost_rates" key (state.SettingsStore)
// and is applied at read/render time over the existing session telemetry —
// zero migrations to sessions/tasks/jobs, no writes back to any telemetry
// row. The settings UI (#settings) edits it; Metrics, Factory cards, and
// Flow derive LLM $ vs Compute $ rollups from it.
//
// Tokens-map shape consumed by the rollups (pinned here so the rate keys and
// the usage keys are defined once):
//
//   - sessions.Metadata.Tokens (pkg/sessions/types.go) is the metadata.json
//     "tokens" map: { "input", "output", "cacheRead", "cacheWrite", "total" }
//     with numeric (JSON number) token counts, keyed by the same camelCase
//     usage fields pi's get_session_stats reports (sessions.TokensFromStats
//     copies stats["tokens"] verbatim; testdata/fake-pi.mjs emits exactly
//     these keys).
//   - Board card stats.tokens (pkg/hub/board_types.go BoardStats) is the
//     map[string]float64 rollup of those per-session maps (rollupTokens).
//   - Model rates are keyed by the pi model id (piconfig ModelSpec.ID /
//     piModelCost's models.json id), with the reserved "default" key used
//     when a session's model has no explicit entry. The usage keys within
//     each ModelTokenRates (input/output/cacheRead/cacheWrite) mirror
//     piModelCost's shape so a rates entry can be pasted into a models.json
//     cost block.
package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// SettingKeyCostRates is the hub_settings key holding the cost-estimation
// rate table.
const SettingKeyCostRates = "cost_rates"

// ModelTokenRates is one model's LLM rates in USD per 1M tokens, keyed to
// match piModelCost (pkg/piconfig/models.go) so an entry can be pasted into
// a models.json cost block. The usage keys mirror the tokens-map usage keys
// the rollups consume (input/output/cacheRead/cacheWrite).
type ModelTokenRates struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cacheRead"`
	CacheWrite float64 `json:"cacheWrite"`
}

// ComputeRates is the sandbox compute rate table (issue #914): GKE Autopilot
// bills a sandbox as pod resource requests × pod-running lifetime across
// every pod container (agent + envoy / decision-point / github-auth
// sidecars), so the UI rollups price the reservation: the resolved pod
// requests (sessions.Metadata.pod_requests, else DefaultPodRequests, else
// the size-preset fallback) × the pod-running lifetime (sessions.Metadata
// active_sec + the open interval). CPUPerHour/GBPerHour/EphemeralGBPerHour
// price the CPU / memory / ephemeral-storage dimensions of that reservation;
// the telemetry-derived cpu_sec / peak_mem_bytes survive only as the
// secondary utilization detail.
type ComputeRates struct {
	CPUPerHour float64 `json:"cpuPerHour"`
	GBPerHour  float64 `json:"gbPerHour"`
	// EphemeralGBPerHour is the USD per GB-hour rate of the pod's
	// ephemeral-storage request. 0 (the default) leaves the ephemeral
	// dimension of the reservation bill unpriced.
	EphemeralGBPerHour float64 `json:"ephemeralGbPerHour"`
	// DefaultPodRequests is the per-kind pod-request fallback used when a
	// session's metadata carries no exact pod_requests stamp (historical and
	// ARC/CI sessions the hub stamped before the stamp existed): keyed by
	// session kind (write-branch, suggest, review, release-draft,
	// interactive, planner, analyst) with the reserved
	// DefaultPodRequestsKindKey applied when the session's kind has no
	// entry. Values use the same shape as sessions.Metadata.PodRequests.
	// A nil/missing map means every unstamped session falls back to the
	// UI-side size-preset requests.
	DefaultPodRequests map[string]sessions.PodRequests `json:"defaultPodRequests,omitempty"`
}

// DefaultPodRequestsKindKey is the reserved DefaultPodRequests key applied
// when a session's kind has no explicit pod-request fallback entry.
const DefaultPodRequestsKindKey = "default"

// CostRates is the full hub_settings "cost_rates" value.
type CostRates struct {
	// Models maps a pi model id (piconfig ModelSpec.ID) to its per-1M-token
	// rates. The reserved key DefaultModelRateKey applies to sessions whose
	// model has no explicit entry.
	Models  map[string]ModelTokenRates `json:"models"`
	Compute ComputeRates               `json:"compute"`
}

// DefaultModelRateKey is the reserved Models key applied when a session's
// model id has no explicit rate entry.
const DefaultModelRateKey = "default"

// DefaultCostRates returns the sensible-default rate table: a mid-tier
// assistant price point for LLM tokens and rough cloud on-demand compute
// pricing. Admins override via PUT /api/settings/cost-rates; the settings
// UI's reset action restores exactly this table.
func DefaultCostRates() CostRates {
	return CostRates{
		Models: map[string]ModelTokenRates{
			DefaultModelRateKey: {Input: 3.0, Output: 15.0, CacheRead: 0.30, CacheWrite: 3.75},
		},
		Compute: ComputeRates{CPUPerHour: 0.05, GBPerHour: 0.005},
	}
}

// Validate checks the rate table: model keys are non-empty after trim, no
// rate is negative or non-finite, the compute rates (including the ephemeral
// dimension) are non-negative, and every defaultPodRequests entry has a
// non-empty key after trim and non-negative request values.
func (c CostRates) Validate() error {
	for k, r := range c.Models {
		if strings.TrimSpace(k) == "" {
			return errors.New("cost_rates: model rate keys must be non-empty")
		}
		for _, v := range []float64{r.Input, r.Output, r.CacheRead, r.CacheWrite} {
			if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
				return fmt.Errorf("cost_rates: rates for model %q must be finite and >= 0", k)
			}
		}
	}
	if math.IsNaN(c.Compute.CPUPerHour) || math.IsInf(c.Compute.CPUPerHour, 0) || c.Compute.CPUPerHour < 0 {
		return errors.New("cost_rates: compute cpuPerHour must be finite and >= 0")
	}
	if math.IsNaN(c.Compute.GBPerHour) || math.IsInf(c.Compute.GBPerHour, 0) || c.Compute.GBPerHour < 0 {
		return errors.New("cost_rates: compute gbPerHour must be finite and >= 0")
	}
	if math.IsNaN(c.Compute.EphemeralGBPerHour) || math.IsInf(c.Compute.EphemeralGBPerHour, 0) || c.Compute.EphemeralGBPerHour < 0 {
		return errors.New("cost_rates: compute ephemeralGbPerHour must be finite and >= 0")
	}
	for k, pr := range c.Compute.DefaultPodRequests {
		if strings.TrimSpace(k) == "" {
			return errors.New("cost_rates: defaultPodRequests keys must be non-empty")
		}
		if pr.CPUMillis < 0 || pr.MemBytes < 0 || pr.EphemeralBytes < 0 {
			return fmt.Errorf("cost_rates: defaultPodRequests[%q] requests must be >= 0", k)
		}
	}
	return nil
}

// Normalize trims model rate keys and defaultPodRequests kind keys (and
// rejects a key that trims to empty), returning a fresh table. An empty
// Models map gains the reserved "default" key from DefaultCostRates so a
// stored table can never price every session at $0 by accident. A nil
// DefaultPodRequests map stays nil (the UI's size-preset fallback covers
// unstamped sessions); a stored table predating issue #914 (no
// ephemeralGbPerHour / defaultPodRequests keys) unmarshals to the zero
// defaults unchanged.
func (c CostRates) Normalize() CostRates {
	models := make(map[string]ModelTokenRates, len(c.Models)+1)
	for k, r := range c.Models {
		models[strings.TrimSpace(k)] = r
	}
	if _, ok := models[DefaultModelRateKey]; !ok {
		models[DefaultModelRateKey] = DefaultCostRates().Models[DefaultModelRateKey]
	}
	c.Models = models
	if c.Compute.DefaultPodRequests != nil {
		requests := make(map[string]sessions.PodRequests, len(c.Compute.DefaultPodRequests))
		for k, pr := range c.Compute.DefaultPodRequests {
			requests[strings.TrimSpace(k)] = pr
		}
		c.Compute.DefaultPodRequests = requests
	}
	return c
}

// ratesFor returns the rates for a pi model id, falling back to the
// reserved "default" key.
func (c CostRates) ratesFor(modelID string) ModelTokenRates {
	if r, ok := c.Models[modelID]; ok {
		return r
	}
	return c.Models[DefaultModelRateKey]
}

// loadCostRates reads the stored "cost_rates" table, falling back to
// DefaultCostRates when unset or corrupt (a corrupt row logs a warning and
// never blocks the read surface).
func (s *Server) loadCostRates(ctx context.Context) (CostRates, string, time.Time, error) {
	setting, err := s.settings.GetSetting(ctx, SettingKeyCostRates)
	if err != nil {
		if errors.Is(err, state.ErrSettingNotFound) {
			return DefaultCostRates(), "", time.Time{}, nil
		}
		return CostRates{}, "", time.Time{}, err
	}
	var rates CostRates
	if err := json.Unmarshal(setting.Value, &rates); err != nil {
		log.Printf("WARNING: hub_settings %q is not a valid cost_rates table (%v); using defaults", SettingKeyCostRates, err)
		return DefaultCostRates(), setting.UpdatedBy, setting.UpdatedAt, nil
	}
	return rates.Normalize(), setting.UpdatedBy, setting.UpdatedAt, nil
}

// handleGetCostRates serves GET /api/settings/cost-rates: the effective rate
// table (stored or defaults) plus the defaults themselves (the settings UI's
// reset action re-submits them) and last-write provenance. Readable by any
// authenticated caller.
func (s *Server) handleGetCostRates(w http.ResponseWriter, r *http.Request) {
	rates, updatedBy, updatedAt, err := s.loadCostRates(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "settings store error"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"success":    true,
		"cost_rates": rates,
		"defaults":   DefaultCostRates(),
		"updated_by": updatedBy,
		"updated_at": updatedAt,
		"is_default": updatedBy == "" && updatedAt.IsZero(),
	})
}

// handlePutCostRates serves PUT /api/settings/cost-rates: strictly
// admin-gated through the Phase 2 requireUserAdmin gate (same UserStore
// UserRole the /api/admin/users surface uses — 403 for everyone else,
// including readonly and member callers). The submitted table is normalized
// and validated before it is persisted; nothing is ever written back to
// sessions/tasks/jobs rows — rates apply at read/render time only.
func (s *Server) handlePutCostRates(w http.ResponseWriter, r *http.Request) {
	caller, ok := s.requireUserAdmin(w, r)
	if !ok {
		return
	}
	var rates CostRates
	if err := json.NewDecoder(r.Body).Decode(&rates); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid JSON body"})
		return
	}
	rates = rates.Normalize()
	if err := rates.Validate(); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": err.Error()})
		return
	}
	value, err := json.Marshal(rates)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "settings store error"})
		return
	}
	if err := s.settings.PutSetting(r.Context(), SettingKeyCostRates, value, caller.User); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "settings store error"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "cost_rates": rates})
}
