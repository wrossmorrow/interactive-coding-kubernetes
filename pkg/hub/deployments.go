package hub

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// Deployment statuses accepted on POST /internal/deployments (issue #496).
// Anything else is rejected: the store keeps deployer-supplied state
// verbatim, so the vocabulary is pinned at the ingest boundary.
const (
	DeploymentStatusDeploying  = "deploying"
	DeploymentStatusVerified   = "verified"
	DeploymentStatusFailed     = "failed"
	DeploymentStatusRolledBack = "rolled_back"
)

// maxDeploymentRequestBodyBytes bounds a single POST /internal/deployments
// record: a record is a small JSON object plus a capped check list, so a
// 1 MiB cap is generous and keeps the bounded-read pattern cheap.
const maxDeploymentRequestBodyBytes = 1 << 20

// maxDeploymentCheckHistory caps the retained per-record check history:
// checks older than the most recent N are dropped on merge, so a long-lived
// record cannot accumulate unbounded check payloads.
const maxDeploymentCheckHistory = 200

// boardDeploymentsPerRepoCap bounds the per-repo deployment summaries
// embedded in GET /api/board (newest-first).
const boardDeploymentsPerRepoCap = 10

// DeploymentCheck is one health check recorded against a deployment (issue
// #496).
type DeploymentCheck struct {
	Name       string `json:"name"`
	OK         bool   `json:"ok"`
	DurationMS int64  `json:"duration_ms"`
	Message    string `json:"message,omitempty"`
}

// DeploymentRecord is the hub-facing DTO for one post-release deployment
// (issue #496): the CI-agnostic record any deployer posts to
// POST /internal/deployments after a release, keyed by (repo, tag,
// environment). Timestamps are RFC3339 (UTC) strings, matching the
// sessions.Metadata convention.
type DeploymentRecord struct {
	Repo         string            `json:"repo"`
	Tag          string            `json:"tag"`
	Version      string            `json:"version,omitempty"`
	Environment  string            `json:"environment"`
	Status       string            `json:"status"`
	RunURL       string            `json:"run_url,omitempty"`
	HelmRevision int               `json:"helm_revision,omitempty"`
	Checks       []DeploymentCheck `json:"checks,omitempty"`
	StartedAt    string            `json:"started_at,omitempty"`
	EndedAt      string            `json:"ended_at,omitempty"`
	UpdatedAt    string            `json:"updated_at"`
}

// validDeploymentStatus reports whether s is one of the four accepted
// deployment statuses.
func validDeploymentStatus(s string) bool {
	return slices.Contains([]string{
		DeploymentStatusDeploying,
		DeploymentStatusVerified,
		DeploymentStatusFailed,
		DeploymentStatusRolledBack,
	}, s)
}

// mergeDeploymentRecord applies the ingest merge rules to an incoming
// record over the existing one (nil when absent): unset scalars fall back
// to the persisted value, StartedAt is sticky — the persisted first-write
// value wins over any incoming started_at (CI deploys typically stamp one
// on every post) — and the incoming checks are appended to the persisted
// check history (bounded by maxDeploymentCheckHistory, oldest dropped).
// UpdatedAt is always stamped with now.
func mergeDeploymentRecord(existing *DeploymentRecord, in DeploymentRecord, now string) DeploymentRecord {
	out := in
	out.UpdatedAt = now
	out.StartedAt = in.StartedAt
	if existing != nil && existing.StartedAt != "" {
		out.StartedAt = existing.StartedAt
	}
	if out.StartedAt == "" {
		out.StartedAt = now
	}
	if existing != nil {
		if out.Version == "" {
			out.Version = existing.Version
		}
		if out.RunURL == "" {
			out.RunURL = existing.RunURL
		}
		if out.HelmRevision == 0 {
			out.HelmRevision = existing.HelmRevision
		}
		checks := make([]DeploymentCheck, 0, len(existing.Checks)+len(in.Checks))
		checks = append(checks, existing.Checks...)
		checks = append(checks, in.Checks...)
		if len(checks) > maxDeploymentCheckHistory {
			checks = checks[len(checks)-maxDeploymentCheckHistory:]
		}
		out.Checks = checks
	}
	return out
}

// handleInternalDeployment accepts post-release deployment records posted
// by CI (or a human) after a release (issue #496), authenticated with the
// dedicated DeploymentIngestToken bearer secret — fail-closed exactly like
// handleInternalArchive: an empty configured token rejects everything
// (feature inert by default), and the comparison is constant-time. The
// record is validated (repo + tag required, environment required, status
// must be one of the four known values), the body is bounded, upserted on
// (repo, tag, environment) with appended check history (mergeDeployment-
// Record, under one atomic store critical section via
// DeploymentStore.Update), and on accept published as a deployment_updated
// event (Repo-scoped, payload = a {"type":"deployment_updated",
// "deployment":{…}} envelope, matching the session_updated shape SSE
// consumers dispatch on) on the hub event log so it rides the existing
// GET /api/hub/events SSE replay.
func (s *Server) handleInternalDeployment(w http.ResponseWriter, r *http.Request) {
	if s.deploymentIngestToken == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "deployment ingest not configured"})
		return
	}
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if subtle.ConstantTimeCompare([]byte(got), []byte(s.deploymentIngestToken)) != 1 {
		writeJSON(w, http.StatusUnauthorized, map[string]any{"success": false, "error": "unauthorized"})
		return
	}
	if s.deployments == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"success": false, "error": "deployment store not configured"})
		return
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, maxDeploymentRequestBodyBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "read body: " + err.Error()})
		return
	}
	if int64(len(raw)) > maxDeploymentRequestBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"success": false, "error": "body exceeds cap"})
		return
	}
	var rec DeploymentRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "invalid json body: " + err.Error()})
		return
	}
	rec.Repo = strings.TrimSpace(rec.Repo)
	rec.Tag = strings.TrimSpace(rec.Tag)
	rec.Environment = strings.TrimSpace(rec.Environment)
	rec.Status = strings.TrimSpace(rec.Status)
	if rec.Repo == "" || rec.Tag == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "repo and tag are required"})
		return
	}
	if rec.Environment == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "environment is required"})
		return
	}
	if !validDeploymentStatus(rec.Status) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"success": false, "error": "unknown status: " + rec.Status})
		return
	}

	now := time.Now().UTC().Format(time.RFC3339)
	// The whole load-merge-save runs inside one store critical section
	// (DeploymentStore.Update), so two concurrent posts for the same
	// (repo, tag, environment) key cannot clobber each other's appended
	// check entries (lost update).
	var merged DeploymentRecord
	err = s.deployments.Update(r.Context(), rec.Repo, rec.Tag, rec.Environment, func(existing []byte) ([]byte, error) {
		var prior *DeploymentRecord
		if len(existing) > 0 {
			var ex DeploymentRecord
			// A corrupt persisted record must not wedge the merge: treat it
			// as absent and let the incoming record supersede it.
			if err := json.Unmarshal(existing, &ex); err == nil {
				prior = &ex
			}
		}
		m := mergeDeploymentRecord(prior, rec, now)
		data, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		merged = m
		return data, nil
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "save deployment: " + err.Error()})
		return
	}
	// handleHubEvents writes only ev.Payload as the SSE data: line, so
	// consumers dispatch on the payload's own "type" field: carry the same
	// {"type": …, …} discriminator every other hub event embeds.
	deployEvent, merr := json.Marshal(map[string]any{"type": "deployment_updated", "deployment": merged})
	if merr != nil {
		log.Printf("deployment_updated: marshal event payload: %v", merr)
	} else {
		s.publishEvent(events.Event{Type: "deployment_updated", Repo: merged.Repo, Payload: deployEvent})
	}
	writeJSON(w, http.StatusOK, map[string]any{"success": true, "deployment": merged})
}

// listDeploymentRecords reads the deployment records for repo ("" = all),
// sorted newest-Updated-at first.
func (s *Server) listDeploymentRecords(ctx context.Context, repo string) ([]DeploymentRecord, error) {
	docs, err := s.deployments.List(ctx, repo)
	if err != nil {
		return nil, err
	}
	records := make([]DeploymentRecord, 0, len(docs))
	for _, d := range docs {
		var rec DeploymentRecord
		if err := json.Unmarshal(d.Doc, &rec); err != nil {
			continue // a corrupt record must not wedge the whole list
		}
		records = append(records, rec)
	}
	sort.SliceStable(records, func(i, j int) bool { return records[i].UpdatedAt > records[j].UpdatedAt })
	return records, nil
}

// handleListDeployments answers GET /api/deployments?repo=… on the public
// (auth-gated) mux (issue #496). Without a configured store the surface is
// disabled: the endpoint answers 200 with enabled=false and an empty list —
// never 502 — so the UI cleanly latches the Flow deploy node closed instead
// of retrying against a persistent failure (same soft-disable convention as
// GET /api/k8s-events).
func (s *Server) handleListDeployments(w http.ResponseWriter, r *http.Request) {
	if s.deployments == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "deployments": []DeploymentRecord{}})
		return
	}
	repo := strings.TrimSpace(r.URL.Query().Get("repo"))
	records, err := s.listDeploymentRecords(r.Context(), repo)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"success": false, "error": "list deployments: " + err.Error()})
		return
	}
	if records == nil {
		records = []DeploymentRecord{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "deployments": records})
}

// DeploymentSummary is the compact per-record deployment summary embedded
// in GET /api/board, so the Flow view stays a single fetch (issue #496).
type DeploymentSummary struct {
	Tag         string `json:"tag"`
	Environment string `json:"environment"`
	Status      string `json:"status"`
	Version     string `json:"version,omitempty"`
	RunURL      string `json:"run_url,omitempty"`
	UpdatedAt   string `json:"updated_at,omitempty"`
}

// deploymentSummaries groups records (newest-first, as returned by
// listDeploymentRecords) per repo, capped at boardDeploymentsPerRepoCap per
// repo. Returns nil when nothing is recorded so the board response omits
// the key entirely.
func deploymentSummaries(records []DeploymentRecord) map[string][]DeploymentSummary {
	if len(records) == 0 {
		return nil
	}
	out := map[string][]DeploymentSummary{}
	for _, rec := range records {
		list := out[rec.Repo]
		if len(list) >= boardDeploymentsPerRepoCap {
			continue
		}
		out[rec.Repo] = append(list, DeploymentSummary{
			Tag:         rec.Tag,
			Environment: rec.Environment,
			Status:      rec.Status,
			Version:     rec.Version,
			RunURL:      rec.RunURL,
			UpdatedAt:   rec.UpdatedAt,
		})
	}
	return out
}

// boardDeployments is the fail-open per-repo deployment summary for
// handleBoard: nil (key omitted) when the store is unconfigured, empty, or
// the read fails (logged, never fatal — the board must stay a single
// successful fetch).
func (s *Server) boardDeployments(ctx context.Context) map[string][]DeploymentSummary {
	if s.deployments == nil {
		return nil
	}
	records, err := s.listDeploymentRecords(ctx, "")
	if err != nil {
		log.Printf("board: deployment summaries: %v", err)
		return nil
	}
	return deploymentSummaries(records)
}
