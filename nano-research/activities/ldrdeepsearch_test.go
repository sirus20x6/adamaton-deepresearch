package activities

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/testsuite"
)

// TestLDRDeepSearch_HappyPath exercises the full lifecycle against a
// httptest.Server: POST /research/api/start -> GET /research/api/status/{id}
// (returning completed on the first poll) -> GET /api/report/{id}. We
// only assert the fields the activity is contractually obligated to
// surface (ResearchID, Summary, ElapsedMs > 0), not the exact pass-through
// shape of sources / findings — those are byte-for-byte from the upstream
// JSON and verifying them adds nothing.
func TestLDRDeepSearch_HappyPath(t *testing.T) {
	const wantRID = "abc"

	mux := http.NewServeMux()
	mux.HandleFunc("/research/api/start", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("start: want POST, got %s", r.Method)
		}
		if got := r.Header.Get("X-LDR-API-Key"); got != "test-key" {
			t.Errorf("start: missing/incorrect X-LDR-API-Key header: %q", got)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("start: decode body: %v", err)
		}
		if q, _ := body["query"].(string); !strings.Contains(q, "test query") {
			t.Errorf("start: query not threaded: %v", body["query"])
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"research_id": wantRID})
	})
	mux.HandleFunc("/research/api/status/"+wantRID, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("status: want GET, got %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":   "completed",
			"progress": 1.0,
		})
	})
	mux.HandleFunc("/api/report/"+wantRID, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("report: want GET, got %s", r.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"summary": "minimal summary text",
			"sources": []map[string]string{
				{"title": "S1", "url": "https://example.test/s1"},
			},
			"findings": []map[string]any{
				{"iteration": 1, "question": "Q1?", "answer": "A1"},
			},
			"iterations": 2,
		})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	deps := &LDRDeepSearchDeps{
		BaseURL:    srv.URL,
		APIKey:     "test-key",
		HTTPClient: &http.Client{Timeout: 30 * time.Second},
		Logger:     logrus.New(),
	}

	// Temporal's ActivityEnvironment provides the activity context
	// needed by activity.RecordHeartbeat. Without it the heartbeat call
	// panics ("Not an activity context").
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(deps.LDRDeepSearch)

	// Use a relatively long activity timeout so the 5s poll fires once
	// reliably; the test server completes on the first poll so the wall
	// time is bounded by `pollEvery` (5s).
	val, err := env.ExecuteActivity(deps.LDRDeepSearch, LDRDeepSearchInput{
		RunID:   uuid.New(),
		Query:   "test query",
		Timeout: 60 * time.Second,
	})
	if err != nil {
		t.Fatalf("LDRDeepSearch: %v", err)
	}
	var out LDRDeepSearchOutput
	if err := val.Get(&out); err != nil {
		t.Fatalf("decode activity result: %v", err)
	}
	if out.ResearchID != wantRID {
		t.Errorf("ResearchID: want %q, got %q", wantRID, out.ResearchID)
	}
	if out.Summary != "minimal summary text" {
		t.Errorf("Summary: want %q, got %q", "minimal summary text", out.Summary)
	}
	if out.ElapsedMs <= 0 {
		t.Errorf("ElapsedMs: want > 0, got %d", out.ElapsedMs)
	}
	if out.LDRIterations != 2 {
		t.Errorf("LDRIterations: want 2, got %d", out.LDRIterations)
	}
	if len(out.Sources) != 1 || out.Sources[0].URL != "https://example.test/s1" {
		t.Errorf("Sources: unexpected: %+v", out.Sources)
	}
	if len(out.Findings) != 1 || out.Findings[0].Question != "Q1?" {
		t.Errorf("Findings: unexpected: %+v", out.Findings)
	}
}
