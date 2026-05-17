package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/activity"
)

// LDRDeepSearchDeps is the activity's dependencies. Constructed once at
// worker startup; the activity instance is registered with the same
// nano-research worker that owns the other activities (see A.9).
type LDRDeepSearchDeps struct {
	BaseURL    string       // e.g. https://ldr.local — from env LDR_BASE_URL
	APIKey     string       // from env LDR_API_KEY; sent as X-LDR-API-Key on every request
	HTTPClient *http.Client // 30s base timeout; per-call ctx deadline dominates
	Logger     logrus.FieldLogger
}

// LDRDeepSearchInput is the activity payload. Topic + iterations are the
// primary control knobs LDR exposes; ContextPrefix is the memory-snippet
// prepend (A.5) — if non-empty, it's prepended to Query with a separator.
type LDRDeepSearchInput struct {
	RunID                 uuid.UUID
	Query                 string
	ContextPrefix         string        // optional, from QueryMemory snippets
	Iterations            int           // default 4 (LDR "aggressive")
	QuestionsPerIteration int           // default 3
	SearchEngines         []string      // default ["searxng"]
	Model                 string        // empty → LDR uses its configured default (Qwen via workstation vLLM)
	Timeout               time.Duration // default 600s (10min)
}

type LDRSource struct {
	Title string `json:"title"`
	URL   string `json:"url"`
}

type LDRFinding struct {
	Iteration int         `json:"iteration"`
	Question  string      `json:"question"`
	Answer    string      `json:"answer"`
	Sources   []LDRSource `json:"sources,omitempty"`
}

// LDRDeepSearchOutput is what the activity returns. Sources + Findings are
// kept reasonably small — LDR typically produces a few dozen of each, well
// under the 2 MB activity payload cap. If it ever balloons, A.3's
// PersistArtifact path handles the bulk persistence to disk; this struct
// just needs the metadata.
type LDRDeepSearchOutput struct {
	ResearchID    string       `json:"research_id"`
	Summary       string       `json:"summary"`
	Sources       []LDRSource  `json:"sources"`
	Findings      []LDRFinding `json:"findings"`
	ElapsedMs     int64        `json:"elapsed_ms"`
	LDRIterations int          `json:"ldr_iterations"`
}

// Activity registration name; A.9 registers the method under this.
const ActLDRDeepSearch = "LDRDeepSearch"

// LDRDeepSearch starts an LDR research job, polls until completion, and
// returns the synthesized result. Activity retry is set at the workflow
// site (3 attempts, 60s initial backoff per A.2).
func (d *LDRDeepSearchDeps) LDRDeepSearch(ctx context.Context, in LDRDeepSearchInput) (LDRDeepSearchOutput, error) {
	if d.BaseURL == "" {
		return LDRDeepSearchOutput{}, errors.New("LDRDeepSearch: BaseURL not configured (LDR_BASE_URL env)")
	}
	if d.APIKey == "" {
		return LDRDeepSearchOutput{}, errors.New("LDRDeepSearch: APIKey not configured (LDR_API_KEY env)")
	}
	if in.Query == "" {
		return LDRDeepSearchOutput{}, errors.New("LDRDeepSearch: Query required")
	}
	if in.Iterations <= 0 {
		in.Iterations = 4
	}
	if in.QuestionsPerIteration <= 0 {
		in.QuestionsPerIteration = 3
	}
	if len(in.SearchEngines) == 0 {
		in.SearchEngines = []string{"searxng"}
	}
	if in.Timeout <= 0 {
		in.Timeout = 600 * time.Second
	}

	query := in.Query
	if in.ContextPrefix != "" {
		query = in.ContextPrefix + "\n\n---\n\n" + in.Query
	}

	startBody := map[string]any{
		"query":                   query,
		"iterations":              in.Iterations,
		"questions_per_iteration": in.QuestionsPerIteration,
		"search_engines":          in.SearchEngines,
	}
	if in.Model != "" {
		startBody["model"] = in.Model
	}

	started := time.Now()
	activity.RecordHeartbeat(ctx, "ldr.starting", in.Query)

	// Start
	var startResp struct {
		ResearchID string `json:"research_id"`
	}
	if err := d.postJSON(ctx, "/research/api/start", startBody, &startResp); err != nil {
		return LDRDeepSearchOutput{}, fmt.Errorf("start: %w", err)
	}
	if startResp.ResearchID == "" {
		return LDRDeepSearchOutput{}, errors.New("LDRDeepSearch: empty research_id from /start")
	}
	rid := startResp.ResearchID

	d.Logger.WithFields(logrus.Fields{
		"run_id": in.RunID, "research_id": rid,
	}).Info("LDR research started")

	// Poll
	deadline := started.Add(in.Timeout)
	pollEvery := 5 * time.Second
	for {
		select {
		case <-ctx.Done():
			return LDRDeepSearchOutput{}, ctx.Err()
		case <-time.After(pollEvery):
		}
		if time.Now().After(deadline) {
			return LDRDeepSearchOutput{}, fmt.Errorf("LDRDeepSearch: timeout after %s", in.Timeout)
		}
		var status struct {
			Status   string  `json:"status"`
			Progress float64 `json:"progress"`
		}
		if err := d.getJSON(ctx, "/research/api/status/"+rid, &status); err != nil {
			// Transient errors during polling are common; log & retry instead of failing the activity.
			d.Logger.WithError(err).Warn("LDR status poll error; will retry")
			continue
		}
		activity.RecordHeartbeat(ctx, "ldr.polling", rid, status.Status, status.Progress)
		if status.Status == "completed" {
			break
		}
		if status.Status == "failed" || status.Status == "error" {
			return LDRDeepSearchOutput{}, fmt.Errorf("LDR research %s reported status=%s", rid, status.Status)
		}
		// Else status in {pending, running, in_progress, ...} — keep polling.
	}

	// Fetch report
	var report struct {
		Summary    string       `json:"summary"`
		Sources    []LDRSource  `json:"sources"`
		Findings   []LDRFinding `json:"findings"`
		Iterations int          `json:"iterations"`
	}
	if err := d.getJSON(ctx, "/api/report/"+rid, &report); err != nil {
		return LDRDeepSearchOutput{}, fmt.Errorf("fetch report: %w", err)
	}

	return LDRDeepSearchOutput{
		ResearchID:    rid,
		Summary:       report.Summary,
		Sources:       report.Sources,
		Findings:      report.Findings,
		ElapsedMs:     time.Since(started).Milliseconds(),
		LDRIterations: report.Iterations,
	}, nil
}

// postJSON / getJSON: thin helpers using d.HTTPClient + d.APIKey header.
func (d *LDRDeepSearchDeps) postJSON(ctx context.Context, path string, body any, into any) error {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, "POST", d.BaseURL+path, rdr)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-LDR-API-Key", d.APIKey)
	resp, err := d.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("LDR %s %s -> %d: %s", "POST", path, resp.StatusCode, string(b))
	}
	if into == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(into)
}

func (d *LDRDeepSearchDeps) getJSON(ctx context.Context, path string, into any) error {
	req, err := http.NewRequestWithContext(ctx, "GET", d.BaseURL+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-LDR-API-Key", d.APIKey)
	resp, err := d.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("LDR %s %s -> %d: %s", "GET", path, resp.StatusCode, string(b))
	}
	return json.NewDecoder(resp.Body).Decode(into)
}
