// Package skillrae is a thin HTTP client for the skills-rae service's
// /v1/rae/compile endpoint. We inline the client (rather than importing
// delegator/skillsclient) to avoid pulling delegator's whole dep graph
// — the wire surface is small and stable.
package skillrae

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/sirus20x6/adamaton-core/tracectx"
)

// Client posts to skills-rae:7376/v1/rae/compile. BaseURL empty disables
// the client; Compile returns ("", nil) so the caller skips injection
// silently.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func New(baseURL string) *Client {
	return &Client{
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    tracectx.Client(15 * time.Second),
	}
}

func (c *Client) Enabled() bool { return c != nil && c.BaseURL != "" }

// CompileRequest mirrors skills-rae's POST /v1/rae/compile shape.
// Only the fields nano-research uses are declared.
type CompileRequest struct {
	Query        string `json:"query"`
	TaskID       string `json:"task_id,omitempty"`
	TopK         int    `json:"top_k,omitempty"`
	BudgetTokens int    `json:"budget_tokens,omitempty"`
}

// CompileResponse carries the rendered context block + structured
// selected-skill summary so callers can log which skills landed.
type CompileResponse struct {
	Context        string             `json:"context"`
	SelectedSkills []SelectedSummary  `json:"selected_skills"`
	Diagnostics    map[string]any     `json:"diagnostics"`
}

type SelectedSummary struct {
	SkillID     string  `json:"skill_id"`
	Name        string  `json:"name"`
	Score       float64 `json:"score"`
	CommunityID string  `json:"community_id,omitempty"`
}

// Compile posts to skills-rae and returns the compiled markdown block
// plus selected-skills summary. When the client is disabled, returns an
// empty CompileResponse without error so callers degrade silently.
func (c *Client) Compile(ctx context.Context, req CompileRequest) (CompileResponse, error) {
	if !c.Enabled() {
		return CompileResponse{}, nil
	}
	body, err := json.Marshal(req)
	if err != nil {
		return CompileResponse{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/rae/compile", bytes.NewReader(body))
	if err != nil {
		return CompileResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.HTTP.Do(httpReq)
	if err != nil {
		return CompileResponse{}, fmt.Errorf("skillrae compile: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode >= 400 {
		return CompileResponse{}, fmt.Errorf("skillrae compile HTTP %d: %s", resp.StatusCode, truncate(string(raw), 200))
	}
	var out CompileResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return CompileResponse{}, fmt.Errorf("skillrae compile decode: %w", err)
	}
	return out, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// ErrDisabled is returned when callers explicitly want to know that the
// client is unconfigured (most use the silent-empty path instead).
var ErrDisabled = errors.New("skillrae: SKILLS_RAE_URL unset")
