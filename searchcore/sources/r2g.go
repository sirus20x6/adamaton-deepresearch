package sources

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/sirus20x6/adamaton-core/tracectx"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// R2G is the curated-corpus retrieval adapter. Talks to r2g's
// /v3/retrieval/search endpoint (pgvector kNN + BM25 + RRF + optional
// TGS-RAG Channel 1 graph-vote + cross-encoder rerank). Trust is set
// high (0.7) vs SearxNG's 0.4 because chunks come from curated documents
// (arxiv papers etc.) rather than open-web aggregator snippets.
//
// Composition with TGS-RAG: when this adapter is registered, strategies
// like IterativeRefinement and IterDrag get a hybrid hit stream — r2g's
// vote-aware curated chunks PLUS searxng's web breadth. Channel 1's vote
// fires transparently inside r2g (controlled by R2G_GRAPH_VOTE_ENABLED
// on the r2g side); Channel 2's orphan bridging treats r2g chunks
// the same as web hits.
type R2G struct {
	BaseURL    string // e.g. http://r2g:7373
	HTTPClient *http.Client
}

func NewR2G(baseURL string) *R2G {
	return &R2G{
		BaseURL:    baseURL,
		HTTPClient: tracectx.Client(30 * time.Second),
	}
}

func (r *R2G) ID() string     { return "r2g" }
func (r *R2G) Trust() float64 { return 0.7 }

type r2gSearchSettings struct {
	Limit int `json:"limit,omitempty"`
}

type r2gReq struct {
	Query          string             `json:"query"`
	SearchMode     string             `json:"search_mode,omitempty"`
	SearchSettings *r2gSearchSettings `json:"search_settings,omitempty"`
}

type r2gChunkResult struct {
	ID         string                 `json:"id"`
	DocumentID string                 `json:"document_id"`
	Text       string                 `json:"text"`
	Score      float64                `json:"score"`
	Metadata   map[string]interface{} `json:"metadata"`
}

type r2gResultsEnvelope struct {
	ChunkSearchResults []r2gChunkResult `json:"chunk_search_results"`
}

type r2gResp struct {
	Results r2gResultsEnvelope `json:"results"`
}

func (r *R2G) Search(ctx context.Context, query string, n int) ([]searchcore.AdapterHit, error) {
	if r.BaseURL == "" {
		return nil, errors.New("r2g: BaseURL not configured")
	}
	if n <= 0 {
		n = 10
	}
	body, err := json.Marshal(r2gReq{
		Query:          query,
		SearchMode:     "advanced",
		SearchSettings: &r2gSearchSettings{Limit: n},
	})
	if err != nil {
		return nil, fmt.Errorf("r2g: marshal request: %w", err)
	}
	url := strings.TrimRight(r.BaseURL, "/") + "/v3/retrieval/search"
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("r2g: %d", resp.StatusCode)
	}
	var rr r2gResp
	if err := json.NewDecoder(resp.Body).Decode(&rr); err != nil {
		return nil, fmt.Errorf("r2g: decode response: %w", err)
	}
	out := make([]searchcore.AdapterHit, 0, len(rr.Results.ChunkSearchResults))
	for _, ch := range rr.Results.ChunkSearchResults {
		out = append(out, searchcore.AdapterHit{
			URL:     r2gHitURL(ch),
			Title:   r2gHitTitle(ch),
			Snippet: ch.Text,
			Trust:   r.Trust(),
		})
	}
	return out, nil
}

// Fetch is a no-op for r2g — the full chunk text is already in Snippet
// from Search. Strategies that want deeper context should query r2g
// again with a more specific query.
func (r *R2G) Fetch(ctx context.Context, hitURL string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{URL: hitURL}, nil
}

// r2gHitURL prefers a real URL from metadata when one exists (e.g. arxiv
// chunks carry the abs URL); falls back to a stable surrogate that
// encodes the document_id + chunk_id so MarkResurrected can match by
// hit_url across iterations.
func r2gHitURL(ch r2gChunkResult) string {
	if m, ok := ch.Metadata["url"].(string); ok && m != "" {
		return m
	}
	if m, ok := ch.Metadata["source_url"].(string); ok && m != "" {
		return m
	}
	return "r2g://doc/" + ch.DocumentID + "#chunk/" + ch.ID
}

// r2gHitTitle prefers metadata.title, falls back to a short id stub so
// LLM prompts have something to reference.
func r2gHitTitle(ch r2gChunkResult) string {
	if t, ok := ch.Metadata["title"].(string); ok && t != "" {
		return t
	}
	id := ch.ID
	if len(id) > 8 {
		id = id[:8]
	}
	return "r2g chunk " + id
}
