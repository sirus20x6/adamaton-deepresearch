package sources

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// SearxNG is the web-search adapter. Talks to a SearxNG instance via its
// JSON API. Trust is set low (0.4) because aggregator results are mostly
// blog/snippet quality; strategies use it for breadth and follow into
// higher-trust adapters (arxiv, github) for primary sources.
type SearxNG struct {
	BaseURL    string // e.g. http://searxng:8080
	HTTPClient *http.Client
}

func NewSearxNG(baseURL string) *SearxNG {
	return &SearxNG{
		BaseURL:    baseURL,
		HTTPClient: &http.Client{Timeout: 30 * time.Second},
	}
}

func (s *SearxNG) ID() string     { return "searxng" }
func (s *SearxNG) Trust() float64 { return 0.4 }

type searxResult struct {
	URL     string `json:"url"`
	Title   string `json:"title"`
	Content string `json:"content"`
}

type searxResp struct {
	Results []searxResult `json:"results"`
}

func (s *SearxNG) Search(ctx context.Context, query string, n int) ([]searchcore.AdapterHit, error) {
	if s.BaseURL == "" {
		return nil, errors.New("searxng: BaseURL not configured")
	}
	if n <= 0 {
		n = 10
	}
	u, err := url.Parse(s.BaseURL + "/search")
	if err != nil {
		return nil, fmt.Errorf("searxng: parse base URL: %w", err)
	}
	q := u.Query()
	q.Set("q", query)
	q.Set("format", "json")
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("searxng: %d", resp.StatusCode)
	}
	var sr searxResp
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		return nil, err
	}
	out := make([]searchcore.AdapterHit, 0, n)
	for i, r := range sr.Results {
		if i >= n {
			break
		}
		out = append(out, searchcore.AdapterHit{
			URL: r.URL, Title: r.Title, Snippet: r.Content, Trust: s.Trust(),
		})
	}
	return out, nil
}

// Fetch returns the snippet from search; full-page scraping is deferred
// to Phase C's deep-read activity. Returns ArtifactPath = "" for web results.
func (s *SearxNG) Fetch(ctx context.Context, hitURL string) (searchcore.AdapterContent, error) {
	// For Phase B, web-snippet trust is low enough that we don't deep-fetch.
	// Strategies that want full body call this with a high-trust adapter
	// (arxiv/github) instead.
	return searchcore.AdapterContent{URL: hitURL}, nil
}
