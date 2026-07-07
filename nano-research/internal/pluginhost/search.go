// Package pluginhost is a small HTTP client for the deepresearch
// plugin-host's /platform/search/query endpoint. It is used by the
// citation checker to validate BibTeX entries against the OpenAlex and
// Semantic Scholar catalogs.
package pluginhost

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/sirus20x6/adamaton-core/tracectx"
)

// SearchResult is one catalog row returned by the plugin-host.
type SearchResult struct {
	ExternalID string   `json:"external_id"`
	Title      string   `json:"title"`
	Abstract   string   `json:"abstract"`
	Authors    []string `json:"authors"`
	Year       int      `json:"year"`
}

// pageResponse mirrors the {page: {results: [...]}} envelope returned by
// plugin-host's search endpoint. Only the fields we care about are
// modelled; the rest of the payload is ignored.
type pageResponse struct {
	Page struct {
		Results []rawResult `json:"results"`
	} `json:"page"`
}

type rawResult struct {
	ExternalID string          `json:"external_id"`
	Title      string          `json:"title"`
	Abstract   string          `json:"abstract"`
	Authors    json.RawMessage `json:"authors"`
	Year       json.RawMessage `json:"year"`
}

// Search performs a GET against /platform/search/query with the given
// source/query/limit and returns the parsed results. A 15-second HTTP
// timeout is applied; on transport or 5xx errors a wrapped error is
// returned so callers can soft-fail to "not_checked".
func Search(ctx context.Context, baseURL, source, query string, limit int) ([]SearchResult, error) {
	if baseURL == "" {
		return nil, fmt.Errorf("pluginhost: baseURL required")
	}
	if limit <= 0 {
		limit = 3
	}
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("pluginhost: parse baseURL: %w", err)
	}
	u.Path = joinPath(u.Path, "/platform/search/query")
	q := u.Query()
	q.Set("source", source)
	q.Set("q", query)
	q.Set("limit", strconv.Itoa(limit))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("pluginhost: new request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	client := tracectx.Client(15 * time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("pluginhost: GET %s: %w", u.Redacted(), err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 500 {
		return nil, fmt.Errorf("pluginhost: %s returned %d", source, resp.StatusCode)
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("pluginhost: %s returned %d", source, resp.StatusCode)
	}
	var page pageResponse
	if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
		return nil, fmt.Errorf("pluginhost: decode response: %w", err)
	}
	out := make([]SearchResult, 0, len(page.Page.Results))
	for _, r := range page.Page.Results {
		out = append(out, SearchResult{
			ExternalID: r.ExternalID,
			Title:      r.Title,
			Abstract:   r.Abstract,
			Authors:    decodeAuthors(r.Authors),
			Year:       decodeYear(r.Year),
		})
	}
	return out, nil
}

// decodeAuthors accepts either ["a","b"] or [{"name":"a"},{"name":"b"}]
// shapes — different plugin sources return different structures.
func decodeAuthors(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var strs []string
	if err := json.Unmarshal(raw, &strs); err == nil {
		return strs
	}
	var objs []struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &objs); err == nil {
		out := make([]string, 0, len(objs))
		for _, o := range objs {
			if o.Name != "" {
				out = append(out, o.Name)
			}
		}
		return out
	}
	return nil
}

// decodeYear accepts integers, strings, or null.
func decodeYear(raw json.RawMessage) int {
	if len(raw) == 0 {
		return 0
	}
	var n int
	if err := json.Unmarshal(raw, &n); err == nil {
		return n
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		y, _ := strconv.Atoi(s)
		return y
	}
	return 0
}

func joinPath(a, b string) string {
	if a == "" || a == "/" {
		return b
	}
	if len(a) > 0 && a[len(a)-1] == '/' {
		a = a[:len(a)-1]
	}
	if len(b) > 0 && b[0] != '/' {
		b = "/" + b
	}
	return a + b
}
