package sources

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// ArXiv is the primary-literature adapter. Trust = 0.85: preprints are
// authoritative for citation graph purposes but not peer-reviewed.
//
// Search calls arXiv's Atom-XML API at export.arxiv.org/api/query
// directly. We hit arXiv rather than going through knowledge/r2g because
// r2g's /v3/documents endpoint accepts raw_text or multipart file uploads
// but does NOT take a URL to fetch — so r2g-based ingestion would require
// us to download the PDF here, base64 it, POST it, and then poll for
// chunk completion. That's a Phase C deep-read activity, not B.4 scope.
//
// Fetch is therefore stubbed: it returns ErrNotApplicable so strategies
// fall back to the searxng-style snippet path (Search already populates
// AdapterHit.Snippet from the abstract). When the Phase C deep-read
// activity lands, this will: (1) HTTP-GET the PDF, (2) latex2text it
// via knowledge/tools/latex2text, (3) POST raw_text to r2g, (4) return
// ArtifactPath pointing at the workspace copy of the markdown.
type ArXiv struct {
	BaseURL    string // override for tests; defaults to http://export.arxiv.org
	HTTPClient *http.Client
}

func NewArXiv() *ArXiv {
	return &ArXiv{
		BaseURL: "http://export.arxiv.org",
		// arXiv's API rate-limits at ~1 req/3s; allow generous read timeout.
		HTTPClient: &http.Client{Timeout: 30 * time.Second},
	}
}

func (a *ArXiv) ID() string     { return "arxiv" }
func (a *ArXiv) Trust() float64 { return 0.85 }

// arxivFeed is the subset of the Atom feed we parse. arXiv's API returns
// Atom XML; we only need link/title/summary per <entry>.
type arxivFeed struct {
	XMLName xml.Name     `xml:"feed"`
	Entries []arxivEntry `xml:"entry"`
}

type arxivEntry struct {
	Title   string      `xml:"title"`
	Summary string      `xml:"summary"`
	ID      string      `xml:"id"`
	Links   []arxivLink `xml:"link"`
}

type arxivLink struct {
	Href string `xml:"href,attr"`
	Rel  string `xml:"rel,attr"`
	Type string `xml:"type,attr"`
}

func (a *ArXiv) Search(ctx context.Context, query string, n int) ([]searchcore.AdapterHit, error) {
	base := a.BaseURL
	if base == "" {
		base = "http://export.arxiv.org"
	}
	if n <= 0 {
		n = 10
	}
	u, err := url.Parse(base + "/api/query")
	if err != nil {
		return nil, fmt.Errorf("arxiv: parse base URL: %w", err)
	}
	q := u.Query()
	q.Set("search_query", "all:"+query)
	q.Set("start", "0")
	q.Set("max_results", fmt.Sprintf("%d", n))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if err != nil {
		return nil, err
	}
	client := a.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("arxiv: %d", resp.StatusCode)
	}

	var feed arxivFeed
	if err := xml.NewDecoder(resp.Body).Decode(&feed); err != nil {
		return nil, fmt.Errorf("arxiv: decode feed: %w", err)
	}

	out := make([]searchcore.AdapterHit, 0, len(feed.Entries))
	for _, e := range feed.Entries {
		hit := searchcore.AdapterHit{
			Title:   strings.TrimSpace(e.Title),
			Snippet: strings.TrimSpace(e.Summary),
			URL:     pickArxivURL(e),
			Trust:   a.Trust(),
		}
		if hit.URL == "" {
			continue
		}
		out = append(out, hit)
	}
	return out, nil
}

// pickArxivURL prefers the abstract page (rel="alternate" type="text/html");
// falls back to the <id> element, which is always the canonical abs URL.
func pickArxivURL(e arxivEntry) string {
	for _, l := range e.Links {
		if l.Rel == "alternate" && strings.Contains(l.Type, "html") && l.Href != "" {
			return l.Href
		}
	}
	return strings.TrimSpace(e.ID)
}

// Fetch is a Phase B stub. r2g's /v3/documents endpoint accepts raw_text
// or multipart file uploads but does not take a URL; wiring it requires a
// PDF-download + latex2text pipeline that belongs in the Phase C deep-read
// activity. For now, callers should rely on the Snippet returned by Search
// (the arXiv API populates it from the abstract).
//
// TODO(phase-c): implement HTTP-GET → latex2text → POST /v3/documents
// against knowledge/r2g, and return ArtifactPath pointing at the
// workspace-relative markdown.
func (a *ArXiv) Fetch(ctx context.Context, hitURL string) (searchcore.AdapterContent, error) {
	if hitURL == "" {
		return searchcore.AdapterContent{}, errors.New("arxiv: empty URL")
	}
	return searchcore.AdapterContent{URL: hitURL}, ErrNotApplicable
}
