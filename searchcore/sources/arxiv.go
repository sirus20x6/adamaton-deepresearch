package sources

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// ArXiv is the primary-literature adapter. Trust = 0.85: preprints are
// authoritative for citation graph purposes but not peer-reviewed.
//
// Search calls arXiv's Atom-XML API at export.arxiv.org/api/query
// directly and populates AdapterHit.Snippet from the abstract.
//
// Fetch is the Phase C deep-read path: when R2GBaseURL is configured it
// (1) HTTP-GETs the paper's PDF from PDFBaseURL, (2) stashes a workspace
// copy, and (3) POSTs the PDF multipart to r2g's /v3/documents — r2g's
// ingest pipeline does the text extraction server-side (pdftotext for
// PDFs, latex2text for e-print tarballs), chunks, embeds, and indexes it
// so subsequent r2g-adapter searches surface full-text chunks. When
// R2GBaseURL is empty (no r2g in the deployment) Fetch keeps the Phase B
// behavior: ErrNotApplicable, so strategies fall back to the abstract
// snippet Search already populated.
type ArXiv struct {
	BaseURL    string // override for tests; defaults to http://export.arxiv.org
	PDFBaseURL string // override for tests; defaults to https://arxiv.org
	R2GBaseURL string // e.g. http://r2g:7373; empty disables deep-read Fetch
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

// maxArxivPDFBytes caps how much PDF we pull from arXiv. Matches r2g's
// 50 MB /v3/documents ingest cap — a bigger download would be rejected
// server-side anyway.
const maxArxivPDFBytes = 50 << 20

// Fetch implements the Phase C deep-read: GET the PDF, stash a workspace
// copy, POST it multipart to r2g /v3/documents (r2g extracts text via
// pdftotext server-side). Returns ArtifactPath pointing at the stashed
// PDF and a Snippet recording the r2g document id so downstream stages
// can retrieve full-text chunks through the r2g adapter.
//
// Requires R2GBaseURL. When unset (web-only deployments) it returns
// ErrNotApplicable so strategies use the abstract snippet from Search.
func (a *ArXiv) Fetch(ctx context.Context, hitURL string) (searchcore.AdapterContent, error) {
	if hitURL == "" {
		return searchcore.AdapterContent{}, errors.New("arxiv: empty URL")
	}
	if a.R2GBaseURL == "" {
		return searchcore.AdapterContent{URL: hitURL}, ErrNotApplicable
	}
	arxivID, ok := arxivIDFromURL(hitURL)
	if !ok {
		return searchcore.AdapterContent{URL: hitURL},
			fmt.Errorf("arxiv: cannot parse arXiv id from URL %q", hitURL)
	}

	pdf, err := a.downloadPDF(ctx, arxivID)
	if err != nil {
		return searchcore.AdapterContent{URL: hitURL}, err
	}

	// Stash a workspace copy so downstream activities (and humans
	// debugging a run) can open the exact bytes we ingested.
	artifactPath, err := stashArxivPDF(arxivID, pdf)
	if err != nil {
		return searchcore.AdapterContent{URL: hitURL}, err
	}

	docID, err := a.ingestToR2G(ctx, arxivID, hitURL, pdf)
	if err != nil {
		return searchcore.AdapterContent{URL: hitURL, ArtifactPath: artifactPath}, err
	}

	return searchcore.AdapterContent{
		URL:          hitURL,
		Title:        "arXiv:" + arxivID,
		Snippet:      "arXiv:" + arxivID + " full text ingested into r2g (document " + docID + "); query the r2g adapter for chunks",
		ArtifactPath: artifactPath,
	}, nil
}

// arxivIDFromURL extracts the arXiv identifier from an abs/pdf URL,
// e.g. http://arxiv.org/abs/1706.03762v5 → "1706.03762v5". Also accepts
// old-style ids with a category prefix (cs/9901002). Returns ok=false
// when the URL doesn't look like an arXiv paper link.
func arxivIDFromURL(hitURL string) (string, bool) {
	u, err := url.Parse(hitURL)
	if err != nil {
		return "", false
	}
	p := strings.Trim(u.Path, "/")
	for _, prefix := range []string{"abs/", "pdf/"} {
		if strings.HasPrefix(p, prefix) {
			id := strings.TrimSuffix(strings.TrimPrefix(p, prefix), ".pdf")
			if id != "" {
				return id, true
			}
		}
	}
	return "", false
}

// downloadPDF GETs {PDFBaseURL}/pdf/{id} with a size cap.
func (a *ArXiv) downloadPDF(ctx context.Context, arxivID string) ([]byte, error) {
	base := a.PDFBaseURL
	if base == "" {
		base = "https://arxiv.org"
	}
	req, err := http.NewRequestWithContext(ctx, "GET",
		strings.TrimRight(base, "/")+"/pdf/"+arxivID, nil)
	if err != nil {
		return nil, err
	}
	client := a.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("arxiv: download pdf: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("arxiv: download pdf: %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxArxivPDFBytes+1))
	if err != nil {
		return nil, fmt.Errorf("arxiv: read pdf: %w", err)
	}
	if len(body) == 0 {
		return nil, errors.New("arxiv: empty pdf body")
	}
	if len(body) > maxArxivPDFBytes {
		return nil, fmt.Errorf("arxiv: pdf exceeds %d bytes", maxArxivPDFBytes)
	}
	return body, nil
}

// stashArxivPDF writes the PDF under ${NANO_RESEARCH_WORKSPACE}/arxiv/
// (mirrors the github adapter's README stash) and returns the path.
func stashArxivPDF(arxivID string, pdf []byte) (string, error) {
	workspace := os.Getenv("NANO_RESEARCH_WORKSPACE")
	if workspace == "" {
		workspace = os.TempDir()
	}
	dir := filepath.Join(workspace, "arxiv")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("arxiv: mkdir workspace: %w", err)
	}
	// Old-style ids contain a slash (cs/9901002) — flatten for the filename.
	name := strings.ReplaceAll(arxivID, "/", "_") + ".pdf"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, pdf, 0o644); err != nil {
		return "", fmt.Errorf("arxiv: write pdf stash: %w", err)
	}
	return path, nil
}

// r2gIngestResp is the subset of r2g's POST /v3/documents response we
// read: {"results": {"document_id": "..."}}.
type r2gIngestResp struct {
	Results struct {
		DocumentID string `json:"document_id"`
	} `json:"results"`
}

// ingestToR2G POSTs the PDF as a multipart upload to r2g /v3/documents.
// The metadata form field carries the abs URL so r2g search hits map
// back to a citable link (r2gHitURL prefers metadata.url). A 409 from
// r2g means the document was ingested by a previous run — treated as
// success with an empty document id.
func (a *ArXiv) ingestToR2G(ctx context.Context, arxivID, hitURL string, pdf []byte) (string, error) {
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)

	meta, _ := json.Marshal(map[string]string{
		"url":    hitURL,
		"source": "arxiv",
		"title":  "arXiv:" + arxivID,
	})
	if err := mw.WriteField("metadata", string(meta)); err != nil {
		return "", fmt.Errorf("arxiv: build multipart: %w", err)
	}

	hdr := textproto.MIMEHeader{}
	hdr.Set("Content-Disposition", fmt.Sprintf(`form-data; name="file"; filename="%s.pdf"`,
		strings.ReplaceAll(arxivID, "/", "_")))
	hdr.Set("Content-Type", "application/pdf")
	part, err := mw.CreatePart(hdr)
	if err != nil {
		return "", fmt.Errorf("arxiv: build multipart: %w", err)
	}
	if _, err := part.Write(pdf); err != nil {
		return "", fmt.Errorf("arxiv: build multipart: %w", err)
	}
	if err := mw.Close(); err != nil {
		return "", fmt.Errorf("arxiv: build multipart: %w", err)
	}

	endpoint := strings.TrimRight(a.R2GBaseURL, "/") + "/v3/documents"
	req, err := http.NewRequestWithContext(ctx, "POST", endpoint, &buf)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	client := a.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("arxiv: post to r2g: %w", err)
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated:
		var rr r2gIngestResp
		if err := json.NewDecoder(resp.Body).Decode(&rr); err != nil {
			return "", fmt.Errorf("arxiv: decode r2g response: %w", err)
		}
		return rr.Results.DocumentID, nil
	case http.StatusConflict:
		// Already ingested by an earlier run/iteration — not an error.
		return "", nil
	default:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("arxiv: r2g ingest failed: %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
}
