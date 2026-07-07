package sources

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// GovStats is the government/statistics data adapter. Trust = 0.9 —
// primary government data is treated as highly authoritative.
//
// Backend: the data.gov CKAN catalog API (catalog.data.gov/api/3),
// which requires NO API key. It indexes datasets from every federal
// publisher — including the Census Bureau and the Bureau of Labor
// Statistics — so a single keyless entry point covers the data.gov /
// census / BLS triple. (Census's api.census.gov and BLS's public
// timeseries API both need registered keys for non-trivial use and
// only resolve *known* dataset/series ids, so they aren't useful as
// keyword-search backends; datasets discovered here link out to them.)
//
// Search hits CKAN package_search; Fetch resolves a catalog dataset
// URL via package_show and renders a markdown digest (description +
// resource links) into the workspace, mirroring the github adapter's
// README stash.
type GovStats struct {
	// CatalogBaseURL is the CKAN root; override for tests.
	// Defaults to https://catalog.data.gov.
	CatalogBaseURL string
	HTTPClient     *http.Client
}

func NewGovStats() *GovStats {
	return &GovStats{
		CatalogBaseURL: "https://catalog.data.gov",
		HTTPClient:     &http.Client{Timeout: 30 * time.Second},
	}
}

func (g *GovStats) ID() string     { return "govstats" }
func (g *GovStats) Trust() float64 { return 0.9 }

func (g *GovStats) baseURL() string {
	if g.CatalogBaseURL == "" {
		return "https://catalog.data.gov"
	}
	return strings.TrimRight(g.CatalogBaseURL, "/")
}

func (g *GovStats) client() *http.Client {
	if g.HTTPClient == nil {
		return http.DefaultClient
	}
	return g.HTTPClient
}

// ckanEnvelope is the standard CKAN action-API response wrapper.
type ckanEnvelope struct {
	Success bool            `json:"success"`
	Result  json.RawMessage `json:"result"`
}

type ckanPackage struct {
	Name         string `json:"name"`
	Title        string `json:"title"`
	Notes        string `json:"notes"`
	Organization struct {
		Title string `json:"title"`
	} `json:"organization"`
	Resources []ckanResource `json:"resources"`
}

type ckanResource struct {
	Name   string `json:"name"`
	Format string `json:"format"`
	URL    string `json:"url"`
}

type ckanSearchResult struct {
	Results []ckanPackage `json:"results"`
}

// Search queries CKAN package_search. Zero matches is a valid empty
// result, not an error; transport/API failures return an error so the
// AdapterFetch activity's retry policy can handle transient outages.
func (g *GovStats) Search(ctx context.Context, query string, n int) ([]searchcore.AdapterHit, error) {
	if n <= 0 {
		n = 10
	}
	u := g.baseURL() + "/api/3/action/package_search?q=" + url.QueryEscape(query) +
		fmt.Sprintf("&rows=%d", n)
	env, err := g.ckanGet(ctx, u)
	if err != nil {
		return nil, err
	}
	var res ckanSearchResult
	if err := json.Unmarshal(env.Result, &res); err != nil {
		return nil, fmt.Errorf("govstats: decode package_search result: %w", err)
	}

	out := make([]searchcore.AdapterHit, 0, len(res.Results))
	for _, p := range res.Results {
		if p.Name == "" {
			continue
		}
		out = append(out, searchcore.AdapterHit{
			URL:     g.baseURL() + "/dataset/" + p.Name,
			Title:   strings.TrimSpace(p.Title),
			Snippet: govstatsSnippet(p),
			Trust:   g.Trust(),
		})
	}
	return out, nil
}

// Fetch resolves a catalog dataset URL (…/dataset/<name>) via CKAN
// package_show, renders a markdown digest (title, publisher, notes,
// resource links), stashes it under ${NANO_RESEARCH_WORKSPACE}/govstats/,
// and returns the digest as Snippet + ArtifactPath. Non-catalog URLs
// (e.g. a resource's direct download link on another host) degrade
// gracefully: ErrNotApplicable, so strategies keep the Search snippet.
func (g *GovStats) Fetch(ctx context.Context, hitURL string) (searchcore.AdapterContent, error) {
	name, ok := datasetNameFromURL(hitURL)
	if !ok {
		return searchcore.AdapterContent{URL: hitURL}, ErrNotApplicable
	}

	u := g.baseURL() + "/api/3/action/package_show?id=" + url.QueryEscape(name)
	env, err := g.ckanGet(ctx, u)
	if err != nil {
		return searchcore.AdapterContent{URL: hitURL}, err
	}
	var pkg ckanPackage
	if err := json.Unmarshal(env.Result, &pkg); err != nil {
		return searchcore.AdapterContent{URL: hitURL},
			fmt.Errorf("govstats: decode package_show result: %w", err)
	}

	digest := renderGovstatsDigest(hitURL, pkg)

	workspace := os.Getenv("NANO_RESEARCH_WORKSPACE")
	if workspace == "" {
		workspace = os.TempDir()
	}
	dir := filepath.Join(workspace, "govstats")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return searchcore.AdapterContent{URL: hitURL}, fmt.Errorf("govstats: mkdir workspace: %w", err)
	}
	artifactPath := filepath.Join(dir, name+".md")
	if err := os.WriteFile(artifactPath, []byte(digest), 0o644); err != nil {
		return searchcore.AdapterContent{URL: hitURL}, fmt.Errorf("govstats: write digest: %w", err)
	}

	return searchcore.AdapterContent{
		URL:          hitURL,
		Title:        strings.TrimSpace(pkg.Title),
		Snippet:      govstatsSnippet(pkg),
		ArtifactPath: artifactPath,
	}, nil
}

// ckanGet GETs a CKAN action URL and unwraps the {success, result}
// envelope. Non-200 statuses and success=false are errors.
func (g *GovStats) ckanGet(ctx context.Context, u string) (ckanEnvelope, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", u, nil)
	if err != nil {
		return ckanEnvelope{}, err
	}
	resp, err := g.client().Do(req)
	if err != nil {
		return ckanEnvelope{}, fmt.Errorf("govstats: ckan request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ckanEnvelope{}, fmt.Errorf("govstats: ckan status %d", resp.StatusCode)
	}
	var env ckanEnvelope
	if err := json.NewDecoder(io.LimitReader(resp.Body, 10<<20)).Decode(&env); err != nil {
		return ckanEnvelope{}, fmt.Errorf("govstats: decode ckan envelope: %w", err)
	}
	if !env.Success {
		return ckanEnvelope{}, fmt.Errorf("govstats: ckan action reported success=false")
	}
	return env, nil
}

// datasetNameFromURL extracts <name> from a …/dataset/<name> catalog
// URL. ok=false for anything else.
func datasetNameFromURL(hitURL string) (string, bool) {
	u, err := url.Parse(hitURL)
	if err != nil {
		return "", false
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	for i, p := range parts {
		if p == "dataset" && i+1 < len(parts) && parts[i+1] != "" {
			return parts[i+1], true
		}
	}
	return "", false
}

// govstatsSnippet builds the search-hit snippet: publisher + truncated
// description.
func govstatsSnippet(p ckanPackage) string {
	notes := strings.TrimSpace(p.Notes)
	if len(notes) > 500 {
		notes = notes[:500] + "…"
	}
	org := strings.TrimSpace(p.Organization.Title)
	switch {
	case org != "" && notes != "":
		return org + " — " + notes
	case org != "":
		return org
	default:
		return notes
	}
}

// renderGovstatsDigest renders the package_show payload as markdown so
// downstream stages have a citable, human-readable artifact.
func renderGovstatsDigest(hitURL string, p ckanPackage) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# %s\n\n", strings.TrimSpace(p.Title))
	if org := strings.TrimSpace(p.Organization.Title); org != "" {
		fmt.Fprintf(&b, "Publisher: %s\n\n", org)
	}
	fmt.Fprintf(&b, "Source: %s\n\n", hitURL)
	if notes := strings.TrimSpace(p.Notes); notes != "" {
		b.WriteString(notes)
		b.WriteString("\n\n")
	}
	if len(p.Resources) > 0 {
		b.WriteString("## Resources\n\n")
		for _, r := range p.Resources {
			name := strings.TrimSpace(r.Name)
			if name == "" {
				name = "(unnamed resource)"
			}
			if r.Format != "" {
				fmt.Fprintf(&b, "- %s (%s): %s\n", name, r.Format, r.URL)
			} else {
				fmt.Fprintf(&b, "- %s: %s\n", name, r.URL)
			}
		}
	}
	return b.String()
}
