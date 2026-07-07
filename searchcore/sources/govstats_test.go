package sources

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Recorded (trimmed) CKAN package_search response from catalog.data.gov.
const ckanSearchFixture = `{
  "help": "https://catalog.data.gov/api/3/action/help_show?name=package_search",
  "success": true,
  "result": {
    "count": 2,
    "results": [
      {
        "name": "unemployment-rate-by-county",
        "title": "Unemployment Rate by County",
        "notes": "Monthly unemployment rates for all U.S. counties, from the Local Area Unemployment Statistics program.",
        "organization": {"title": "Bureau of Labor Statistics"},
        "resources": [
          {"name": "CSV download", "format": "CSV", "url": "https://download.bls.gov/laus/laucnty.csv"}
        ]
      },
      {
        "name": "acs-5-year-estimates",
        "title": "American Community Survey 5-Year Estimates",
        "notes": "Detailed social, economic, housing, and demographic data.",
        "organization": {"title": "U.S. Census Bureau"},
        "resources": []
      }
    ]
  }
}`

// Recorded (trimmed) CKAN package_show response.
const ckanShowFixture = `{
  "help": "https://catalog.data.gov/api/3/action/help_show?name=package_show",
  "success": true,
  "result": {
    "name": "unemployment-rate-by-county",
    "title": "Unemployment Rate by County",
    "notes": "Monthly unemployment rates for all U.S. counties.",
    "organization": {"title": "Bureau of Labor Statistics"},
    "resources": [
      {"name": "CSV download", "format": "CSV", "url": "https://download.bls.gov/laus/laucnty.csv"},
      {"name": "", "format": "", "url": "https://www.bls.gov/lau/"}
    ]
  }
}`

func TestGovStatsIdentity(t *testing.T) {
	g := NewGovStats()
	if g.ID() != "govstats" {
		t.Errorf("ID = %q, want govstats", g.ID())
	}
	if g.Trust() != 0.9 {
		t.Errorf("Trust = %v, want 0.9", g.Trust())
	}
}

func TestGovStatsSearch(t *testing.T) {
	var gotPath, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		gotPath = req.URL.Path
		gotQuery = req.URL.Query().Get("q")
		if req.URL.Query().Get("rows") != "5" {
			t.Errorf("rows = %q, want 5", req.URL.Query().Get("rows"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(ckanSearchFixture))
	}))
	defer srv.Close()

	g := &GovStats{CatalogBaseURL: srv.URL, HTTPClient: srv.Client()}
	hits, err := g.Search(context.Background(), "unemployment rate", 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if gotPath != "/api/3/action/package_search" {
		t.Errorf("path = %q, want /api/3/action/package_search", gotPath)
	}
	if gotQuery != "unemployment rate" {
		t.Errorf("q = %q", gotQuery)
	}
	if len(hits) != 2 {
		t.Fatalf("hits = %d, want 2", len(hits))
	}
	h := hits[0]
	if h.Title != "Unemployment Rate by County" {
		t.Errorf("Title = %q", h.Title)
	}
	if h.URL != srv.URL+"/dataset/unemployment-rate-by-county" {
		t.Errorf("URL = %q", h.URL)
	}
	if !strings.HasPrefix(h.Snippet, "Bureau of Labor Statistics — Monthly unemployment") {
		t.Errorf("Snippet = %q", h.Snippet)
	}
	if h.Trust != 0.9 {
		t.Errorf("Trust = %v, want 0.9", h.Trust)
	}
}

func TestGovStatsSearchServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		http.Error(w, "upstream sad", http.StatusBadGateway)
	}))
	defer srv.Close()

	g := &GovStats{CatalogBaseURL: srv.URL, HTTPClient: srv.Client()}
	if _, err := g.Search(context.Background(), "anything", 3); err == nil {
		t.Fatal("Search on 502 = nil error, want error (Temporal retries handle transients)")
	}
}

func TestGovStatsFetch(t *testing.T) {
	t.Setenv("NANO_RESEARCH_WORKSPACE", t.TempDir())

	var gotID string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/api/3/action/package_show" {
			t.Errorf("path = %q, want /api/3/action/package_show", req.URL.Path)
		}
		gotID = req.URL.Query().Get("id")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(ckanShowFixture))
	}))
	defer srv.Close()

	g := &GovStats{CatalogBaseURL: srv.URL, HTTPClient: srv.Client()}
	hitURL := srv.URL + "/dataset/unemployment-rate-by-county"
	c, err := g.Fetch(context.Background(), hitURL)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if gotID != "unemployment-rate-by-county" {
		t.Errorf("package_show id = %q", gotID)
	}
	if c.URL != hitURL {
		t.Errorf("URL = %q, want echoed input", c.URL)
	}
	if c.Title != "Unemployment Rate by County" {
		t.Errorf("Title = %q", c.Title)
	}
	if c.ArtifactPath == "" {
		t.Fatal("ArtifactPath empty")
	}
	if filepath.Base(c.ArtifactPath) != "unemployment-rate-by-county.md" {
		t.Errorf("artifact name = %q", filepath.Base(c.ArtifactPath))
	}
	body, err := os.ReadFile(c.ArtifactPath)
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	digest := string(body)
	for _, want := range []string{
		"# Unemployment Rate by County",
		"Publisher: Bureau of Labor Statistics",
		"Source: " + hitURL,
		"- CSV download (CSV): https://download.bls.gov/laus/laucnty.csv",
		"- (unnamed resource): https://www.bls.gov/lau/",
	} {
		if !strings.Contains(digest, want) {
			t.Errorf("digest missing %q\ndigest:\n%s", want, digest)
		}
	}
}

func TestGovStatsFetchNonCatalogURL(t *testing.T) {
	// A resource's direct download link (different host, no /dataset/
	// segment) degrades gracefully: ErrNotApplicable, URL echoed,
	// no network calls.
	g := &GovStats{CatalogBaseURL: "http://127.0.0.1:0"} // would fail if dialed
	c, err := g.Fetch(context.Background(), "https://download.bls.gov/laus/laucnty.csv")
	if !errors.Is(err, ErrNotApplicable) {
		t.Errorf("err = %v, want ErrNotApplicable", err)
	}
	if c.URL != "https://download.bls.gov/laus/laucnty.csv" {
		t.Errorf("URL = %q, want echoed input", c.URL)
	}
}

func TestDatasetNameFromURL(t *testing.T) {
	cases := []struct {
		in   string
		name string
		ok   bool
	}{
		{"https://catalog.data.gov/dataset/foo-bar", "foo-bar", true},
		{"https://catalog.data.gov/dataset/foo-bar/resource/123", "foo-bar", true},
		{"https://catalog.data.gov/dataset/", "", false},
		{"https://example.com/other/path", "", false},
		{"://bad", "", false},
	}
	for _, c := range cases {
		name, ok := datasetNameFromURL(c.in)
		if name != c.name || ok != c.ok {
			t.Errorf("datasetNameFromURL(%q) = (%q, %v), want (%q, %v)", c.in, name, ok, c.name, c.ok)
		}
	}
}
