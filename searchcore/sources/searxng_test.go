package sources

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSearxNGSearch(t *testing.T) {
	var gotQ, gotFormat string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/search" {
			t.Errorf("path = %q, want /search", req.URL.Path)
		}
		gotQ = req.URL.Query().Get("q")
		gotFormat = req.URL.Query().Get("format")
		_, _ = w.Write([]byte(`{"results":[
			{"url":"https://a.example/1","title":"First","content":"snippet one"},
			{"url":"https://a.example/2","title":"Second","content":"snippet two"},
			{"url":"https://a.example/3","title":"Third","content":"snippet three"}
		]}`))
	}))
	defer srv.Close()

	s := &SearxNG{BaseURL: srv.URL, HTTPClient: srv.Client()}
	if s.ID() != "searxng" {
		t.Errorf("ID = %q, want searxng", s.ID())
	}
	if s.Trust() != 0.4 {
		t.Errorf("Trust = %v, want 0.4", s.Trust())
	}

	// n = 2 caps the 3-result response to 2 hits.
	hits, err := s.Search(context.Background(), "quantum computing", 2)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if gotQ != "quantum computing" {
		t.Errorf("q = %q, want 'quantum computing'", gotQ)
	}
	if gotFormat != "json" {
		t.Errorf("format = %q, want json", gotFormat)
	}
	if len(hits) != 2 {
		t.Fatalf("hits = %d, want 2 (n cap)", len(hits))
	}
	if hits[0].URL != "https://a.example/1" || hits[0].Title != "First" || hits[0].Snippet != "snippet one" {
		t.Errorf("hit[0] = %+v, unexpected", hits[0])
	}
	if hits[0].Trust != 0.4 {
		t.Errorf("hit[0].Trust = %v, want 0.4", hits[0].Trust)
	}
}

func TestSearxNGSearchEmptyBaseURL(t *testing.T) {
	s := NewSearxNG("")
	_, err := s.Search(context.Background(), "q", 5)
	if err == nil {
		t.Fatal("expected error with empty BaseURL")
	}
	if !strings.Contains(err.Error(), "not configured") {
		t.Errorf("err = %v, want 'not configured'", err)
	}
}

func TestSearxNGSearchNon200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()
	s := &SearxNG{BaseURL: srv.URL, HTTPClient: srv.Client()}
	_, err := s.Search(context.Background(), "q", 5)
	if err == nil {
		t.Fatal("expected error on non-200")
	}
	if !strings.Contains(err.Error(), "502") {
		t.Errorf("err = %v, want includes 502", err)
	}
}

func TestSearxNGFetch(t *testing.T) {
	// Fetch is a Phase B no-op: it returns the URL with no artifact and no error.
	s := NewSearxNG("http://searxng:8080")
	c, err := s.Fetch(context.Background(), "https://a.example/1")
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if c.URL != "https://a.example/1" {
		t.Errorf("Fetch URL = %q, want echoed input", c.URL)
	}
	if c.ArtifactPath != "" {
		t.Errorf("Fetch ArtifactPath = %q, want empty (web results not deep-fetched)", c.ArtifactPath)
	}
}

func TestGovStats(t *testing.T) {
	g := NewGovStats()
	if g.ID() != "govstats" {
		t.Errorf("ID = %q, want govstats", g.ID())
	}
	if g.Trust() != 0.9 {
		t.Errorf("Trust = %v, want 0.9", g.Trust())
	}

	// Search is a Phase B placeholder: empty result set, no error.
	hits, err := g.Search(context.Background(), "unemployment rate", 5)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(hits) != 0 {
		t.Errorf("hits = %d, want 0 (placeholder)", len(hits))
	}

	// Fetch returns ErrNotApplicable with the URL echoed.
	c, err := g.Fetch(context.Background(), "https://data.gov/x")
	if !errors.Is(err, ErrNotApplicable) {
		t.Errorf("Fetch err = %v, want ErrNotApplicable", err)
	}
	if c.URL != "https://data.gov/x" {
		t.Errorf("Fetch URL = %q, want echoed input", c.URL)
	}
}
