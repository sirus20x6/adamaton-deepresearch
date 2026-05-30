package sources

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

const arxivAtomFeed = `<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <entry>
    <title>  Attention Is All You Need  </title>
    <id>http://arxiv.org/abs/1706.03762v5</id>
    <summary>  The dominant sequence transduction models...  </summary>
    <link href="http://arxiv.org/abs/1706.03762v5" rel="alternate" type="text/html"/>
    <link href="http://arxiv.org/pdf/1706.03762v5" rel="related" type="application/pdf"/>
  </entry>
  <entry>
    <title>BERT</title>
    <id>http://arxiv.org/abs/1810.04805v2</id>
    <summary>We introduce a new language representation model.</summary>
    <link href="http://arxiv.org/pdf/1810.04805v2" rel="related" type="application/pdf"/>
  </entry>
  <entry>
    <title>No URL entry</title>
    <id></id>
    <summary>This entry has neither an alternate link nor an id.</summary>
  </entry>
</feed>`

func TestArXivSearch(t *testing.T) {
	var gotQuery url.Values
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/api/query" {
			t.Errorf("path = %q, want /api/query", req.URL.Path)
		}
		gotQuery = req.URL.Query()
		w.Header().Set("Content-Type", "application/atom+xml")
		_, _ = w.Write([]byte(arxivAtomFeed))
	}))
	defer srv.Close()

	a := &ArXiv{BaseURL: srv.URL, HTTPClient: srv.Client()}
	if a.ID() != "arxiv" {
		t.Errorf("ID = %q, want arxiv", a.ID())
	}
	if a.Trust() != 0.85 {
		t.Errorf("Trust = %v, want 0.85", a.Trust())
	}

	hits, err := a.Search(context.Background(), "transformers", 7)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}

	// Request shape: search_query = all:<query>, max_results = n.
	if got := gotQuery.Get("search_query"); got != "all:transformers" {
		t.Errorf("search_query = %q, want all:transformers", got)
	}
	if got := gotQuery.Get("max_results"); got != "7" {
		t.Errorf("max_results = %q, want 7", got)
	}

	// Third entry has no URL and is dropped; first two survive.
	if len(hits) != 2 {
		t.Fatalf("hits = %d, want 2", len(hits))
	}
	// Title + summary are trimmed.
	if hits[0].Title != "Attention Is All You Need" {
		t.Errorf("hit[0].Title = %q, want trimmed title", hits[0].Title)
	}
	if strings.HasPrefix(hits[0].Snippet, " ") || strings.HasSuffix(hits[0].Snippet, " ") {
		t.Errorf("hit[0].Snippet not trimmed: %q", hits[0].Snippet)
	}
	// First entry prefers the alternate text/html link.
	if hits[0].URL != "http://arxiv.org/abs/1706.03762v5" {
		t.Errorf("hit[0].URL = %q, want alternate html link", hits[0].URL)
	}
	// Second entry has no alternate link, so it falls back to <id>.
	if hits[1].URL != "http://arxiv.org/abs/1810.04805v2" {
		t.Errorf("hit[1].URL = %q, want id fallback", hits[1].URL)
	}
	if hits[0].Trust != 0.85 {
		t.Errorf("hit[0].Trust = %v, want 0.85", hits[0].Trust)
	}
}

func TestArXivSearchNon200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	a := &ArXiv{BaseURL: srv.URL, HTTPClient: srv.Client()}
	_, err := a.Search(context.Background(), "q", 5)
	if err == nil {
		t.Fatal("expected error on non-200")
	}
	if !strings.Contains(err.Error(), "503") {
		t.Errorf("err = %v, want includes 503", err)
	}
}

func TestArXivSearchBadXML(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("<<<not xml"))
	}))
	defer srv.Close()
	a := &ArXiv{BaseURL: srv.URL, HTTPClient: srv.Client()}
	_, err := a.Search(context.Background(), "q", 5)
	if err == nil {
		t.Fatal("expected decode error on malformed XML")
	}
	if !strings.Contains(err.Error(), "decode feed") {
		t.Errorf("err = %v, want 'decode feed'", err)
	}
}

func TestArXivFetchStub(t *testing.T) {
	a := NewArXiv()
	// Empty URL is a hard error.
	if _, err := a.Fetch(context.Background(), ""); err == nil {
		t.Error("expected error on empty URL")
	}
	// Non-empty URL returns ErrNotApplicable (Phase B stub) with the URL echoed.
	c, err := a.Fetch(context.Background(), "http://arxiv.org/abs/1706.03762")
	if !errors.Is(err, ErrNotApplicable) {
		t.Errorf("Fetch err = %v, want ErrNotApplicable", err)
	}
	if c.URL != "http://arxiv.org/abs/1706.03762" {
		t.Errorf("Fetch URL = %q, want echoed input", c.URL)
	}
}

func TestNewArXivDefaults(t *testing.T) {
	a := NewArXiv()
	if a.BaseURL != "http://export.arxiv.org" {
		t.Errorf("default BaseURL = %q", a.BaseURL)
	}
	if a.HTTPClient == nil {
		t.Error("default HTTPClient is nil")
	}
}
