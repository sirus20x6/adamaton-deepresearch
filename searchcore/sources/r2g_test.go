package sources

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestR2GSearchBasic(t *testing.T) {
	var receivedBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/v3/retrieval/search" {
			t.Errorf("path = %q, want /v3/retrieval/search", req.URL.Path)
		}
		if req.Method != http.MethodPost {
			t.Errorf("method = %q, want POST", req.Method)
		}
		if req.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content-type = %q, want application/json", req.Header.Get("Content-Type"))
		}
		body, _ := io.ReadAll(req.Body)
		receivedBody = string(body)
		// Respond with two chunks, one with a metadata URL+title, one bare.
		_, _ = io.WriteString(w, `{
			"results": {
				"chunk_search_results": [
					{
						"id": "c1aabbcc-0000-0000-0000-000000000001",
						"document_id": "d1aabbcc-0000-0000-0000-000000000001",
						"text": "Snippet about transformers.",
						"score": 0.91,
						"metadata": {"title": "Attention Is All You Need", "url": "https://arxiv.org/abs/1706.03762"}
					},
					{
						"id": "c2aabbcc-0000-0000-0000-000000000002",
						"document_id": "d2aabbcc-0000-0000-0000-000000000002",
						"text": "Different chunk text.",
						"score": 0.42,
						"metadata": {}
					}
				]
			}
		}`)
	}))
	defer srv.Close()

	r := NewR2G(srv.URL)
	hits, err := r.Search(context.Background(), "attention mechanisms", 5)
	if err != nil {
		t.Fatalf("Search err: %v", err)
	}

	// Request body sanity: query + limit propagated.
	var sentReq r2gReq
	if err := json.Unmarshal([]byte(receivedBody), &sentReq); err != nil {
		t.Fatalf("could not parse sent body: %v / %s", err, receivedBody)
	}
	if sentReq.Query != "attention mechanisms" {
		t.Errorf("sent query = %q, want %q", sentReq.Query, "attention mechanisms")
	}
	if sentReq.SearchMode != "advanced" {
		t.Errorf("sent search_mode = %q, want advanced", sentReq.SearchMode)
	}
	if sentReq.SearchSettings == nil || sentReq.SearchSettings.Limit != 5 {
		t.Errorf("sent limit = %+v, want 5", sentReq.SearchSettings)
	}

	if got, want := len(hits), 2; got != want {
		t.Fatalf("hits = %d, want %d", got, want)
	}

	// First hit prefers metadata title + URL.
	if hits[0].Title != "Attention Is All You Need" {
		t.Errorf("hit[0].Title = %q, want metadata title", hits[0].Title)
	}
	if hits[0].URL != "https://arxiv.org/abs/1706.03762" {
		t.Errorf("hit[0].URL = %q, want metadata url", hits[0].URL)
	}
	if hits[0].Snippet != "Snippet about transformers." {
		t.Errorf("hit[0].Snippet wrong: %q", hits[0].Snippet)
	}
	if hits[0].Trust != 0.7 {
		t.Errorf("hit[0].Trust = %v, want 0.7", hits[0].Trust)
	}

	// Second hit falls back to surrogate URL + id-stub title.
	if !strings.HasPrefix(hits[1].URL, "r2g://doc/d2aabbcc-") {
		t.Errorf("hit[1].URL = %q, want r2g:// surrogate", hits[1].URL)
	}
	if !strings.Contains(hits[1].URL, "#chunk/c2aabbcc-") {
		t.Errorf("hit[1].URL = %q, want #chunk/ suffix", hits[1].URL)
	}
	if !strings.HasPrefix(hits[1].Title, "r2g chunk ") {
		t.Errorf("hit[1].Title = %q, want 'r2g chunk' stub", hits[1].Title)
	}
}

func TestR2GSearchEmptyBaseURL(t *testing.T) {
	r := NewR2G("")
	_, err := r.Search(context.Background(), "q", 5)
	if err == nil {
		t.Fatal("expected error with empty BaseURL")
	}
	if !strings.Contains(err.Error(), "BaseURL not configured") {
		t.Errorf("err = %v, want 'BaseURL not configured'", err)
	}
}

func TestR2GSearchNon200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer srv.Close()
	r := NewR2G(srv.URL)
	_, err := r.Search(context.Background(), "q", 5)
	if err == nil {
		t.Fatal("expected error on non-200")
	}
	if !strings.Contains(err.Error(), "502") {
		t.Errorf("err = %v, want includes 502", err)
	}
}

func TestR2GSearchEmptyResults(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"results": {"chunk_search_results": []}}`)
	}))
	defer srv.Close()
	r := NewR2G(srv.URL)
	hits, err := r.Search(context.Background(), "q", 5)
	if err != nil {
		t.Fatalf("Search err: %v", err)
	}
	if len(hits) != 0 {
		t.Errorf("hits = %d, want 0", len(hits))
	}
}

func TestR2GIDAndTrust(t *testing.T) {
	r := NewR2G("http://example")
	if r.ID() != "r2g" {
		t.Errorf("ID = %q, want r2g", r.ID())
	}
	if r.Trust() != 0.7 {
		t.Errorf("Trust = %v, want 0.7", r.Trust())
	}
}
