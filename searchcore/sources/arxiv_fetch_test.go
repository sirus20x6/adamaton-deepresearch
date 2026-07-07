package sources

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

var fakePDF = []byte("%PDF-1.5 fake arxiv paper body")

func TestArxivIDFromURL(t *testing.T) {
	cases := []struct {
		in string
		id string
		ok bool
	}{
		{"http://arxiv.org/abs/1706.03762v5", "1706.03762v5", true},
		{"https://arxiv.org/pdf/1810.04805v2.pdf", "1810.04805v2", true},
		{"https://arxiv.org/pdf/1810.04805v2", "1810.04805v2", true},
		{"https://arxiv.org/abs/cs/9901002", "cs/9901002", true},
		{"https://example.com/paper.pdf", "", false},
		{"", "", false},
	}
	for _, c := range cases {
		id, ok := arxivIDFromURL(c.in)
		if id != c.id || ok != c.ok {
			t.Errorf("arxivIDFromURL(%q) = (%q, %v), want (%q, %v)", c.in, id, ok, c.id, c.ok)
		}
	}
}

func TestArXivFetchWithoutR2G(t *testing.T) {
	// No R2GBaseURL → Phase B fallback: ErrNotApplicable, URL echoed.
	a := NewArXiv()
	c, err := a.Fetch(context.Background(), "http://arxiv.org/abs/1706.03762v5")
	if !errors.Is(err, ErrNotApplicable) {
		t.Errorf("err = %v, want ErrNotApplicable", err)
	}
	if c.URL != "http://arxiv.org/abs/1706.03762v5" {
		t.Errorf("URL = %q, want echoed input", c.URL)
	}
}

func TestArXivFetchDeepRead(t *testing.T) {
	t.Setenv("NANO_RESEARCH_WORKSPACE", t.TempDir())

	// Fake arXiv PDF host.
	var pdfPath string
	pdfSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		pdfPath = req.URL.Path
		w.Header().Set("Content-Type", "application/pdf")
		_, _ = w.Write(fakePDF)
	}))
	defer pdfSrv.Close()

	// Fake r2g: assert multipart shape, return R2R-style success.
	var gotContentType, gotFilename, gotMetadata string
	var gotFileBytes []byte
	r2gSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/v3/documents" || req.Method != http.MethodPost {
			t.Errorf("r2g got %s %s, want POST /v3/documents", req.Method, req.URL.Path)
		}
		if err := req.ParseMultipartForm(64 << 20); err != nil {
			t.Fatalf("parse multipart: %v", err)
		}
		gotMetadata = req.FormValue("metadata")
		file, hdr, err := req.FormFile("file")
		if err != nil {
			t.Fatalf("file field: %v", err)
		}
		defer file.Close()
		gotFilename = hdr.Filename
		gotContentType = hdr.Header.Get("Content-Type")
		gotFileBytes, _ = io.ReadAll(file)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"results":{"message":"Document created and ingested successfully.","document_id":"11111111-2222-3333-4444-555555555555","task_id":null}}`))
	}))
	defer r2gSrv.Close()

	a := &ArXiv{
		PDFBaseURL: pdfSrv.URL,
		R2GBaseURL: r2gSrv.URL,
		HTTPClient: pdfSrv.Client(),
	}
	hitURL := "http://arxiv.org/abs/1706.03762v5"
	c, err := a.Fetch(context.Background(), hitURL)
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}

	if pdfPath != "/pdf/1706.03762v5" {
		t.Errorf("pdf path = %q, want /pdf/1706.03762v5", pdfPath)
	}
	if gotFilename != "1706.03762v5.pdf" {
		t.Errorf("filename = %q", gotFilename)
	}
	if gotContentType != "application/pdf" {
		t.Errorf("part content-type = %q, want application/pdf", gotContentType)
	}
	if string(gotFileBytes) != string(fakePDF) {
		t.Errorf("uploaded bytes differ from downloaded PDF")
	}
	for _, want := range []string{`"url":"` + hitURL + `"`, `"source":"arxiv"`} {
		if !strings.Contains(gotMetadata, want) {
			t.Errorf("metadata %q missing %q", gotMetadata, want)
		}
	}

	if c.URL != hitURL {
		t.Errorf("URL = %q, want echoed input", c.URL)
	}
	if c.Title != "arXiv:1706.03762v5" {
		t.Errorf("Title = %q", c.Title)
	}
	if !strings.Contains(c.Snippet, "11111111-2222-3333-4444-555555555555") {
		t.Errorf("Snippet = %q, want r2g document id", c.Snippet)
	}
	if c.ArtifactPath == "" {
		t.Fatal("ArtifactPath empty")
	}
	if filepath.Base(c.ArtifactPath) != "1706.03762v5.pdf" {
		t.Errorf("artifact name = %q", filepath.Base(c.ArtifactPath))
	}
	stash, err := os.ReadFile(c.ArtifactPath)
	if err != nil {
		t.Fatalf("read stash: %v", err)
	}
	if string(stash) != string(fakePDF) {
		t.Errorf("stashed bytes differ from downloaded PDF")
	}
}

func TestArXivFetchAlreadyIngested(t *testing.T) {
	t.Setenv("NANO_RESEARCH_WORKSPACE", t.TempDir())

	pdfSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write(fakePDF)
	}))
	defer pdfSrv.Close()
	r2gSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"detail":"document already ingested"}`))
	}))
	defer r2gSrv.Close()

	a := &ArXiv{PDFBaseURL: pdfSrv.URL, R2GBaseURL: r2gSrv.URL, HTTPClient: pdfSrv.Client()}
	c, err := a.Fetch(context.Background(), "http://arxiv.org/abs/1810.04805v2")
	if err != nil {
		t.Fatalf("Fetch on 409 = %v, want nil (already ingested is success)", err)
	}
	if c.ArtifactPath == "" {
		t.Error("ArtifactPath empty on 409 path")
	}
}

func TestArXivFetchR2GFailure(t *testing.T) {
	t.Setenv("NANO_RESEARCH_WORKSPACE", t.TempDir())

	pdfSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = w.Write(fakePDF)
	}))
	defer pdfSrv.Close()
	r2gSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		http.Error(w, `{"detail":"embed failed"}`, http.StatusBadGateway)
	}))
	defer r2gSrv.Close()

	a := &ArXiv{PDFBaseURL: pdfSrv.URL, R2GBaseURL: r2gSrv.URL, HTTPClient: pdfSrv.Client()}
	c, err := a.Fetch(context.Background(), "http://arxiv.org/abs/1810.04805v2")
	if err == nil {
		t.Fatal("Fetch = nil error, want r2g ingest error")
	}
	// The stash still happened — callers can retry ingest without
	// re-downloading if they want.
	if c.ArtifactPath == "" {
		t.Error("ArtifactPath empty; stash should precede ingest")
	}
}

func TestArXivFetchDownloadError(t *testing.T) {
	t.Setenv("NANO_RESEARCH_WORKSPACE", t.TempDir())

	pdfSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		http.NotFound(w, req)
	}))
	defer pdfSrv.Close()

	a := &ArXiv{PDFBaseURL: pdfSrv.URL, R2GBaseURL: "http://unused.invalid", HTTPClient: pdfSrv.Client()}
	if _, err := a.Fetch(context.Background(), "http://arxiv.org/abs/9999.00000v1"); err == nil {
		t.Fatal("Fetch on 404 PDF = nil error, want error")
	}
}

func TestArXivFetchUnparseableURL(t *testing.T) {
	a := &ArXiv{R2GBaseURL: "http://unused.invalid"}
	if _, err := a.Fetch(context.Background(), "https://example.com/not-arxiv"); err == nil {
		t.Fatal("Fetch on non-arXiv URL = nil error, want error")
	}
	if _, err := a.Fetch(context.Background(), ""); err == nil {
		t.Fatal("Fetch on empty URL = nil error, want error")
	}
}
