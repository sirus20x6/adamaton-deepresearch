package sources

import (
	"context"
	"errors"
	"testing"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// stubAdapter is a minimal Adapter for testing SetImpl plumbing without
// any network. Search returns a single hit echoing the query so the test
// can assert the query was threaded through; Fetch returns the URL it
// was given.
type stubAdapter struct {
	id    string
	trust float64
}

func (s *stubAdapter) ID() string     { return s.id }
func (s *stubAdapter) Trust() float64 { return s.trust }

func (s *stubAdapter) Search(_ context.Context, query string, n int) ([]searchcore.AdapterHit, error) {
	return []searchcore.AdapterHit{
		{URL: "stub://" + s.id, Title: query, Snippet: "stub", Trust: s.trust},
	}, nil
}

func (s *stubAdapter) Fetch(_ context.Context, hitURL string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{URL: hitURL, Title: s.id}, nil
}

func TestSet(t *testing.T) {
	stub1 := &stubAdapter{id: "stub1", trust: 0.5}
	stub2 := &stubAdapter{id: "stub2", trust: 0.7}
	set := NewSet(stub1, stub2)

	if !set.Has(stub1.ID()) {
		t.Errorf("expected Has(%q) = true", stub1.ID())
	}
	if !set.Has(stub2.ID()) {
		t.Errorf("expected Has(%q) = true", stub2.ID())
	}
	if set.Has("nope") {
		t.Errorf("expected Has(\"nope\") = false")
	}

	// Search on a known adapter threads the query through.
	hits, err := set.Search(context.Background(), "stub1", "hello", 5)
	if err != nil {
		t.Fatalf("Search(stub1) returned error: %v", err)
	}
	if len(hits) != 1 || hits[0].Title != "hello" {
		t.Errorf("unexpected hits: %+v", hits)
	}

	// Search on an unknown adapter returns an error.
	_, err = set.Search(context.Background(), "unknown", "q", 5)
	if err == nil {
		t.Errorf("expected error for unknown adapter ID")
	}

	// Fetch on an unknown adapter returns an error.
	_, err = set.Fetch(context.Background(), "unknown", "https://example.com")
	if err == nil {
		t.Errorf("expected error for unknown adapter ID on Fetch")
	}

	// Compile-time check that SetImpl satisfies the strategy-facing interface.
	var _ searchcore.AdapterSet = set

	// And ErrNotApplicable is a sentinel that callers can match on.
	if !errors.Is(ErrNotApplicable, ErrNotApplicable) {
		t.Errorf("ErrNotApplicable should equal itself")
	}
}
