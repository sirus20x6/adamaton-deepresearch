package memory

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestInsertRoundTrip exercises Client.Insert + Client.Query against a real
// Postgres + pgvector database. Skipped unless NANO_TEST_DSN points at a
// Postgres instance with the evolve migrations already applied (the
// evo.insights table must exist). Pattern mirrors other gated integration
// tests in the umbrella (workflowstore/store_test.go).
func TestInsertRoundTrip(t *testing.T) {
	dsn := os.Getenv("NANO_TEST_DSN")
	if dsn == "" {
		t.Skip("set NANO_TEST_DSN to run")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	c := &Client{Pool: pool}

	// Use a per-test domain so concurrent runs don't collide and so we
	// can fish our row back out with Query's prefix match.
	domain := "research/test-insert-" + time.Now().UTC().Format("20060102-150405.000000000")
	title := "test insert title"
	body := "test insert body — round-trip check"
	tags := []string{"unit-test", "memory.Insert"}

	id, err := c.Insert(ctx, InsertInput{
		Domain: domain,
		Title:  title,
		Body:   body,
		Tags:   tags,
	})
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if id <= 0 {
		t.Fatalf("Insert returned non-positive id: %d", id)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM evo.insights WHERE id = $1`, id)
	})

	snippets, err := c.Query(ctx, domain, 5)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(snippets) != 1 {
		t.Fatalf("Query returned %d snippets, want 1", len(snippets))
	}
	got := snippets[0]
	if got.ID != id {
		t.Errorf("snippet.ID = %d, want %d", got.ID, id)
	}
	if got.Title != title {
		t.Errorf("snippet.Title = %q, want %q", got.Title, title)
	}
	if got.Body != body {
		t.Errorf("snippet.Body = %q, want %q", got.Body, body)
	}
	if got.Domain != domain {
		t.Errorf("snippet.Domain = %q, want %q", got.Domain, domain)
	}
	if len(got.Tags) != len(tags) {
		t.Errorf("snippet.Tags len = %d, want %d", len(got.Tags), len(tags))
	}
}

// TestInsertValidatesRequiredFields makes sure the empty-field guard
// fires before we touch the database, so it runs without NANO_TEST_DSN.
func TestInsertValidatesRequiredFields(t *testing.T) {
	c := &Client{Pool: nil} // never reached
	ctx := context.Background()

	cases := []struct {
		name string
		in   InsertInput
	}{
		{"empty domain", InsertInput{Domain: "", Title: "t", Body: "b"}},
		{"empty title", InsertInput{Domain: "research/x", Title: "", Body: "b"}},
		{"empty body", InsertInput{Domain: "research/x", Title: "t", Body: ""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := c.Insert(ctx, tc.in); err == nil {
				t.Fatalf("expected validation error, got nil")
			}
		})
	}
}
