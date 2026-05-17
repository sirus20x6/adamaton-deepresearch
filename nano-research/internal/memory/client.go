// Package memory is the nano-research wrapper around evo.insights queries.
// v1 ships a recency-ordered domain match; an embedder-based ranking will
// be folded in once we have a research-shaped insight corpus that warrants
// it (today the table is small and recency is fine).
package memory

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Snippet struct {
	ID        int64
	Title     string
	Body      string
	Domain    string
	Tags      []string
	CreatedAt time.Time
}

type Client struct {
	Pool *pgxpool.Pool
}

// Query returns up to topK recent insights for the given domain. Domain
// match is prefix (e.g. domain="research/" matches "research/relu-gelu").
// Empty domain returns the most recent overall.
func (c *Client) Query(ctx context.Context, domain string, topK int) ([]Snippet, error) {
	if topK <= 0 || topK > 50 {
		topK = 5
	}
	var rows interface {
		Next() bool
		Scan(dest ...any) error
		Close()
	}
	if domain == "" {
		r, err := c.Pool.Query(ctx, `
			SELECT id, title, body, domain, tags, created_at
			  FROM evo.insights
			 ORDER BY created_at DESC LIMIT $1`, topK)
		if err != nil {
			return nil, err
		}
		rows = r
	} else {
		r, err := c.Pool.Query(ctx, `
			SELECT id, title, body, domain, tags, created_at
			  FROM evo.insights
			 WHERE domain LIKE $1
			 ORDER BY created_at DESC LIMIT $2`, domain+"%", topK)
		if err != nil {
			return nil, err
		}
		rows = r
	}
	defer rows.Close()
	out := []Snippet{}
	for rows.Next() {
		var s Snippet
		if err := rows.Scan(&s.ID, &s.Title, &s.Body, &s.Domain, &s.Tags, &s.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// InsertInput is the payload for Client.Insert. Domain follows the
// "research/<topic-slug>" convention used by the Phase A deepsearch stage;
// other writers (evolve, distill harvest) use other domain prefixes — the
// Query path is prefix-match so these stay non-conflicting.
//
// Embedding is left NULL by this write; the evolve loop's embedder
// backfills the HNSW-indexed column nightly. Future-readers using
// QueryByEmbedding (Phase B.7) tolerate NULL embeddings by falling
// back to recency ordering, matching the existing v1 Query semantics.
type InsertInput struct {
	Domain string
	Title  string
	Body   string
	Tags   []string
}

// Insert writes one row into evo.insights and returns its new ID. The
// embedding column is left NULL. Concurrency-safe via the underlying
// pgxpool. Returns a wrapped error on failure; callers (the activity)
// classify and decide whether to retry.
func (c *Client) Insert(ctx context.Context, in InsertInput) (int64, error) {
	if in.Domain == "" || in.Title == "" || in.Body == "" {
		return 0, errors.New("memory.Insert: Domain, Title, Body all required")
	}
	var id int64
	err := c.Pool.QueryRow(ctx, `
		INSERT INTO evo.insights (domain, title, body, tags)
		VALUES ($1, $2, $3, $4)
		RETURNING id`,
		in.Domain, in.Title, in.Body, in.Tags).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("insights insert: %w", err)
	}
	return id, nil
}

// QueryByEmbedding returns up to topK insights ordered by cosine similarity
// to the given embedding. Rows with NULL embedding (not yet backfilled by
// the evolve embedder) are skipped — callers that need recency-only
// results should use Query instead, or merge results from both.
//
// The HNSW index on evo.insights uses vector_cosine_ops, so the operator
// is the pgvector cosine-distance operator `<=>` (smaller = more similar).
//
// Returns the same Snippet shape as Query so callers can swap between
// the two ranking modes without re-shaping their consumers.
func (c *Client) QueryByEmbedding(ctx context.Context, embedding []float32, topK int) ([]Snippet, error) {
	if len(embedding) == 0 {
		return nil, errors.New("memory.QueryByEmbedding: empty embedding")
	}
	if topK <= 0 || topK > 50 {
		topK = 5
	}
	vec := encodePgvector(embedding)
	rows, err := c.Pool.Query(ctx, `
		SELECT id, title, body, domain, tags, created_at
		  FROM evo.insights
		 WHERE embedding IS NOT NULL
		 ORDER BY embedding <=> $1::vector
		 LIMIT $2`, vec, topK)
	if err != nil {
		return nil, fmt.Errorf("insights vector query: %w", err)
	}
	defer rows.Close()
	out := []Snippet{}
	for rows.Next() {
		var s Snippet
		if err := rows.Scan(&s.ID, &s.Title, &s.Body, &s.Domain, &s.Tags, &s.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, nil
}

// encodePgvector serializes a []float32 into pgvector's text representation:
// "[v1,v2,...,vN]" — exactly what the vector type expects on input.
func encodePgvector(v []float32) string {
	if len(v) == 0 {
		return "[]"
	}
	b := make([]byte, 0, len(v)*8)
	b = append(b, '[')
	for i, f := range v {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendFloat(b, float64(f), 'f', -1, 32)
	}
	b = append(b, ']')
	return string(b)
}

// Format renders a slice of snippets into a markdown block suitable for
// llmclient.ChatRequest.MemoryContext. Empty input yields an empty
// string so callers can skip injection.
func Format(snippets []Snippet) string {
	if len(snippets) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("## Memory snippets (prior insights for this domain)\n\n")
	for _, s := range snippets {
		b.WriteString("- **")
		b.WriteString(s.Title)
		b.WriteString("** — ")
		b.WriteString(strings.TrimSpace(s.Body))
		b.WriteString("\n")
	}
	return b.String()
}
