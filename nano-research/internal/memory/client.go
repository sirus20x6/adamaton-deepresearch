// Package memory is the nano-research wrapper around evo.insights queries.
// v1 ships a recency-ordered domain match; an embedder-based ranking will
// be folded in once we have a research-shaped insight corpus that warrants
// it (today the table is small and recency is fine).
package memory

import (
	"context"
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
