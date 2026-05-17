package activities

import (
	"context"
	"strings"

	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/internal/memory"
)

type MemoryDeps struct {
	Client *memory.Client
}

type QueryMemoryInput struct {
	Domain string
	TopK   int
}

type QueryMemoryOutput struct {
	Context     string // markdown block for llmclient.ChatRequest.MemoryContext
	SnippetIDs  []int64
}

func (d *MemoryDeps) QueryMemory(ctx context.Context, in QueryMemoryInput) (QueryMemoryOutput, error) {
	snippets, err := d.Client.Query(ctx, in.Domain, in.TopK)
	if err != nil {
		// Soft failure: return empty so the stage continues without memory.
		return QueryMemoryOutput{}, nil
	}
	out := QueryMemoryOutput{Context: memory.Format(snippets)}
	for _, s := range snippets {
		out.SnippetIDs = append(out.SnippetIDs, s.ID)
	}
	return out, nil
}

// InsertMemoryInput is the activity payload. Soft-failure semantics:
// if Insert returns an error, the activity logs and returns (-1, nil)
// so the workflow continues — memory writes are best-effort, not
// load-bearing for the research artifact pipeline.
type InsertMemoryInput struct {
	Domain string
	Title  string
	Body   string
	Tags   []string
}

type InsertMemoryOutput struct {
	InsightID int64 // -1 if soft-failed
}

func (d *MemoryDeps) InsertMemory(ctx context.Context, in InsertMemoryInput) (InsertMemoryOutput, error) {
	id, err := d.Client.Insert(ctx, memory.InsertInput{
		Domain: in.Domain, Title: in.Title, Body: in.Body, Tags: in.Tags,
	})
	if err != nil {
		// Soft-fail: log via activity logger and return -1.
		activity.GetLogger(ctx).Warn("InsertMemory failed (continuing)", "err", err.Error())
		return InsertMemoryOutput{InsightID: -1}, nil
	}
	return InsertMemoryOutput{InsightID: id}, nil
}

// QueryMemoryByEmbeddingInput is the activity payload for vector-similarity
// memory retrieval. Mirrors QueryMemoryInput but ranks by cosine distance
// to Embedding instead of by recency within a Domain prefix.
type QueryMemoryByEmbeddingInput struct {
	Embedding []float32
	TopK      int
	// Optional: if non-empty, filter results to insights whose domain
	// starts with this prefix. Empty = no filter.
	DomainPrefix string
}

type QueryMemoryByEmbeddingOutput struct {
	Snippets   []memory.Snippet
	Context    string // pre-rendered markdown for ChatRequest.MemoryContext
	SnippetIDs []int64
}

func (d *MemoryDeps) QueryMemoryByEmbedding(ctx context.Context, in QueryMemoryByEmbeddingInput) (QueryMemoryByEmbeddingOutput, error) {
	snippets, err := d.Client.QueryByEmbedding(ctx, in.Embedding, in.TopK)
	if err != nil {
		return QueryMemoryByEmbeddingOutput{}, nil // soft-fail — strategy continues without memory
	}
	if in.DomainPrefix != "" {
		filtered := snippets[:0]
		for _, s := range snippets {
			if strings.HasPrefix(s.Domain, in.DomainPrefix) {
				filtered = append(filtered, s)
			}
		}
		snippets = filtered
	}
	out := QueryMemoryByEmbeddingOutput{Snippets: snippets, Context: memory.Format(snippets)}
	for _, s := range snippets {
		out.SnippetIDs = append(out.SnippetIDs, s.ID)
	}
	return out, nil
}
