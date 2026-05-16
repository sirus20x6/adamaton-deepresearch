package activities

import (
	"context"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/internal/memory"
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
