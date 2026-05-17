package searchcore

import (
	"context"

	"github.com/google/uuid"
	"github.com/sirupsen/logrus"
	"github.com/sirus20x6/adamaton-core/llmclient"
)

// Deps is the infrastructure handle a strategy receives at runtime.
// All side effects go through these interfaces; strategies never see
// pgxpool, http.Client, or *llmclient.Client directly. Tests inject
// in-memory implementations; production wires Temporal activities.
type Deps struct {
	LLM      LLMRunner
	Adapters AdapterSet
	Sink     ClaimSink
	Skills   SkillsClient
	Memory   MemoryReader
	Logger   logrus.FieldLogger
}

// LLMRunner is the strategy-side LLM contract. In production this is a
// closure over workflow.ExecuteActivity(ActCallLLM); in tests it's a
// fake that returns canned responses. Same shape as llmclient.Client.Complete
// so the prod wrapper is one line.
type LLMRunner interface {
	Complete(ctx context.Context, req llmclient.ChatRequest) (llmclient.ChatResponse, error)
}

// AdapterSet exposes the registered source adapters. Strategies call
// Fetch with a logical AdapterID ("searxng", "arxiv", "github", ...);
// implementations live in searchcore/sources/. Adapters can be added
// without strategies changing.
//
// The concrete Adapter interface lives in searchcore/sources/types.go
// and is intentionally NOT imported here to keep types.go cycle-free.
// The strategy receives only the slim view it needs: ID + Search + Fetch.
type AdapterSet interface {
	Has(adapterID string) bool
	Search(ctx context.Context, adapterID, query string, n int) ([]AdapterHit, error)
	Fetch(ctx context.Context, adapterID, hitURL string) (AdapterContent, error)
}

// AdapterHit is the lightweight result of a search. Bodies are NOT inlined —
// large content lands on disk via Fetch.
type AdapterHit struct {
	URL     string
	Title   string
	Snippet string
	Trust   float64
}

// AdapterContent is the fetched body of a single hit. ArtifactPath is
// workspace-relative; the body itself stays on disk to dodge Temporal's
// 2 MB activity payload cap.
type AdapterContent struct {
	URL          string
	Title        string
	Snippet      string
	ArtifactPath string
}

// ClaimSink batches Claim / Evidence / Edge writes. Production wraps a
// Temporal WriteClaimBatch activity; tests use an in-memory implementation
// (searchcore/sink/mem.go) for unit tests and for the future critique
// strategy that wants to inspect what its parent would have written.
//
// Implementations MUST be safe for sequential use within one strategy run;
// concurrent strategies use separate sink instances.
//
// Flush is called at strategy completion; sink implementations may also
// flush internally on a row-count or wall-clock threshold (production
// batches at 200 rows or 5s wall-clock).
type ClaimSink interface {
	EmitClaim(ctx context.Context, c Claim) (uuid.UUID, error)
	EmitEvidence(ctx context.Context, e Evidence) (uuid.UUID, error)
	EmitEdge(ctx context.Context, e ClaimEdge) error
	// PersistOrphans records hit-level orphans for the TGS-RAG Channel 2
	// audit trail. See OrphanRow. Empty input is a no-op.
	PersistOrphans(ctx context.Context, rows []OrphanRow) error
	// MarkResurrected stamps resurrected_in_iter on existing orphan rows
	// that match (run, question, hit_url) and currently have a NULL stamp.
	// Empty hitURLs is a no-op. Idempotent under Temporal retry: only the
	// first stamp wins (WHERE resurrected_in_iter IS NULL).
	MarkResurrected(ctx context.Context, runID, questionID uuid.UUID, hitURLs []string, iter int) error
	Flush(ctx context.Context) error
}

// SkillsClient pulls per-stage skill context from the knowledge sub-repo's
// skills-rae service. Returns a markdown block to inject into
// ChatRequest.SkillContext.
type SkillsClient interface {
	Compile(ctx context.Context, query string, topK int, budgetTokens int) (string, error)
}

// MemoryReader queries evo.insights. Phase B starts with the recency-ordered
// Query (compatible with internal/memory.Client.Query). B.7 will add
// QueryByEmbedding for vector-similarity ranking.
type MemoryReader interface {
	Query(ctx context.Context, domain string, topK int) ([]MemoryInsight, error)
	QueryByEmbedding(ctx context.Context, embedding []float32, topK int) ([]MemoryInsight, error)
}
