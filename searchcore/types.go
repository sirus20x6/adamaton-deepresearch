package searchcore

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Strategy is a recipe for "given a question, build up evidence and produce
// claims." Each strategy is invoked from a Temporal child workflow that calls
// leaf activities (LLM, adapter fetch, claim batch write). Strategies are
// pure Go orchestrators: they hold zero infrastructure references — all
// side effects flow through Deps.
//
// IDs are stable and version-bumped; they join evo.strategy_perf in Phase C.
// QuestionClass is a hint to the future planner; pairs with Input.QuestionClass.
type Strategy interface {
	ID() string
	QuestionClass() []string
	Run(ctx context.Context, in Input, deps Deps) (Output, error)
}

// Mode controls how a strategy is invoked. Phase B uses ModeFresh for
// top-level questions and ModeLeaf for planner sub-questions; Phase C
// will use ModeCounterSearch for the adversarial red-team replay against
// existing claim subgraphs.
type Mode int

const (
	ModeFresh Mode = iota
	ModeLeaf
	ModeCounterSearch
)

// Budget is a strategy's resource envelope. ctx deadline is the hard kill;
// MaxWallClock is a soft target. Token and adapter caps are enforced by
// the strategy itself (best-effort).
//
// Tuning knobs with per-strategy defaults:
//   - JaccardAlignThreshold: token-set Jaccard floor for dual-confidence
//     agreement. 0 → strategy uses its built-in default (0.6).
//   - OrphanCarryCap: max hits carried forward as orphans per iteration in
//     iterative-refinement. 0 → strategy uses its built-in default (12).
type Budget struct {
	MaxLLMTokens          int
	MaxAdapterCalls       int
	MaxWallClock          time.Duration
	JaccardAlignThreshold float64 // 0 → default 0.6
	OrphanCarryCap        int     // 0 → default 12
}

// MemorySnapshot is what the strategy reads from cross-run memory. Fetched
// by the workflow (capped at 100 insights + 200 claim refs), never by the
// strategy directly. Insights are recency- or embedder-ranked depending on
// the MemoryReader implementation.
type MemorySnapshot struct {
	Insights    []MemoryInsight
	PriorClaims []ClaimRef
}

type MemoryInsight struct {
	ID        int64
	Title     string
	Body      string
	Domain    string
	CreatedAt time.Time
}

// ClaimRef is a lightweight pointer to a previously-emitted claim.
// Used for cross-run priors and (in Phase C) adversarial seed claims.
type ClaimRef struct {
	ID         uuid.UUID
	QuestionID uuid.UUID
	Text       string
	NSources   int
}

// Input is what the dispatcher passes to a strategy.
type Input struct {
	RunID         uuid.UUID
	QuestionID    uuid.UUID
	Parent        *uuid.UUID
	Question      string
	QuestionClass string
	Budget        Budget
	Memory        MemorySnapshot
	Mode          Mode
	SeedClaims    []ClaimRef
}

// Output is what a strategy returns to the dispatcher. Claim and evidence
// BODIES were already sunk via Deps.Sink during the run; Output carries IDs
// only to keep payloads under Temporal's 2 MB activity cap.
type Output struct {
	Summary       string
	ClaimIDs      []uuid.UUID
	EvidenceIDs   []uuid.UUID
	SourcesUsed   []SourceUsage
	StoppedReason string
	LastTraceID   *uuid.UUID
}

// SourceUsage feeds the Phase C confidence-calibration activity and
// strategy_perf logging.
type SourceUsage struct {
	SourceID  string
	AdapterID string
	NHits     int
	AvgTrust  float64
}

// Claim is one structured claim emitted via ClaimSink.
//
// ID is minted by the sink (PgSink mints a fresh uuid.UUID on EmitClaim and
// returns it; MemSink does the same). Callers that need to reference the
// claim from Evidence or ClaimEdge can do so without waiting for a round-trip:
// EmitClaim returns the ID, and the activity insert uses ON CONFLICT (id) DO
// NOTHING so a Temporal retry is idempotent. Phase B.3 design note: the
// originally-spec'd Claim had no ID field; round-tripping ID via the activity
// batch payload is cleaner than tracking parallel slices.
type Claim struct {
	ID         uuid.UUID
	RunID      uuid.UUID
	QuestionID uuid.UUID
	StrategyID string
	Mode       Mode
	Text       string
	NSources   int
	TraceID    *uuid.UUID
}

// Evidence is one source-backed snippet supporting (or contradicting,
// via the future stance/polarity column in Phase C) a claim.
//
// ID is minted by the sink (see Claim.ID for the same rationale).
type Evidence struct {
	ID          uuid.UUID
	ClaimID     uuid.UUID
	SourceID    string
	SourceTrust float64
	URL         string
	Snippet     string
}

// ClaimEdge is a relationship between two claims in the graph.
//
// ID is minted by the sink (see Claim.ID for the same rationale).
type ClaimEdge struct {
	ID         uuid.UUID
	SrcClaimID uuid.UUID
	DstClaimID uuid.UUID
	Kind       EdgeKind
	Weight     float64
}

type EdgeKind string

const (
	EdgeSupports    EdgeKind = "supports"
	EdgeContradicts EdgeKind = "contradicts"
	EdgeElaborates  EdgeKind = "elaborates"
	EdgeDerivesFrom EdgeKind = "derives_from"
)

// OrphanRow records one AdapterHit the LLM saw in an iteration's prompt
// but did not cite in its SYNTHESIS or NEXT_QUERY. The strategy carries
// orphans forward to subsequent iterations and may "resurrect" them if
// the LLM ends up citing the orphan in a later iter.
//
// TGS-RAG Channel 2 (arxiv 2605.05643), hit-level granularity. Entity-
// level orphans are deferred to a future phase — searchcore adapters
// return free-text snippets, so the hit is the natural unit.
//
// ID is minted by the sink (see Claim.ID for the same rationale).
type OrphanRow struct {
	ID                uuid.UUID
	RunID             uuid.UUID
	QuestionID        uuid.UUID
	StrategyID        string
	CapturedInIter    int
	Hit               AdapterHit
	ResurrectedInIter *int // nil until MarkResurrected stamps it
}
