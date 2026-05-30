// Package activities holds Temporal activities for the searchcore package.
// Activities are registered with the nano-research worker (see B.8).
package activities

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/sink"
)

// ActWriteClaimBatch is the activity name string used by
// worker.RegisterActivityWithOptions. The sink package duplicates this
// constant as sink.ActWriteClaimBatchName to avoid an import cycle —
// keep the two in sync.
const ActWriteClaimBatch = "WriteClaimBatch"

// WriteClaimBatchDeps holds the activity's dependencies. The Pool is the
// only injected dep today; B.8 will wire it from nano-research's existing
// pgxpool during worker registration.
type WriteClaimBatchDeps struct {
	Pool *pgxpool.Pool
}

// WriteClaimBatchOutput is the activity result. Counts reflect rows
// actually inserted (i.e. excluded by ON CONFLICT (id) DO NOTHING on
// replay), so strategies can update their running totals accurately
// even when Temporal redelivers the activity.
type WriteClaimBatchOutput struct {
	InsertedClaims       int
	InsertedEvidence     int
	InsertedEdges        int
	InsertedOrphans      int
	ResurrectionsApplied int
}

// WriteClaimBatch INSERTs a batch of claims, evidence rows, and claim
// edges in a single transaction. Returns counts so the strategy can
// update its running totals.
//
// Idempotency: caller-minted IDs (via PgSink) + INSERT ... ON CONFLICT
// (id) DO NOTHING. If the same batch is replayed by Temporal (activity
// timeout + retry) re-inserts are no-ops and the function returns 0s
// for the dupe rows.
//
// Order: claims first (parents), then evidence (FK → claim_id), then
// edges (FKs → src_claim_id / dst_claim_id). The whole batch is one
// transaction, so partial-write failures are impossible.
func (d *WriteClaimBatchDeps) WriteClaimBatch(ctx context.Context, b sink.Batch) (WriteClaimBatchOutput, error) {
	if len(b.Claims) == 0 && len(b.Evidence) == 0 && len(b.Edges) == 0 &&
		len(b.Orphans) == 0 && len(b.Resurrections) == 0 {
		return WriteClaimBatchOutput{}, nil
	}
	log := activity.GetLogger(ctx)
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		log.Error("WriteClaimBatch: begin tx failed", "error", err.Error())
		return WriteClaimBatchOutput{}, fmt.Errorf("WriteClaimBatch begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var out WriteClaimBatchOutput

	for _, c := range b.Claims {
		ct, err := tx.Exec(ctx, `
			INSERT INTO evo.research_claims
				(id, run_id, question_id, strategy_id, mode, text, n_sources, trace_id)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
			ON CONFLICT (id) DO NOTHING`,
			c.ID, c.RunID, c.QuestionID, c.StrategyID,
			modeToString(c.Mode), c.Text, c.NSources, c.TraceID)
		if err != nil {
			log.Error("WriteClaimBatch: insert claim failed",
				"claim_id", c.ID,
				"run_id", c.RunID,
				"strategy_id", c.StrategyID,
				"error", err.Error(),
			)
			return WriteClaimBatchOutput{}, fmt.Errorf("insert claim %s: %w", c.ID, err)
		}
		out.InsertedClaims += int(ct.RowsAffected())
	}
	for _, e := range b.Evidence {
		ct, err := tx.Exec(ctx, `
			INSERT INTO evo.research_evidence
				(id, claim_id, source_id, source_trust, url, snippet)
			VALUES ($1,$2,$3,$4,$5,$6)
			ON CONFLICT (id) DO NOTHING`,
			e.ID, e.ClaimID, e.SourceID, e.SourceTrust, e.URL, e.Snippet)
		if err != nil {
			log.Error("WriteClaimBatch: insert evidence failed",
				"evidence_id", e.ID,
				"claim_id", e.ClaimID,
				"source_id", e.SourceID,
				"error", err.Error(),
			)
			return WriteClaimBatchOutput{}, fmt.Errorf("insert evidence %s: %w", e.ID, err)
		}
		out.InsertedEvidence += int(ct.RowsAffected())
	}
	for _, edge := range b.Edges {
		ct, err := tx.Exec(ctx, `
			INSERT INTO evo.claim_edges
				(id, src_claim_id, dst_claim_id, kind, weight)
			VALUES ($1,$2,$3,$4,$5)
			ON CONFLICT (id) DO NOTHING`,
			edge.ID, edge.SrcClaimID, edge.DstClaimID, string(edge.Kind), edge.Weight)
		if err != nil {
			log.Error("WriteClaimBatch: insert edge failed",
				"edge_id", edge.ID,
				"src_claim_id", edge.SrcClaimID,
				"dst_claim_id", edge.DstClaimID,
				"kind", edge.Kind,
				"error", err.Error(),
			)
			return WriteClaimBatchOutput{}, fmt.Errorf("insert edge %s: %w", edge.ID, err)
		}
		out.InsertedEdges += int(ct.RowsAffected())
	}
	for _, o := range b.Orphans {
		ct, err := tx.Exec(ctx, `
			INSERT INTO evo.research_orphans
				(id, run_id, question_id, strategy_id, captured_in_iter,
				 hit_url, hit_title, hit_snippet, hit_trust, resurrected_in_iter)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
			ON CONFLICT (id) DO NOTHING`,
			o.ID, o.RunID, o.QuestionID, o.StrategyID, o.CapturedInIter,
			o.Hit.URL, o.Hit.Title, o.Hit.Snippet, o.Hit.Trust, o.ResurrectedInIter)
		if err != nil {
			log.Error("WriteClaimBatch: insert orphan failed",
				"orphan_id", o.ID,
				"run_id", o.RunID,
				"strategy_id", o.StrategyID,
				"hit_url", o.Hit.URL,
				"error", err.Error(),
			)
			return WriteClaimBatchOutput{}, fmt.Errorf("insert orphan %s: %w", o.ID, err)
		}
		out.InsertedOrphans += int(ct.RowsAffected())
	}
	for _, r := range b.Resurrections {
		ct, err := tx.Exec(ctx, `
			UPDATE evo.research_orphans
			SET resurrected_in_iter = $1
			WHERE run_id = $2 AND question_id = $3
			  AND hit_url = ANY($4)
			  AND resurrected_in_iter IS NULL`,
			r.Iter, r.RunID, r.QuestionID, r.HitURLs)
		if err != nil {
			log.Error("WriteClaimBatch: mark resurrected failed",
				"run_id", r.RunID,
				"question_id", r.QuestionID,
				"iter", r.Iter,
				"error", err.Error(),
			)
			return WriteClaimBatchOutput{}, fmt.Errorf("mark resurrected run=%s iter=%d: %w", r.RunID, r.Iter, err)
		}
		out.ResurrectionsApplied += int(ct.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		log.Error("WriteClaimBatch: commit failed",
			"n_claims", len(b.Claims),
			"n_evidence", len(b.Evidence),
			"n_edges", len(b.Edges),
			"error", err.Error(),
		)
		return WriteClaimBatchOutput{}, fmt.Errorf("WriteClaimBatch commit: %w", err)
	}
	return out, nil
}

// modeToString converts the Mode enum to the string form constrained by
// the evo.research_claims.mode CHECK (mode IN ('fresh','leaf','counter_search')).
// Defaults to "fresh" on unknown values — the planner only emits known modes,
// but defaulting beats a constraint-violation error from a stray int.
func modeToString(m searchcore.Mode) string {
	switch m {
	case searchcore.ModeFresh:
		return "fresh"
	case searchcore.ModeLeaf:
		return "leaf"
	case searchcore.ModeCounterSearch:
		return "counter_search"
	default:
		return "fresh"
	}
}
