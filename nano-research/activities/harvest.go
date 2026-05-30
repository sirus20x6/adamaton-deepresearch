package activities

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
)

// HarvestDeps owns the distillation-candidate harvest activity. It runs
// daily via a Temporal Schedule and:
//
//  1. Backfills previous_trace_id on llm_traces rows where it's NULL by
//     pairing each row with the most-recent prior trace in the same
//     session that's within 30 minutes.
//  2. INSERTs one row in evo.distill_candidates for every (trace,
//     followup) pair that doesn't already have one.
//
// Both queries are idempotent — re-running the harvest is a no-op on
// already-processed rows.
type HarvestDeps struct {
	Pool *pgxpool.Pool
}

type HarvestInput struct{}

type HarvestOutput struct {
	BackfilledTraces int
	NewCandidates    int
}

func (d *HarvestDeps) HarvestCandidates(ctx context.Context, in HarvestInput) (HarvestOutput, error) {
	log := activity.GetLogger(ctx)
	var out HarvestOutput
	// Step 1: chain unchained traces to their nearest prior in-session
	// sibling within a 30-minute window. The correlated subquery picks
	// the most recent prior row that satisfies the window.
	tag, err := d.Pool.Exec(ctx, `
		UPDATE evo.llm_traces b
		   SET previous_trace_id = a.id
		  FROM (
		    SELECT t1.id, t1.session_id, t1.created_at
		      FROM evo.llm_traces t1
		  ) a
		 WHERE b.previous_trace_id IS NULL
		   AND a.session_id = b.session_id
		   AND a.created_at < b.created_at
		   AND b.created_at - a.created_at < interval '30 minutes'
		   AND a.id = (
		     SELECT id FROM evo.llm_traces
		      WHERE session_id = b.session_id AND created_at < b.created_at
		      ORDER BY created_at DESC LIMIT 1
		   )
	`)
	if err != nil {
		log.Error("HarvestCandidates: backfill traces failed", "error", err.Error())
		return out, fmt.Errorf("HarvestCandidates backfill traces: %w", err)
	}
	out.BackfilledTraces = int(tag.RowsAffected())

	// Step 2: insert candidate rows for every chained pair we haven't
	// yet emitted. The UNIQUE constraint on (trace_id, followup_trace_id)
	// prevents duplicates.
	tag, err = d.Pool.Exec(ctx, `
		INSERT INTO evo.distill_candidates
		  (trace_id, followup_trace_id, delta_seconds)
		SELECT a.id, b.id,
		       EXTRACT(EPOCH FROM (b.created_at - a.created_at))::int
		  FROM evo.llm_traces b
		  JOIN evo.llm_traces a ON a.id = b.previous_trace_id
		 WHERE NOT EXISTS (
		   SELECT 1 FROM evo.distill_candidates dc
		    WHERE dc.trace_id = a.id AND dc.followup_trace_id = b.id
		 )
	`)
	if err != nil {
		log.Error("HarvestCandidates: insert candidates failed", "error", err.Error())
		return out, fmt.Errorf("HarvestCandidates insert candidates: %w", err)
	}
	out.NewCandidates = int(tag.RowsAffected())
	return out, nil
}
