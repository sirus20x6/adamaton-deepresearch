// Package activities holds the Temporal activities for nano-research.
// Activities are where side effects (DB writes, LLM calls, filesystem,
// subprocess) happen; workflows stay deterministic.
package activities

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/store"
)

// RunsDeps bundles the dependencies for the run-lifecycle activities.
type RunsDeps struct {
	Pool *pgxpool.Pool
}

// MarkRunStatus is the activity ResearchWorkflow uses to advance the
// research_runs.status column through pending → running → completed/failed.
func (d *RunsDeps) MarkRunStatus(ctx context.Context, runID uuid.UUID, status string) error {
	if err := store.MarkStatus(ctx, d.Pool, runID, status); err != nil {
		activity.GetLogger(ctx).Error("MarkRunStatus failed",
			"run_id", runID,
			"status", status,
			"error", err.Error(),
		)
		return fmt.Errorf("MarkRunStatus run=%s status=%s: %w", runID, status, err)
	}
	return nil
}
