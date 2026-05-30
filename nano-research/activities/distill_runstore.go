package activities

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"
)

// DistillRunStoreDeps owns the bookkeeping activity that advances the
// evo.distill_runs row through its lifecycle (pending → dataprep →
// training → eval → promoted | rejected | failed). Kept as a separate
// activity so the workflow stays readable and so unit tests can stub
// the DB independently from the LLM/dispatch activities.
type DistillRunStoreDeps struct {
	Pool *pgxpool.Pool
}

// MarkDistillStatusActivityInput mirrors workflows.MarkDistillStatusInput
// — duplicated as a flat type here so the activities package doesn't
// import workflows (avoids the activity↔workflow cycle). JSON tags are
// identical so Temporal's payload codec round-trips one into the other.
type MarkDistillStatusActivityInput struct {
	DistillRunID uuid.UUID `json:"distill_run_id"`
	Status       string    `json:"status"`
	SampleCount  int       `json:"sample_count,omitempty"`
	AdapterPath  string    `json:"adapter_path,omitempty"`
	EvalOldMean  float64   `json:"eval_old_mean,omitempty"`
	EvalNewMean  float64   `json:"eval_new_mean,omitempty"`
	EvalDelta    float64   `json:"eval_delta,omitempty"`
	NewModelID   string    `json:"new_model_id,omitempty"`
	Error        string    `json:"error,omitempty"`
	Completed    bool      `json:"completed,omitempty"`
	Reason       string    `json:"reason,omitempty"`
}

// MarkStatus updates evo.distill_runs. Optional fields are skipped via
// COALESCE so callers don't have to fetch-then-write. Completed=true
// stamps completed_at=NOW().
func (d *DistillRunStoreDeps) MarkStatus(ctx context.Context, in MarkDistillStatusActivityInput) error {
	if d.Pool == nil {
		return errors.New("DistillRunStoreDeps: Pool nil")
	}
	if in.Status == "" {
		return errors.New("DistillRunStoreDeps: Status required")
	}

	// We nil-coalesce numeric optionals by passing pointers. pgx
	// handles *float64/*int → NULL where the column allows.
	var sampleCount *int
	if in.SampleCount > 0 {
		s := in.SampleCount
		sampleCount = &s
	}
	var adapterPath *string
	if in.AdapterPath != "" {
		adapterPath = &in.AdapterPath
	}
	var oldMean, newMean, delta *float64
	if in.EvalOldMean != 0 || in.EvalNewMean != 0 || in.EvalDelta != 0 {
		o, n, d := in.EvalOldMean, in.EvalNewMean, in.EvalDelta
		oldMean, newMean, delta = &o, &n, &d
	}
	var newModelID *string
	if in.NewModelID != "" {
		newModelID = &in.NewModelID
	}
	var errText *string
	if in.Error != "" || in.Reason != "" {
		merged := in.Error
		if in.Reason != "" {
			if merged != "" {
				merged += "; "
			}
			merged += in.Reason
		}
		errText = &merged
	}

	_, err := d.Pool.Exec(ctx, `
		UPDATE evo.distill_runs SET
		  status        = $2,
		  sample_count  = COALESCE($3, sample_count),
		  adapter_path  = COALESCE($4, adapter_path),
		  eval_old_mean = COALESCE($5, eval_old_mean),
		  eval_new_mean = COALESCE($6, eval_new_mean),
		  eval_delta    = COALESCE($7, eval_delta),
		  new_model_id  = COALESCE($8, new_model_id),
		  error         = COALESCE($9, error),
		  completed_at  = CASE WHEN $10 THEN NOW() ELSE completed_at END
		WHERE id = $1`,
		in.DistillRunID, in.Status,
		sampleCount, adapterPath,
		oldMean, newMean, delta,
		newModelID, errText, in.Completed,
	)
	if err != nil {
		activity.GetLogger(ctx).Error("MarkStatus: DB update failed",
			"distill_run_id", in.DistillRunID,
			"status", in.Status,
			"error", err.Error(),
		)
		return fmt.Errorf("MarkStatus distill_run=%s status=%s: %w", in.DistillRunID, in.Status, err)
	}
	return nil
}
