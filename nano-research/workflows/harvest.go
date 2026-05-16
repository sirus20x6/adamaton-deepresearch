package workflows

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// HarvestCandidatesWorkflow is the daily scan. Tiny — one activity,
// run via a Temporal Schedule the worker registers at startup
// (handled by cmd/nano-research-worker/main.go).
func HarvestCandidatesWorkflow(ctx workflow.Context, _ struct{}) (activities.HarvestOutput, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    5 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)
	var out activities.HarvestOutput
	err := workflow.ExecuteActivity(ctx, ActHarvestCandidates, activities.HarvestInput{}).Get(ctx, &out)
	if err != nil {
		return out, err
	}
	workflow.GetLogger(ctx).Info("harvest complete", "backfilled", out.BackfilledTraces, "new_candidates", out.NewCandidates)
	return out, nil
}
