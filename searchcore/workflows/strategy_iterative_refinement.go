package workflows

import (
	"context"

	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/strategies"
)

// Strategy_IterativeRefinementWorkflow is the per-strategy child workflow
// invoked by StrategyDispatchWorkflow. It builds a workflow-aware Deps
// (closures over wfCtx for each activity-backed interface), constructs the
// pure-Go strategy, runs it, and returns. The strategy itself lives in
// searchcore/strategies/iterative_refinement.go.
//
// The newWorkflowDeps helper and wf*-prefixed adapter types live in
// workflows/deps.go (moved out of this file in B.5b so each per-strategy
// wrapper stays focused).
func Strategy_IterativeRefinementWorkflow(wfCtx workflow.Context, in searchcore.Input) (searchcore.Output, error) {
	logger := workflow.GetLogger(wfCtx)
	logger.Info("strategy start", "id", "iterative_refinement", "question_id", in.QuestionID.String())

	deps := newWorkflowDeps(wfCtx)
	s := strategies.IterativeRefinement{}

	// Bridge workflow.Context → context.Context. The strategy uses ctx for
	// cancellation/deadline checks; the activity-backed Deps already capture
	// wfCtx internally.
	goCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out, err := s.Run(goCtx, in, deps)
	if err != nil {
		return searchcore.Output{}, err
	}

	// Continue-as-new threshold check. The strategy's outer loop doesn't
	// know about workflow history; we check here after Run returns. For
	// long strategies that will exceed 40k events in a single Run, the
	// strategy itself must support carrying state across runs — that's
	// a B.5b concern for iterdrag. iterative_refinement is bounded at
	// ~4 iterations so this is informational only.
	if ShouldContinueAsNew(wfCtx) {
		logger.Warn("strategy workflow nearing event-count cap; carry-state continue-as-new not implemented for iterative_refinement (bounded loop)")
	}
	return out, nil
}
