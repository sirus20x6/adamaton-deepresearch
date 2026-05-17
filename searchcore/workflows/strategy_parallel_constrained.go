package workflows

import (
	"context"

	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/strategies"
)

// Strategy_ParallelConstrainedWorkflow is the per-strategy child workflow for
// parallel_constrained. Strategy lives in strategies/parallel_constrained.go;
// implementation is sequential (Temporal determinism) despite the name.
func Strategy_ParallelConstrainedWorkflow(wfCtx workflow.Context, in searchcore.Input) (searchcore.Output, error) {
	logger := workflow.GetLogger(wfCtx)
	logger.Info("strategy start", "id", "parallel_constrained", "question_id", in.QuestionID.String())
	deps := newWorkflowDeps(wfCtx)
	goCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out, err := (strategies.ParallelConstrained{}).Run(goCtx, in, deps)
	if err != nil {
		return searchcore.Output{}, err
	}
	if ShouldContinueAsNew(wfCtx) {
		logger.Warn("strategy workflow nearing event-count cap; continue-as-new not implemented for parallel_constrained")
	}
	return out, nil
}
