package workflows

import (
	"context"

	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/strategies"
)

// Strategy_DualConfidenceWithRejectionWorkflow is the per-strategy child
// workflow for dual_confidence_with_rejection. Wrapper mirrors
// Strategy_IterativeRefinementWorkflow; strategy lives in
// searchcore/strategies/dual_confidence.go. Name matches
// PerStrategyWorkflowName("dual_confidence_with_rejection").
func Strategy_DualConfidenceWithRejectionWorkflow(wfCtx workflow.Context, in searchcore.Input) (searchcore.Output, error) {
	logger := workflow.GetLogger(wfCtx)
	logger.Info("strategy start", "id", "dual_confidence_with_rejection", "question_id", in.QuestionID.String())
	deps := newWorkflowDeps(wfCtx)
	goCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out, err := (strategies.DualConfidence{}).Run(goCtx, in, deps)
	if err != nil {
		return searchcore.Output{}, err
	}
	if ShouldContinueAsNew(wfCtx) {
		logger.Warn("strategy workflow nearing event-count cap; carry-state continue-as-new not implemented for dual_confidence_with_rejection (bounded loop)")
	}
	return out, nil
}
