package workflows

import (
	"context"

	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/strategies"
)

// Strategy_EvidenceBasedV2Workflow is the per-strategy child workflow for the
// evidence_based_v2 strategy. Wrapper shape mirrors the other B.5 strategies
// (Strategy_IterativeRefinementWorkflow, Strategy_DualConfidenceWithRejectionWorkflow);
// the strategy logic lives in searchcore/strategies/evidence_based_v2.go.
//
// Workflow name shape is dictated by PerStrategyWorkflowName("evidence_based_v2"),
// which evaluates to "Strategy_EvidenceBasedV2Workflow".
func Strategy_EvidenceBasedV2Workflow(wfCtx workflow.Context, in searchcore.Input) (searchcore.Output, error) {
	logger := workflow.GetLogger(wfCtx)
	logger.Info("strategy start", "id", "evidence_based_v2", "question_id", in.QuestionID.String())

	deps := newWorkflowDeps(wfCtx)
	s := strategies.EvidenceBasedV2{}

	goCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out, err := s.Run(goCtx, in, deps)
	if err != nil {
		return searchcore.Output{}, err
	}
	if ShouldContinueAsNew(wfCtx) {
		logger.Warn("strategy workflow nearing event-count cap; carry-state continue-as-new not implemented for evidence_based_v2 (single-pass scan)")
	}
	return out, nil
}
