package workflows

import (
	"context"

	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/strategies"
)

// Strategy_IterdragWorkflow is the per-strategy child workflow for the
// iterdrag strategy. Wrapper shape mirrors the other B.5 strategies; the
// strategy logic (depth-first sub-question chain with derives_from edges)
// lives in searchcore/strategies/iterdrag.go.
//
// Workflow name shape is dictated by PerStrategyWorkflowName("iterdrag"),
// which evaluates to "Strategy_IterdragWorkflow".
func Strategy_IterdragWorkflow(wfCtx workflow.Context, in searchcore.Input) (searchcore.Output, error) {
	logger := workflow.GetLogger(wfCtx)
	logger.Info("strategy start", "id", "iterdrag", "question_id", in.QuestionID.String())

	deps := newWorkflowDeps(wfCtx)
	s := strategies.IterDrag{}

	goCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out, err := s.Run(goCtx, in, deps)
	if err != nil {
		return searchcore.Output{}, err
	}
	// iterdrag's chain is bounded by Budget.MaxAdapterCalls/3 (default 4); the
	// loop should never approach the 40k-event cap. If it ever does, the chain
	// state (chainQA + runningSynth) would need to ride through a typed
	// continue-as-new payload — not implemented here.
	if ShouldContinueAsNew(wfCtx) {
		logger.Warn("strategy workflow nearing event-count cap; carry-state continue-as-new not implemented for iterdrag (bounded chain)")
	}
	return out, nil
}
