// Package workflows contains the strategy-dispatcher and (in B.5) per-strategy
// child workflows. The dispatcher resolves strategy_id → child workflow name
// and executes it; per-strategy workflows are the long-running Go orchestrators
// that call leaf activities and write to ClaimSink.
package workflows

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// WorkflowStrategyDispatch is the registered workflow name used by callers
// that ExecuteChildWorkflow this from nano-research's DEEP_SEARCH stage.
const WorkflowStrategyDispatch = "StrategyDispatchWorkflow"

// PerStrategyWorkflowName converts a Strategy.ID() to its child workflow name.
// Convention: "iterative_refinement" → "Strategy_IterativeRefinementWorkflow".
// snake_case → CamelCase; B.5 strategy workflows register with these names.
func PerStrategyWorkflowName(strategyID string) string {
	return "Strategy_" + snakeToCamel(strategyID) + "Workflow"
}

// DispatchInput is the dispatcher's argument: the registered strategy ID
// plus the searchcore.Input the per-strategy child workflow consumes.
type DispatchInput struct {
	StrategyID string
	StrategyIn searchcore.Input
}

// DispatchOutput is the dispatcher's result: the per-strategy
// searchcore.Output plus the wall-clock elapsed (sourced from
// workflow.Now so it's deterministic across history replay).
type DispatchOutput struct {
	StrategyOut searchcore.Output
	ElapsedMs   int64
}

// StrategyDispatchWorkflow looks up the per-strategy child workflow by name
// and executes it. The child does its own continue-as-new bookkeeping;
// this dispatcher just owns the round-trip.
//
// Failure modes:
//   - empty StrategyID → returns error immediately.
//   - per-strategy workflow not registered → Temporal returns a clear error.
//   - child workflow fails → propagated.
func StrategyDispatchWorkflow(ctx workflow.Context, in DispatchInput) (DispatchOutput, error) {
	logger := workflow.GetLogger(ctx)
	if in.StrategyID == "" {
		return DispatchOutput{}, fmt.Errorf("StrategyDispatchWorkflow: StrategyID required")
	}
	wfName := PerStrategyWorkflowName(in.StrategyID)
	logger.Info("strategy dispatch", "strategy_id", in.StrategyID, "child", wfName)

	childOpts := workflow.ChildWorkflowOptions{
		WorkflowExecutionTimeout: 6 * time.Hour,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			// Child strategies handle internal retries on individual
			// activities; dispatcher retries are coarse so a wedged
			// strategy doesn't loop forever at the outer layer.
			MaximumAttempts: 2,
		},
	}
	ctxChild := workflow.WithChildOptions(ctx, childOpts)

	start := workflow.Now(ctx)
	var out searchcore.Output
	if err := workflow.ExecuteChildWorkflow(ctxChild, wfName, in.StrategyIn).Get(ctxChild, &out); err != nil {
		return DispatchOutput{}, fmt.Errorf("strategy %q: %w", in.StrategyID, err)
	}
	elapsed := workflow.Now(ctx).Sub(start).Milliseconds()
	return DispatchOutput{StrategyOut: out, ElapsedMs: elapsed}, nil
}

// snakeToCamel: "iterative_refinement" → "IterativeRefinement".
// Single-pass ASCII-only; the underscore is the segment boundary and is
// consumed, the next byte (if in [a-z]) is upcased. Other bytes pass
// through unchanged.
func snakeToCamel(s string) string {
	out := make([]byte, 0, len(s))
	upNext := true
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '_' {
			upNext = true
			continue
		}
		if upNext && c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		out = append(out, c)
		upNext = false
	}
	return string(out)
}
