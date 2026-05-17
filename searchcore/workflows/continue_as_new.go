package workflows

import "go.temporal.io/sdk/workflow"

// MaxEventsBeforeContinue is the threshold at which a strategy workflow
// should continue-as-new with carried state. Temporal recommends staying
// under 50k events per execution; 40k leaves headroom for the activities
// the dispatcher invokes after the child returns.
const MaxEventsBeforeContinue = 40_000

// ShouldContinueAsNew reports whether the current workflow execution has
// accumulated enough history that strategies should continue-as-new.
// Strategies call this once per outer loop iteration and, if true,
// pack their accumulated state and call workflow.NewContinueAsNewError.
func ShouldContinueAsNew(ctx workflow.Context) bool {
	return workflow.GetInfo(ctx).GetCurrentHistoryLength() > MaxEventsBeforeContinue
}
