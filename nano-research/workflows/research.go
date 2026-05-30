package workflows

import (
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/activities"
)

// ResearchWorkflow is the parent that orchestrates the 9-stage pipeline.
// Phase C ships stages 1-4 (IDEATION, PLANNING, SETUP, CODING);
// stages 5-9 (EXECUTION, ANALYSIS, FIGURE_GEN, WRITING, REVIEW) land in
// Phase D and are skipped here with a "skipped" stage output recorded
// so the run completes cleanly.
//
// Phase P: emit named Postgres NOTIFY events at parent transitions
// (run.started / stage.started / stage.finished / run.completed) so
// routes/events.go can push them to the SPA over SSE without polling.
// Failures from EmitEvent are non-fatal — the run carries on, and the
// SPA's existing query polling acts as the fallback path.
func ResearchWorkflow(ctx workflow.Context, in ResearchInput) (ResearchResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("research workflow start", "run_id", in.RunID, "topic", in.Topic, "profile", in.Profile)

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	if err := workflow.ExecuteActivity(ctx, ActMarkRunStatus, in.RunID, "running").Get(ctx, nil); err != nil {
		return ResearchResult{RunID: in.RunID}, err
	}
	emitEvent(ctx, in.RunID, "run.started", map[string]any{
		"topic":   in.Topic,
		"profile": in.Profile,
	})

	priorArtifacts := []StageArtifactRef{}
	priorTrace := map[string]uuid.UUID{}
	artifactCount := 0
	failedStages := []string{}

	stageChildren := []struct {
		Stage        string
		WorkflowName string
	}{
		{StageIdeation, WorkflowStageIdeation},
		{StagePlanning, WorkflowStagePlanning},
		{StageDeepSearch, WorkflowStageDeepSearch},
		{StageSetup, WorkflowStageSetup},
		{StageCoding, WorkflowStageCoding},
		{StageExecution, WorkflowStageExecution},
		{StageAnalysis, WorkflowStageAnalysis},
		{StageFigureGen, WorkflowStageFigureGen},
		{StageWriting, WorkflowStageWriting},
		{StageReview, WorkflowStageReview},
		{StageRefine, WorkflowStageRefine},
	}
	// Shared config propagated to every stage's StageInput. Stage workflows
	// pick out the keys they care about (DEEP_SEARCH reads
	// "use_deep_search"); other stages currently ignore it but it remains
	// the extension point for future opt-in flags.
	stageConfig := map[string]any{
		"use_deep_search":     in.UseDeepSearch,
		"searchcore_strategy": in.SearchcoreStrategy,
	}
	// Each child runs as a child workflow with its own retry policy +
	// timeout; the parent stays small and resumable. Child workflow
	// task queue defaults to the parent's queue.
	//
	// Timeout sized to outlast vLLM bounces: 6h means a stage can
	// retry through hours of vLLM downtime (model swap, OOM, GPU
	// reset) without failing the run. The CallLLM activity inside has
	// MaximumAttempts=0 + 60s capped backoff, so it'll grind on
	// dial-refused until the upstream comes back.
	childOpts := workflow.ChildWorkflowOptions{
		WorkflowExecutionTimeout: 6 * time.Hour,
	}
	ctxChild := workflow.WithChildOptions(ctx, childOpts)

	for _, sc := range stageChildren {
		emitEvent(ctx, in.RunID, "stage.started", map[string]any{
			"stage": sc.Stage,
		})
		stageIn := StageInput{
			RunID:      in.RunID,
			SessionID:  in.SessionID,
			Topic:      in.Topic,
			Profile:    in.Profile,
			Workspace:  in.Workspace,
			Prior:      priorArtifacts,
			PriorTrace: priorTrace,
			Config:     stageConfig,
		}
		var out StageOutput
		err := workflow.ExecuteChildWorkflow(ctxChild, sc.WorkflowName, stageIn).Get(ctxChild, &out)
		if err != nil {
			logger.Error("stage failed", "stage", sc.Stage, "err", err)
			failedStages = append(failedStages, sc.Stage)
			// Halt-on-fail stages (SETUP, CODING) abort the run; everything
			// else continues with a placeholder. Resolve the outcome up
			// front so the failure counter is tagged correctly.
			halt := sc.Stage == StageSetup || sc.Stage == StageCoding
			outcome := activities.StageOutcomeSoft
			if halt {
				outcome = activities.StageOutcomeHalt
			}
			recordStageFailure(ctx, sc.Stage, outcome)
			emitEvent(ctx, in.RunID, "stage.finished", map[string]any{
				"stage":          sc.Stage,
				"artifact_count": 0,
				"failed":         true,
				"error":          err.Error(),
			})
			if halt {
				_ = workflow.ExecuteActivity(ctx, ActMarkRunStatus, in.RunID, "failed").Get(ctx, nil)
				emitEvent(ctx, in.RunID, "run.completed", map[string]any{
					"status":         "failed",
					"artifact_count": artifactCount,
					"failed_stages":  failedStages,
				})
				return ResearchResult{RunID: in.RunID, ArtifactCount: artifactCount, FailedStages: failedStages}, err
			}
			continue
		}
		priorArtifacts = append(priorArtifacts, out.Artifacts...)
		priorTrace[sc.Stage] = out.LastTrace
		artifactCount += len(out.Artifacts)
		var traceStr string
		if out.LastTrace != uuid.Nil {
			traceStr = out.LastTrace.String()
		}
		emitEvent(ctx, in.RunID, "stage.finished", map[string]any{
			"stage":          sc.Stage,
			"artifact_count": len(out.Artifacts),
			"trace_id":       traceStr,
			"skipped":        out.Skipped,
		})
	}

	if err := workflow.ExecuteActivity(ctx, ActMarkRunStatus, in.RunID, "completed").Get(ctx, nil); err != nil {
		return ResearchResult{RunID: in.RunID, ArtifactCount: artifactCount, FailedStages: failedStages}, err
	}
	emitEvent(ctx, in.RunID, "run.completed", map[string]any{
		"status":         "completed",
		"artifact_count": artifactCount,
		"failed_stages":  failedStages,
	})
	logger.Info("research workflow complete", "run_id", in.RunID, "artifacts", artifactCount, "failed_stages", failedStages)
	return ResearchResult{RunID: in.RunID, ArtifactCount: artifactCount, FailedStages: failedStages}, nil
}

// emitEvent is a fire-and-forget helper around the EmitEvent activity.
// The notification is a UX nicety — if the activity fails (DB outage,
// oversized payload), we log and continue so the workflow's correctness
// is unaffected and the SPA fallback polling still surfaces state.
//
// Uses a short StartToCloseTimeout + small retry budget so a flaky
// notify channel doesn't add minutes to each transition.
func emitEvent(ctx workflow.Context, runID uuid.UUID, eventType string, payload map[string]any) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    250 * time.Millisecond,
			BackoffCoefficient: 2.0,
			MaximumInterval:    2 * time.Second,
			MaximumAttempts:    2,
		},
	}
	ectx := workflow.WithActivityOptions(ctx, ao)
	in := activities.EmitEventInput{
		RunID:     runID,
		EventType: eventType,
		Payload:   payload,
	}
	if err := workflow.ExecuteActivity(ectx, ActEmitEvent, in).Get(ectx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("emit event failed (continuing)",
			"run_id", runID, "event", eventType, "err", err)
	}
}

// recordStageFailure is a fire-and-forget helper around the
// RecordStageFailure activity. The counter increment lives in an activity
// (not inline in this workflow) because Prometheus mutations are a
// non-deterministic side effect that would re-fire on every workflow
// replay if done in the workflow body. Like emitEvent, the result is
// purely observational: a failure here is logged and swallowed so the
// run's control flow is unchanged.
func recordStageFailure(ctx workflow.Context, stage, outcome string) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    250 * time.Millisecond,
			BackoffCoefficient: 2.0,
			MaximumInterval:    2 * time.Second,
			MaximumAttempts:    2,
		},
	}
	mctx := workflow.WithActivityOptions(ctx, ao)
	in := activities.RecordStageFailureInput{Stage: stage, Outcome: outcome}
	if err := workflow.ExecuteActivity(mctx, ActRecordStageFailure, in).Get(mctx, nil); err != nil {
		workflow.GetLogger(ctx).Warn("record stage failure metric failed (continuing)",
			"stage", stage, "outcome", outcome, "err", err)
	}
}
