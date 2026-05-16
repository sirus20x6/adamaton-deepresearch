package workflows

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// DistillTrainInput is the workflow payload. The HTTP trigger
// endpoint constructs it from env defaults; the operator can override
// MinSamples for dry-runs.
type DistillTrainInput struct {
	DistillRunID  uuid.UUID `json:"distill_run_id"`
	ParentModelID string    `json:"parent_model_id"`
	NewModelID    string    `json:"new_model_id"`

	Workspace          string `json:"workspace"`
	BaseCheckpointPath string `json:"base_checkpoint_path"`
	OutputAdapterPath  string `json:"output_adapter_path"`

	SessionID   uuid.UUID `json:"session_id,omitempty"`
	SessionKind string    `json:"session_kind,omitempty"`

	MinSamples     int     `json:"min_samples,omitempty"`
	Threshold      float64 `json:"threshold,omitempty"`
	JudgeBaseURL   string  `json:"judge_base_url,omitempty"`
	JudgeModelID   string  `json:"judge_model_id,omitempty"`
	BaseEndpoint   string  `json:"base_endpoint,omitempty"`
	TrainTimeoutSec int    `json:"train_timeout_sec,omitempty"`
}

// DistillTrainResult is what the workflow returns. Promoted=false with
// Reason set is the documented "not enough data / eval delta too small"
// path — the workflow completes cleanly; only Reason and the
// distill_runs row tell the operator what happened.
type DistillTrainResult struct {
	DistillRunID  uuid.UUID `json:"distill_run_id"`
	Promoted      bool      `json:"promoted"`
	Skipped       bool      `json:"skipped"`
	Reason        string    `json:"reason,omitempty"`
	SampleCount   int       `json:"sample_count"`
	EvalOldMean   float64   `json:"eval_old_mean"`
	EvalNewMean   float64   `json:"eval_new_mean"`
	EvalDelta     float64   `json:"eval_delta"`
	NewModelRowID string    `json:"new_model_row_id,omitempty"`
}

// Activity name constants. Mirror types.go's pattern; declared here so
// the worker registration in cmd/nano-research-worker can pick them up
// without owning workflow-internal strings.
const (
	WorkflowDistillTrain = "DistillTrainWorkflow"
	ActDistillDataprep   = "DistillDataprep"
	ActDistillTrainStep  = "DistillTrain"
	ActDistillEval       = "DistillEval"
	ActDistillPromote    = "DistillPromote"
)

// markStatus is a tiny inline activity invocation used by the workflow
// to advance evo.distill_runs.status. Implemented via a generic SQL
// activity to keep the surface area small — see
// activities/distill_runstore.go.
const ActMarkDistillStatus = "MarkDistillStatus"

// DistillTrainWorkflow chains Dataprep → Train → Eval → Promote.
// Every transition writes to evo.distill_runs via MarkDistillStatus.
// On any failure: status='failed' with the error message; the new
// model row never gets inserted.
//
// Workflow ID reuse policy is set by the HTTP trigger (RejectDuplicate)
// so only one distill workflow is active at a time.
func DistillTrainWorkflow(ctx workflow.Context, in DistillTrainInput) (DistillTrainResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("distill train workflow start",
		"distill_run_id", in.DistillRunID, "parent_model_id", in.ParentModelID)

	res := DistillTrainResult{DistillRunID: in.DistillRunID}

	// Activity options. Short timeout for the lightweight Mark/Dataprep/
	// Promote steps; a separate option set for Train (long heartbeat).
	shortAO := workflow.ActivityOptions{
		StartToCloseTimeout: 60 * time.Minute,
		HeartbeatTimeout:    2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    5 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	trainAO := workflow.ActivityOptions{
		StartToCloseTimeout: 6 * time.Hour,
		HeartbeatTimeout:    2 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    30 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    2,
		},
	}

	shortCtx := workflow.WithActivityOptions(ctx, shortAO)
	trainCtx := workflow.WithActivityOptions(ctx, trainAO)

	// Mark dataprep status. Errors here are non-fatal (the row may not
	// exist yet if the HTTP trigger skipped pre-insert) — log + continue.
	_ = workflow.ExecuteActivity(shortCtx, ActMarkDistillStatus,
		MarkDistillStatusInput{DistillRunID: in.DistillRunID, Status: "dataprep"}).
		Get(shortCtx, nil)

	// 1. Dataprep.
	var prep activities.DataprepOutput
	if err := workflow.ExecuteActivity(shortCtx, ActDistillDataprep, activities.DataprepInput{
		RunID:       in.DistillRunID,
		MinSamples:  in.MinSamples,
		Workspace:   in.Workspace,
		SessionID:   in.SessionID,
		SessionKind: in.SessionKind,
	}).Get(shortCtx, &prep); err != nil {
		_ = markFailed(shortCtx, in.DistillRunID, "dataprep: "+err.Error())
		return res, err
	}
	if prep.Skipped {
		reason := fmt.Sprintf("insufficient samples: %d available, %d required",
			prep.AvailableSamples, max(in.MinSamples, 500))
		res.Skipped = true
		res.Reason = reason
		_ = workflow.ExecuteActivity(shortCtx, ActMarkDistillStatus,
			MarkDistillStatusInput{DistillRunID: in.DistillRunID, Status: "rejected", Error: reason}).
			Get(shortCtx, nil)
		logger.Info("distill skipped — insufficient samples",
			"available", prep.AvailableSamples)
		return res, nil
	}
	res.SampleCount = prep.SampleCount

	// Mark training status.
	_ = workflow.ExecuteActivity(shortCtx, ActMarkDistillStatus, MarkDistillStatusInput{
		DistillRunID: in.DistillRunID, Status: "training", SampleCount: prep.SampleCount,
	}).Get(shortCtx, nil)

	// 2. Train. Long-running; train context.
	var trainOut activities.TrainOutput
	if err := workflow.ExecuteActivity(trainCtx, ActDistillTrainStep, activities.TrainInput{
		RunID:              in.DistillRunID.String(),
		Workspace:          in.Workspace,
		JSONLPath:          prep.JSONLPath,
		BaseCheckpointPath: in.BaseCheckpointPath,
		OutputAdapterPath:  in.OutputAdapterPath,
		TimeoutSeconds:     in.TrainTimeoutSec,
	}).Get(trainCtx, &trainOut); err != nil {
		_ = markFailed(shortCtx, in.DistillRunID, "train: "+err.Error())
		return res, err
	}

	// Mark eval status.
	_ = workflow.ExecuteActivity(shortCtx, ActMarkDistillStatus, MarkDistillStatusInput{
		DistillRunID: in.DistillRunID, Status: "eval", AdapterPath: trainOut.AdapterPath,
	}).Get(shortCtx, nil)

	// 3. Eval. JSONL is the same training file — the eval activity
	// hashes the prompts to pick the 10% holdout.
	var evalOut activities.EvalOutput
	if err := workflow.ExecuteActivity(shortCtx, ActDistillEval, activities.EvalInput{
		RunID:       in.DistillRunID,
		JSONLPath:   prep.JSONLPath,
		OldModelID:  in.ParentModelID,
		NewModelID:  in.NewModelID,
		Workspace:   in.Workspace,
		SessionID:   in.SessionID,
		SessionKind: in.SessionKind,
	}).Get(shortCtx, &evalOut); err != nil {
		_ = markFailed(shortCtx, in.DistillRunID, "eval: "+err.Error())
		return res, err
	}
	res.EvalOldMean = evalOut.OldMean
	res.EvalNewMean = evalOut.NewMean
	res.EvalDelta = evalOut.Delta

	_ = workflow.ExecuteActivity(shortCtx, ActMarkDistillStatus, MarkDistillStatusInput{
		DistillRunID: in.DistillRunID, Status: "eval",
		EvalOldMean: evalOut.OldMean, EvalNewMean: evalOut.NewMean, EvalDelta: evalOut.Delta,
	}).Get(shortCtx, nil)

	// 4. Promote.
	var promoteOut activities.PromoteOutput
	if err := workflow.ExecuteActivity(shortCtx, ActDistillPromote, activities.PromoteInput{
		DistillRunID:  in.DistillRunID.String(),
		ParentModelID: in.ParentModelID,
		NewModelID:    in.NewModelID,
		AdapterPath:   trainOut.AdapterPath,
		EvalDelta:     evalOut.Delta,
		EvalOldMean:   evalOut.OldMean,
		EvalNewMean:   evalOut.NewMean,
		Threshold:     in.Threshold,
		BaseEndpoint:  in.BaseEndpoint,
	}).Get(shortCtx, &promoteOut); err != nil {
		_ = markFailed(shortCtx, in.DistillRunID, "promote: "+err.Error())
		return res, err
	}
	res.Promoted = promoteOut.Promoted
	res.NewModelRowID = promoteOut.NewModelRowID
	res.Reason = promoteOut.Reason

	finalStatus := "promoted"
	if !promoteOut.Promoted {
		finalStatus = "rejected"
	}
	if err := workflow.ExecuteActivity(shortCtx, ActMarkDistillStatus, MarkDistillStatusInput{
		DistillRunID: in.DistillRunID, Status: finalStatus,
		NewModelID:   promoteOut.NewModelRowID, Completed: true,
		Reason: promoteOut.Reason,
	}).Get(shortCtx, nil); err != nil {
		logger.Warn("mark final status failed", "err", err)
	}
	logger.Info("distill train workflow complete",
		"promoted", res.Promoted, "delta", res.EvalDelta)
	return res, nil
}

// MarkDistillStatusInput is the activity payload for status writes.
// Optional fields are zero-valued when not relevant to the call site.
type MarkDistillStatusInput struct {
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

func markFailed(ctx workflow.Context, id uuid.UUID, errMsg string) error {
	return workflow.ExecuteActivity(ctx, ActMarkDistillStatus, MarkDistillStatusInput{
		DistillRunID: id, Status: "failed", Error: errMsg, Completed: true,
	}).Get(ctx, nil)
}

