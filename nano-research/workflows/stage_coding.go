package workflows

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// maxDebugAttempts caps the per-stage repair loop. Three is the upstream
// NanoResearch default — beyond that, the LLM tends to thrash and the
// signal-to-noise of the journal entries plummets. The CODING stage's
// existing FailureMode="halt" applies after exhaustion.
const maxDebugAttempts = 3

// preflightActivityOpts is the activity policy for Preflight + DebugCode.
// Both shell out (python3, LLM HTTP), both are bounded, neither is a
// vLLM call site so the standard runStandardStage retry policy with
// MaximumAttempts=0 is overkill (and would mask the loop's own retry
// counter behind Temporal's silent retries).
var preflightActivityOpts = workflow.ActivityOptions{
	StartToCloseTimeout: 5 * time.Minute,
	RetryPolicy: &temporal.RetryPolicy{
		InitialInterval:    2 * time.Second,
		BackoffCoefficient: 2.0,
		MaximumAttempts:    2,
	},
}

func StageCodingWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	out, err := runStandardStage(ctx, in, stageConfig{
		Stage:        StageCoding,
		TemplateFile: "coding.tmpl",
		LoadPrior: map[string]string{
			"RepoSpec":    "03_setup/setup.md",
			"Experiments": "02_planning/plan.md",
		},
		ArtifactName: "code.md",
		ArtifactKind: "code",
		MaxTokens:    4096,
		FailureMode:  "halt",
	})
	if err != nil {
		return out, err
	}

	logger := workflow.GetLogger(ctx)
	pfCtx := workflow.WithActivityOptions(ctx, preflightActivityOpts)

	// First preflight pass: extract fenced ```python blocks from the
	// produced code.md, write them under 04_coding/repo/, then syntax-
	// check each. Subsequent passes operate on the already-extracted
	// files (CodeMdRelPath stays empty so we don't re-extract and clobber
	// any in-place fixes the debug loop wrote).
	var pf activities.PreflightOutput
	if err := workflow.ExecuteActivity(pfCtx, ActPreflight, activities.PreflightInput{
		Workspace:     in.Workspace,
		CodeMdRelPath: "04_coding/code.md",
	}).Get(pfCtx, &pf); err != nil {
		// Preflight infrastructure error (not a per-file failure) — treat
		// as halt because CODING's failure mode is halt and we can't make
		// progress without a known set of files.
		return out, fmt.Errorf("CODING preflight failed: %w", err)
	}
	if pf.OK {
		logger.Info("CODING preflight clean", "files", len(pf.ExtractedFiles))
		return out, nil
	}

	// Debug loop. Each attempt: take the first failing file, ask the LLM
	// to repair it, re-run preflight on the SAME file set. Stops on
	// either pf.OK or maxDebugAttempts exhausted.
	currentFiles := pf.ExtractedFiles
	currentResults := pf.PerFile
	for attempt := 1; attempt <= maxDebugAttempts; attempt++ {
		failing := firstFailing(currentResults)
		if failing == nil {
			logger.Info("CODING preflight clean after debug", "attempt", attempt)
			return out, nil
		}
		logger.Warn("CODING preflight failed; entering debug loop",
			"attempt", attempt, "max", maxDebugAttempts,
			"path", failing.Path, "error", truncWorkflow(failing.Error, 200))

		var failingCode activities.LoadFileOutput
		if err := workflow.ExecuteActivity(pfCtx, ActLoadFile, activities.LoadFileInput{
			Workspace: in.Workspace,
			RelPath:   failing.Path,
		}).Get(pfCtx, &failingCode); err != nil {
			return out, fmt.Errorf("CODING debug: load failing file %s: %w", failing.Path, err)
		}

		var dbg activities.DebugOutput
		if err := workflow.ExecuteActivity(pfCtx, ActDebugCode, activities.DebugInput{
			SessionID:   in.SessionID,
			RunID:       in.RunID,
			Stage:       StageCoding,
			FailingPath: failing.Path,
			FailingCode: failingCode.Body,
			Error:       failing.Error,
			Workspace:   in.Workspace,
			AttemptN:    attempt,
		}).Get(pfCtx, &dbg); err != nil {
			return out, fmt.Errorf("CODING debug attempt %d: %w", attempt, err)
		}

		var re activities.PreflightOutput
		if err := workflow.ExecuteActivity(pfCtx, ActPreflight, activities.PreflightInput{
			Workspace: in.Workspace,
			Files:     currentFiles,
		}).Get(pfCtx, &re); err != nil {
			return out, fmt.Errorf("CODING debug attempt %d re-preflight: %w", attempt, err)
		}
		currentResults = re.PerFile
		if re.OK {
			logger.Info("CODING preflight clean after debug", "attempt", attempt)
			return out, nil
		}
	}

	// All attempts exhausted. FailureMode=halt → error up to the parent.
	failing := firstFailing(currentResults)
	failedPath := "(unknown)"
	failedErr := ""
	if failing != nil {
		failedPath = failing.Path
		failedErr = truncWorkflow(failing.Error, 400)
	}
	return out, fmt.Errorf("CODING debug loop exhausted after %d attempts: file=%s error=%s",
		maxDebugAttempts, failedPath, failedErr)
}

// firstFailing returns a pointer to the first PerFile entry with OK=false,
// or nil if every file passed. We don't sort — the input order from
// extractCodeFiles is already deterministic (sorted) so the same failure
// surfaces on retry.
func firstFailing(results []activities.PreflightFileResult) *activities.PreflightFileResult {
	for i := range results {
		if !results[i].OK {
			return &results[i]
		}
	}
	return nil
}

// truncWorkflow is a deterministic-safe truncation helper. Workflow code
// can't use the activities package's firstN (the build graph would pull
// activity-only deps into workflow code).
func truncWorkflow(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

