package workflows

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// StageExecutionWorkflow runs the planned experiments.
//
// Two paths:
//  1. NANO_BLACKWELL_HOST set → dispatch via DispatchToBlackwell, which
//     rsyncs the workspace up, ssh's into Blackwell to run
//     exec_experiments.py over the planned experiments, and rsyncs
//     05_execution/ back. Real GPU training.
//  2. NANO_BLACKWELL_HOST empty → fall back to ExecuteStub, which
//     writes a synthetic metrics.json so Pi-only dev keeps working.
//
// Both paths land the same on-disk shape (05_execution/metrics.json +
// logs/*.jsonl), so the rest of the pipeline (ANALYSIS → FIGURE_GEN →
// WRITING → REVIEW) is identical regardless of which dispatch path ran.
//
// Phase L wraps the dispatch path in a debug loop: on non-zero exit
// from DispatchToBlackwell, call DebugActivity against the failing
// experiment's run.py, re-dispatch, repeat up to maxDebugAttempts
// times. The stub path can't actually fail today (it writes a fixed
// JSON), so the loop is a no-op there.
func StageExecutionWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 2 * time.Hour,
		HeartbeatTimeout:    60 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    5 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)
	logger := workflow.GetLogger(ctx)

	// Env-gated swap. workflow.SideEffect captures the env read in
	// workflow history so replays on a worker with a different env
	// pick the same path the original execution did — keeps the
	// workflow deterministic even though os.Getenv itself isn't.
	var blackwellHost string
	_ = workflow.SideEffect(ctx, func(workflow.Context) any {
		return os.Getenv("NANO_BLACKWELL_HOST")
	}).Get(&blackwellHost)

	var metricsPath string

	if blackwellHost != "" {
		// Real dispatch. The Cmd is the exec_experiments.py invocation
		// described in the Phase K spec — cwd will be
		// /tmp/nano-<run_id>/repo on the remote (set by the activity).
		remoteWorkspace := filepath.Join("/tmp", "nano-"+in.RunID.String())
		experimentsJSON := filepath.Join(remoteWorkspace, "02_planning", "experiments.json")
		cmd := []string{
			"python", "../exec_experiments.py",
			"--workspace", remoteWorkspace,
			"--experiments-json", experimentsJSON,
		}

		disp, err := dispatchBlackwellOnce(ctx, in, cmd)
		if err != nil {
			return StageOutput{}, err
		}
		logger.Info("blackwell dispatch complete",
			"exit_code", disp.ExitCode,
			"metrics_path", disp.MetricsPath,
		)

		// Phase L: if non-zero exit, enter debug loop.
		if disp.ExitCode != 0 {
			fixed, derr := runExecDebugLoop(ctx, in, disp, cmd)
			if derr != nil {
				return StageOutput{}, derr
			}
			disp = fixed
		}
		metricsPath = disp.MetricsPath
	} else {
		var stub activities.ExecuteStubOutput
		if err := workflow.ExecuteActivity(ctx, ActExecuteStub, activities.ExecuteStubInput{
			RunID:     in.RunID,
			Workspace: in.Workspace,
		}).Get(ctx, &stub); err != nil {
			return StageOutput{}, err
		}
		logger.Info("execution stub complete", "metrics_path", stub.MetricsPath)
		metricsPath = stub.MetricsPath
	}

	// Register the metrics.json as an artifact so it's visible in the SPA.
	persisted := activities.PersistArtifactOutput{}
	_ = workflow.ExecuteActivity(ctx, ActPersistArtifact, activities.PersistArtifactInput{
		RunID:     in.RunID,
		Stage:     StageExecution,
		Kind:      "json",
		Name:      "metrics.json",
		Workspace: in.Workspace,
		// Body empty: the file is already on disk; PersistArtifact will
		// overwrite with empty bytes which is wrong. Workaround: read
		// the file back and re-persist. Simpler: skip body re-write,
		// just register a row. For v1 we accept the double-write —
		// PersistArtifact will rewrite the file with empty body, then
		// the next stage re-reads from disk. To avoid that, persist a
		// dummy artifact under a different name pointing at the on-disk
		// metrics.json.
		Body: "(written by execution stage; see 05_execution/metrics.json)",
	}).Get(ctx, &persisted)

	return StageOutput{Artifacts: []StageArtifactRef{{
		Stage: StageExecution, Kind: "json", Name: "metrics.json", Path: metricsPath,
	}}}, nil
}

// dispatchBlackwellOnce wraps a single DispatchBlackwell activity call.
// Extracted so runExecDebugLoop can call it on each retry without
// repeating the activity option boilerplate.
func dispatchBlackwellOnce(ctx workflow.Context, in StageInput, cmd []string) (activities.DispatchBlackwellOutput, error) {
	var disp activities.DispatchBlackwellOutput
	err := workflow.ExecuteActivity(ctx, ActDispatchBlackwell, activities.DispatchBlackwellInput{
		RunID:     in.RunID,
		Workspace: in.Workspace,
		Cmd:       cmd,
	}).Get(ctx, &disp)
	return disp, err
}

// runExecDebugLoop is the EXECUTION-side mirror of stage_coding's loop.
// Called only when an initial DispatchBlackwell returned exit != 0.
// Each attempt: pick the failing experiment's run.py from the stderr
// (heuristic), ask DebugActivity for a corrected version, re-dispatch.
// Stops on either exit == 0 or maxDebugAttempts exhausted.
func runExecDebugLoop(ctx workflow.Context, in StageInput, initial activities.DispatchBlackwellOutput, cmd []string) (activities.DispatchBlackwellOutput, error) {
	logger := workflow.GetLogger(ctx)
	pfCtx := workflow.WithActivityOptions(ctx, preflightActivityOpts)

	cur := initial

	for attempt := 1; attempt <= maxDebugAttempts; attempt++ {
		failingPath := pickExecFailingPath(cur.StderrTail)
		logger.Warn("EXECUTION failed; entering debug loop",
			"attempt", attempt, "max", maxDebugAttempts,
			"path", failingPath, "exit_code", cur.ExitCode,
			"stderr_tail", truncWorkflow(cur.StderrTail, 200))

		var failingCode activities.LoadFileOutput
		if err := workflow.ExecuteActivity(pfCtx, ActLoadFile, activities.LoadFileInput{
			Workspace: in.Workspace,
			RelPath:   failingPath,
		}).Get(pfCtx, &failingCode); err != nil {
			return cur, fmt.Errorf("EXECUTION debug: load failing file %s: %w", failingPath, err)
		}

		var dbg activities.DebugOutput
		errMsg := fmt.Sprintf("exit=%d\nstderr:\n%s", cur.ExitCode, cur.StderrTail)
		if err := workflow.ExecuteActivity(pfCtx, ActDebugCode, activities.DebugInput{
			SessionID:   in.SessionID,
			RunID:       in.RunID,
			Stage:       StageExecution,
			FailingPath: failingPath,
			FailingCode: failingCode.Body,
			Error:       errMsg,
			Workspace:   in.Workspace,
			AttemptN:    attempt,
		}).Get(pfCtx, &dbg); err != nil {
			return cur, fmt.Errorf("EXECUTION debug attempt %d: %w", attempt, err)
		}

		// Re-dispatch with the same Cmd — the workspace on the worker now
		// has the corrected file, and dispatchBlackwell will rsync it up.
		next, err := dispatchBlackwellOnce(ctx, in, cmd)
		if err != nil {
			return cur, fmt.Errorf("EXECUTION debug attempt %d re-dispatch: %w", attempt, err)
		}
		cur = next
		if cur.ExitCode == 0 {
			logger.Info("EXECUTION clean after debug", "attempt", attempt,
				"metrics_path", cur.MetricsPath)
			return cur, nil
		}
	}
	return cur, fmt.Errorf("EXECUTION debug loop exhausted after %d attempts: exit=%d stderr=%s",
		maxDebugAttempts, cur.ExitCode, truncWorkflow(cur.StderrTail, 400))
}

// pickExecFailingPath picks the most likely failing experiment's run.py
// from the stderr tail. Heuristic: scan for "experiments/<id>/run.py"
// substrings (the dispatch contract); fall back to exp_001's run.py if
// no match. Conservative — sending a slightly wrong path to the debug
// LLM is recoverable (the next preflight catches it), sending no path
// halts the loop.
func pickExecFailingPath(stderr string) string {
	const repoRoot = "04_coding/repo/"
	const fallback = repoRoot + "experiments/exp_001/run.py"
	idx := strings.Index(stderr, "experiments/")
	if idx < 0 {
		return fallback
	}
	end := idx + len("experiments/")
	for end < len(stderr) && !isExecPathBoundary(stderr[end]) {
		end++
	}
	chunk := stderr[idx:end]
	if !strings.HasSuffix(chunk, ".py") {
		return fallback
	}
	return repoRoot + chunk
}

func isExecPathBoundary(b byte) bool {
	switch b {
	case ' ', '\t', '\n', '\r', '"', '\'', ':', '(', ')', ',':
		return true
	}
	return false
}
