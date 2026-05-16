package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
)

// DistillTrainDeps owns the Phase Q training step. It dispatches the
// Unsloth DPO trainer to the Blackwell via DispatchFn — a function-typed
// hook that the worker's main.go wires to DispatchBlackwellDeps.DispatchToBlackwell
// once Phase K is merged. Until then a test stub can be plugged in.
//
// Keeping the dispatch behind a function field (rather than embedding
// the activity directly) lets us build + unit-test this package without
// pulling Phase K's worktree code or its ssh + rsync surface area.
type DistillTrainDeps struct {
	// DispatchFn ships the workspace to Blackwell, runs Cmd remotely,
	// and rsyncs results back. The caller's cmd is expected to be
	// ["python", "/opt/nano-research/scripts/dpo_train.py", ...].
	// stdout is returned for parsing the trainer's final JSON line.
	DispatchFn func(ctx context.Context, runID string, workspace string, cmd []string, timeoutSec int) (stdout string, stderr string, exitCode int, err error)
}

// TrainInput is the activity payload.
type TrainInput struct {
	RunID              string `json:"run_id"`
	Workspace          string `json:"workspace"`
	JSONLPath          string `json:"jsonl_path"`
	BaseCheckpointPath string `json:"base_checkpoint_path"`
	OutputAdapterPath  string `json:"output_adapter_path"`

	// Optional hyperparams passed through to dpo_train.py. Zero values
	// fall back to the script's CLI defaults.
	NumEpochs    int     `json:"num_epochs,omitempty"`
	LearningRate float64 `json:"learning_rate,omitempty"`
	Beta         float64 `json:"beta,omitempty"`
	LoRAR        int     `json:"lora_r,omitempty"`
	LoRAAlpha    int     `json:"lora_alpha,omitempty"`

	// TimeoutSeconds caps the remote subprocess. Defaults to 4 hours —
	// a small-LoRA DPO run on 500 pairs should finish well inside this.
	TimeoutSeconds int `json:"timeout_seconds,omitempty"`
}

// TrainOutput is what the activity returns to the workflow.
type TrainOutput struct {
	AdapterPath string  `json:"adapter_path"`
	FinalLoss   float64 `json:"final_loss"`
	StepCount   int     `json:"step_count"`
	DurationSec float64 `json:"duration_sec"`
}

// trainerStdoutJSON is the final JSON line dpo_train.py prints on
// success. Mirrors the Python script's contract verbatim.
type trainerStdoutJSON struct {
	FinalLoss   float64 `json:"final_loss"`
	Steps       int     `json:"steps"`
	DurationSec float64 `json:"duration_sec"`
}

// Train invokes the remote DPO trainer. The 30-second heartbeat pump
// inside the dispatch call satisfies Temporal's HeartbeatTimeout for
// the multi-hour training run.
func (d *DistillTrainDeps) Train(ctx context.Context, in TrainInput) (TrainOutput, error) {
	if d.DispatchFn == nil {
		return TrainOutput{}, errors.New("DistillTrainDeps: DispatchFn nil (worker main wires this)")
	}
	if in.JSONLPath == "" {
		return TrainOutput{}, errors.New("DistillTrainDeps: JSONLPath required")
	}
	if in.BaseCheckpointPath == "" {
		return TrainOutput{}, errors.New("DistillTrainDeps: BaseCheckpointPath required")
	}
	if in.OutputAdapterPath == "" {
		return TrainOutput{}, errors.New("DistillTrainDeps: OutputAdapterPath required")
	}

	cmd := []string{
		"python",
		"/opt/nano-research/scripts/dpo_train.py",
		"--jsonl", in.JSONLPath,
		"--base-ckpt", in.BaseCheckpointPath,
		"--output-adapter", in.OutputAdapterPath,
	}
	if in.NumEpochs > 0 {
		cmd = append(cmd, "--num-epochs", fmt.Sprintf("%d", in.NumEpochs))
	}
	if in.LearningRate > 0 {
		cmd = append(cmd, "--learning-rate", fmt.Sprintf("%g", in.LearningRate))
	}
	if in.Beta > 0 {
		cmd = append(cmd, "--beta", fmt.Sprintf("%g", in.Beta))
	}
	if in.LoRAR > 0 {
		cmd = append(cmd, "--lora-r", fmt.Sprintf("%d", in.LoRAR))
	}
	if in.LoRAAlpha > 0 {
		cmd = append(cmd, "--lora-alpha", fmt.Sprintf("%d", in.LoRAAlpha))
	}

	timeout := in.TimeoutSeconds
	if timeout <= 0 {
		timeout = 4 * 3600
	}

	// Background heartbeat: the inner DispatchFn may also heartbeat,
	// but this guarantees at least one beat every 30s regardless of
	// dispatcher internals. Stops when the activity context cancels
	// (DispatchFn returns).
	hbCtx, hbCancel := context.WithCancel(ctx)
	defer hbCancel()
	go func() {
		t := time.NewTicker(30 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx, "dpo_train running")
			}
		}
	}()

	startedAt := time.Now()
	stdout, stderr, exitCode, err := d.DispatchFn(ctx, in.RunID, in.Workspace, cmd, timeout)
	hbCancel()
	if err != nil {
		return TrainOutput{}, fmt.Errorf("dispatch dpo_train: %w (stderr_tail=%s)", err, tailDistill(stderr, 2048))
	}
	if exitCode != 0 {
		return TrainOutput{}, fmt.Errorf("dpo_train exited %d (stderr_tail=%s)", exitCode, tailDistill(stderr, 2048))
	}

	// Parse the trainer's final JSON line. The script prints it as the
	// last stdout line; we scan from the bottom up to skip log chatter.
	parsed, perr := parseTrainerStdout(stdout)
	if perr != nil {
		return TrainOutput{}, fmt.Errorf("parse trainer stdout: %w (stdout_tail=%s)", perr, tailDistill(stdout, 1024))
	}
	dur := parsed.DurationSec
	if dur <= 0 {
		dur = time.Since(startedAt).Seconds()
	}
	return TrainOutput{
		AdapterPath: in.OutputAdapterPath,
		FinalLoss:   parsed.FinalLoss,
		StepCount:   parsed.Steps,
		DurationSec: dur,
	}, nil
}

// parseTrainerStdout walks lines from the end, returning the first that
// decodes as the contract JSON. Tolerates trailing whitespace, log
// chatter, and the script's own progress prints interleaved before it.
func parseTrainerStdout(out string) (trainerStdoutJSON, error) {
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" || !strings.HasPrefix(line, "{") {
			continue
		}
		var p trainerStdoutJSON
		if err := json.Unmarshal([]byte(line), &p); err == nil && p.Steps > 0 {
			return p, nil
		}
	}
	return trainerStdoutJSON{}, errors.New("no JSON result line found")
}

// tailDistill mirrors tailStringNano but lives here so this file
// doesn't depend on dispatch_blackwell.go being merged.
func tailDistill(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return "...(truncated)..." + s[len(s)-n:]
}
