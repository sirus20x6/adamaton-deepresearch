package activities

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamomaton-core/llmclient"
)

// DistillEvalDeps owns the Phase Q eval step. It splits the training
// JSONL into a deterministic 10% held-out set (hash on the prompt as a
// stand-in for trace_id since the JSONL doesn't carry trace_id today),
// generates responses with both the old and new model heads via the
// shared LLM client, and asks a judge model to score each pair.
//
// **Known v1 compromise (per Phase Q spec):** the judge is the
// trainable head itself in single-model deployments — same family, same
// weights as one of the candidates, so the comparison has a structural
// bias. We accept this because (a) the eval is a relative delta, not
// an absolute score; (b) the alternative is wiring Claude here, which
// makes the trainer dependent on an external paid API; (c) the
// promote gate uses a conservative epsilon to soak up judge noise.
// Document this in the workflow's progress trace.
type DistillEvalDeps struct {
	Client       *llmclient.Client
	JudgeBaseURL string
	JudgeModelID string
}

// EvalInput is the activity payload. JSONLPath points at the same file
// dataprep produced; we re-read it and pick the 10% bucket here so the
// workflow doesn't have to track which rows are held out.
type EvalInput struct {
	RunID       uuid.UUID `json:"run_id"`
	JSONLPath   string    `json:"jsonl_path"`
	OldModelID  string    `json:"old_model_id"`
	NewModelID  string    `json:"new_model_id"`
	Workspace   string    `json:"workspace"`
	SessionID   uuid.UUID `json:"session_id,omitempty"`
	SessionKind string    `json:"session_kind,omitempty"`
}

// EvalOutput is what the activity returns to the workflow. Wins/Losses
// are useful as a sanity check alongside the mean delta.
type EvalOutput struct {
	OldMean    float64 `json:"old_mean"`
	NewMean    float64 `json:"new_mean"`
	Delta      float64 `json:"delta"`
	Wins       int     `json:"wins"`
	Losses     int     `json:"losses"`
	Ties       int     `json:"ties"`
	HeldOut    int     `json:"held_out"`
	EvalPath   string  `json:"eval_path"`
}

// judgeJSON is the strict JSON shape we ask the judge to emit. Fields
// match the workflow contract; an opening "score" or "scores" wrapper
// breaks the parse so the prompt is explicit.
type judgeJSON struct {
	Old           int    `json:"old"`
	New           int    `json:"new"`
	Justification string `json:"justification"`
}

// perPromptResult is one row of the per-prompt JSONL we emit.
type perPromptResult struct {
	Prompt        string `json:"prompt"`
	OldResponse   string `json:"old_response"`
	NewResponse   string `json:"new_response"`
	Correction    string `json:"correction,omitempty"`
	OldScore      int    `json:"old_score"`
	NewScore      int    `json:"new_score"`
	Justification string `json:"justification"`
}

// holdoutMod is the modulo for the deterministic split. 10 ⇒ ~10%.
const holdoutMod = 10

// Eval reads the JSONL, takes the holdout slice, generates + judges,
// returns the aggregate.
func (d *DistillEvalDeps) Eval(ctx context.Context, in EvalInput) (EvalOutput, error) {
	if d.Client == nil {
		return EvalOutput{}, errors.New("DistillEvalDeps: Client nil")
	}
	if in.JSONLPath == "" {
		return EvalOutput{}, errors.New("DistillEvalDeps: JSONLPath required")
	}
	if in.OldModelID == "" || in.NewModelID == "" {
		return EvalOutput{}, errors.New("DistillEvalDeps: OldModelID + NewModelID required")
	}

	f, err := os.Open(in.JSONLPath)
	if err != nil {
		return EvalOutput{}, fmt.Errorf("open jsonl: %w", err)
	}
	defer f.Close()

	type dpoRowIn struct {
		Prompt   string `json:"prompt"`
		Chosen   string `json:"chosen"`
		Rejected string `json:"rejected"`
		ModelID  string `json:"model_id"`
	}

	// Deterministic split: hash the prompt; rows where hash % 10 == 0
	// land in the holdout. Same prompt always picks the same bucket so
	// reruns evaluate the same subset.
	var heldout []dpoRowIn
	scanner := bufio.NewScanner(f)
	// Long prompts/responses are normal; raise the buffer.
	scanner.Buffer(make([]byte, 0, 1<<20), 1<<22)
	for scanner.Scan() {
		raw := scanner.Bytes()
		if len(raw) == 0 {
			continue
		}
		var r dpoRowIn
		if err := json.Unmarshal(raw, &r); err != nil {
			return EvalOutput{}, fmt.Errorf("decode jsonl: %w", err)
		}
		if holdoutBucket(r.Prompt)%holdoutMod == 0 {
			heldout = append(heldout, r)
		}
	}
	if err := scanner.Err(); err != nil {
		return EvalOutput{}, fmt.Errorf("scan jsonl: %w", err)
	}
	if len(heldout) == 0 {
		return EvalOutput{HeldOut: 0}, nil
	}

	// Write per-prompt judgments to a JSONL the workflow can persist
	// as an artifact for offline inspection.
	evalDir := filepath.Join(in.Workspace, "training")
	if err := os.MkdirAll(evalDir, 0o755); err != nil {
		return EvalOutput{}, fmt.Errorf("mkdir eval dir: %w", err)
	}
	evalPath := filepath.Join(evalDir, in.RunID.String()+".eval.jsonl")
	ef, err := os.Create(evalPath)
	if err != nil {
		return EvalOutput{}, fmt.Errorf("create eval jsonl: %w", err)
	}
	defer ef.Close()
	enc := json.NewEncoder(ef)

	var oldSum, newSum float64
	var wins, losses, ties int

	// One client per head — we mutate Model/ModelID per call by
	// cloning the shared Client into stack-local copies. The trace
	// sink + base URL are shared because the eval is a closed-loop
	// scoring exercise; we don't pollute production trace history
	// here. (If you want per-eval traces, set Session.Kind="distill-eval".)
	for i, r := range heldout {
		select {
		case <-ctx.Done():
			return EvalOutput{}, ctx.Err()
		default:
		}
		activity.RecordHeartbeat(ctx, fmt.Sprintf("eval %d/%d", i+1, len(heldout)))

		oldResp, err := d.completeAs(ctx, in, in.OldModelID, r.Prompt)
		if err != nil {
			activity.GetLogger(ctx).Warn("old-head generation failed", "i", i, "err", err)
			continue
		}
		newResp, err := d.completeAs(ctx, in, in.NewModelID, r.Prompt)
		if err != nil {
			activity.GetLogger(ctx).Warn("new-head generation failed", "i", i, "err", err)
			continue
		}

		judgePrompt := buildJudgePrompt(r.Prompt, r.Rejected, oldResp, newResp)
		// Judge call. We use the configured judge model id if set,
		// else fall back to the new model (the v1 compromise).
		judgeModelID := d.JudgeModelID
		if judgeModelID == "" {
			judgeModelID = in.NewModelID
		}
		judgeResp, err := d.completeAs(ctx, in, judgeModelID, judgePrompt)
		if err != nil {
			activity.GetLogger(ctx).Warn("judge call failed", "i", i, "err", err)
			continue
		}
		j, err := parseJudgeJSON(judgeResp)
		if err != nil {
			activity.GetLogger(ctx).Warn("judge parse failed", "i", i, "err", err, "raw", judgeResp)
			continue
		}
		oldSum += float64(j.Old)
		newSum += float64(j.New)
		switch {
		case j.New > j.Old:
			wins++
		case j.New < j.Old:
			losses++
		default:
			ties++
		}
		if err := enc.Encode(perPromptResult{
			Prompt:        r.Prompt,
			OldResponse:   oldResp,
			NewResponse:   newResp,
			Correction:    "",
			OldScore:      j.Old,
			NewScore:      j.New,
			Justification: j.Justification,
		}); err != nil {
			return EvalOutput{}, fmt.Errorf("encode eval row: %w", err)
		}
	}
	if err := ef.Sync(); err != nil {
		return EvalOutput{}, fmt.Errorf("sync eval jsonl: %w", err)
	}

	n := float64(wins + losses + ties)
	if n == 0 {
		return EvalOutput{HeldOut: len(heldout), EvalPath: evalPath}, nil
	}
	oldMean := oldSum / n
	newMean := newSum / n
	return EvalOutput{
		OldMean:  oldMean,
		NewMean:  newMean,
		Delta:    newMean - oldMean,
		Wins:     wins,
		Losses:   losses,
		Ties:     ties,
		HeldOut:  len(heldout),
		EvalPath: evalPath,
	}, nil
}

// completeAs builds a per-call Client pointing at the right head so
// the trace row carries the right attribution. We allocate a fresh
// *Client (rather than copying the shared one's value, which would
// duplicate its sync.Mutex) and copy only the fields that don't
// require synchronisation: BaseURL, APIKey, HTTP, Sink, Logger.
//
// Model + ModelID are stamped to point at the head we're evaluating.
// The per-call Session in ChatRequest dodges the shared mutable
// session state on the base client.
func (d *DistillEvalDeps) completeAs(ctx context.Context, in EvalInput, modelID, user string) (string, error) {
	base := d.Client
	baseURL := base.BaseURL
	if d.JudgeBaseURL != "" {
		baseURL = strings.TrimRight(d.JudgeBaseURL, "/")
	}
	// Wire model name is best-effort — vLLM with LoRA loaded accepts
	// the adapter name as the wire model, so reuse modelID when no
	// separate mapping is configured.
	perCall := &llmclient.Client{
		BaseURL: baseURL,
		APIKey:  base.APIKey,
		Model:   modelID,
		ModelID: modelID,
		HTTP:    base.HTTP,
		Sink:    base.Sink,
		Logger:  base.Logger,
	}
	resp, err := perCall.Complete(ctx, llmclient.ChatRequest{
		Session: llmclient.Session{
			ID: in.SessionID, Kind: in.SessionKind, ExternalID: in.RunID.String(),
		},
		User:  user,
		Stage: "DISTILL_EVAL",
		Opts:  llmclient.CompletionOptions{MaxTokens: 1024},
	})
	if err != nil {
		return "", err
	}
	return resp.Text, nil
}

// buildJudgePrompt returns the explicit JSON-output prompt. The judge
// has to return ONE JSON object with old/new/justification.
func buildJudgePrompt(prompt, correction, oldResp, newResp string) string {
	return fmt.Sprintf(`You are judging two responses to the same prompt.

PROMPT:
%s

USER FEEDBACK (what was wrong with the original):
%s

RESPONSE A:
%s

RESPONSE B:
%s

Rate each response on a 1-5 scale for how well it addresses the prompt and
the user feedback. Respond with ONE JSON object on a single line and nothing
else, in the shape:
{"old": <1-5 for A>, "new": <1-5 for B>, "justification": "<one sentence>"}`,
		prompt, correction, oldResp, newResp)
}

// parseJudgeJSON pulls the first valid JSON object out of the judge's
// reply. We scan line by line so the judge can prepend chatter
// without breaking the parse.
func parseJudgeJSON(s string) (judgeJSON, error) {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	for _, ln := range lines {
		ln = strings.TrimSpace(ln)
		if !strings.HasPrefix(ln, "{") {
			continue
		}
		var j judgeJSON
		if err := json.Unmarshal([]byte(ln), &j); err == nil && j.Old > 0 && j.New > 0 {
			return j, nil
		}
	}
	return judgeJSON{}, errors.New("no parseable judge JSON")
}

// holdoutBucket returns a stable 0..255 bucket from sha256(prompt).
// Using the first 8 bytes lets us pick mod-10 buckets cleanly.
func holdoutBucket(s string) uint64 {
	h := sha256.Sum256([]byte(s))
	return binary.BigEndian.Uint64(h[:8])
}
