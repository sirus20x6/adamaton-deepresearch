package activities

import (
	"context"
	"errors"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamomaton-core/llmclient"
)

type LLMDeps struct {
	Client *llmclient.Client
}

// CallLLMInput is the activity-shaped wrapper around llmclient.ChatRequest.
// SessionID + Stage + previous trace id are threaded by the workflow so
// the trace row is fully attributed.
type CallLLMInput struct {
	SessionID       uuid.UUID
	SessionKind     string
	SessionExtID    string
	Stage           string
	System          string
	User            string
	SkillContext    string
	MemoryContext   string
	PreviousTraceID *uuid.UUID
	Temperature     *float64
	MaxTokens       int
}

type CallLLMOutput struct {
	Text         string
	InputTokens  int
	OutputTokens int
	LatencyMs    int
	TraceID      uuid.UUID
	Model        string
}

// CallLLM threads the session through ChatRequest.Session so the
// underlying Client doesn't have to mutate shared state per call —
// activities are invoked concurrently by the Temporal worker (e.g. the
// 3 parallel REVIEW reviewers all execute against the same Client) and
// the old AttachSession-then-Complete sequence raced under workflow.Go
// fan-out, sometimes silently dropping traces.
func (d *LLMDeps) CallLLM(ctx context.Context, in CallLLMInput) (CallLLMOutput, error) {
	if d.Client == nil {
		return CallLLMOutput{}, errors.New("LLMDeps: Client nil")
	}
	opts := llmclient.CompletionOptions{MaxTokens: in.MaxTokens}
	if in.Temperature != nil {
		opts.Temperature = in.Temperature
	}
	resp, err := d.Client.Complete(ctx, llmclient.ChatRequest{
		Session: llmclient.Session{
			ID: in.SessionID, Kind: in.SessionKind, ExternalID: in.SessionExtID,
		},
		System:          in.System,
		User:            in.User,
		SkillContext:    in.SkillContext,
		MemoryContext:   in.MemoryContext,
		PreviousTraceID: in.PreviousTraceID,
		Stage:           in.Stage,
		Opts:            opts,
	})
	if err != nil {
		return CallLLMOutput{}, err
	}
	return CallLLMOutput{
		Text:         resp.Text,
		InputTokens:  resp.InputTokens,
		OutputTokens: resp.OutputTokens,
		LatencyMs:    resp.LatencyMs,
		TraceID:      resp.TraceID,
		Model:        resp.Model,
	}, nil
}
