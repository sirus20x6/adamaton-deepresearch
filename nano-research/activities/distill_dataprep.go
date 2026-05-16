package activities

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamomaton-core/llmclient"
)

// DistillDataprepDeps owns the Phase Q dataset assembly step. It scans
// evo.distill_candidates for labelled valid_correction pairs whose
// originating model has trainable=true, builds a DPO regeneration
// prompt for each, calls the LLM to produce the "chosen" response, and
// writes a JSONL DPO dataset to disk.
//
// The activity is intentionally defensive: when fewer than MinSamples
// candidates are available it returns Skipped=true without touching the
// LLM or filesystem. The workflow short-circuits on Skipped — that's the
// design while labelled data accumulates.
type DistillDataprepDeps struct {
	Pool   *pgxpool.Pool
	Client *llmclient.Client
}

// DataprepInput is the activity payload. MinSamples defaults to 500;
// the workflow can lower it for dry-runs via env passthrough.
type DataprepInput struct {
	RunID       uuid.UUID `json:"run_id"`
	MinSamples  int       `json:"min_samples,omitempty"`
	Workspace   string    `json:"workspace"`
	SessionID   uuid.UUID `json:"session_id,omitempty"`
	SessionKind string    `json:"session_kind,omitempty"`
}

// DataprepOutput is what the activity returns to the workflow.
// Skipped=true means MinSamples wasn't met; the workflow should stop
// and the distill_run row should land in 'failed' or 'rejected' (the
// workflow makes the call — this activity stays pure-ish: it logs and
// returns).
type DataprepOutput struct {
	Skipped          bool   `json:"skipped"`
	AvailableSamples int    `json:"available_samples"`
	SampleCount      int    `json:"sample_count"`
	JSONLPath        string `json:"jsonl_path"`
	ParentModelID    string `json:"parent_model_id"`
}

// dpoRow is the on-disk JSONL shape. Standard DPO fields per TRL's
// DPOTrainer contract — prompt + chosen + rejected, plus a model_id
// stamp so the Python trainer can reject pairs whose source model
// doesn't match its loaded base checkpoint (defence in depth against
// schema drift).
type dpoRow struct {
	Prompt   string `json:"prompt"`
	Chosen   string `json:"chosen"`
	Rejected string `json:"rejected"`
	ModelID  string `json:"model_id"`
}

// Dataprep is the activity entry point. Heartbeats every regenerated
// pair so a slow LLM doesn't trip Temporal's HeartbeatTimeout on a
// hundreds-of-samples batch.
func (d *DistillDataprepDeps) Dataprep(ctx context.Context, in DataprepInput) (DataprepOutput, error) {
	if d.Pool == nil {
		return DataprepOutput{}, errors.New("DistillDataprepDeps: Pool nil")
	}
	if d.Client == nil {
		return DataprepOutput{}, errors.New("DistillDataprepDeps: Client nil")
	}
	min := in.MinSamples
	if min <= 0 {
		min = 500
	}
	if in.Workspace == "" {
		return DataprepOutput{}, errors.New("DistillDataprepDeps: Workspace required")
	}

	// First count what's available so we can short-circuit cleanly.
	// The query mirrors the plan's spec: only valid_correction rows
	// whose producing model is trainable and which haven't been
	// consumed by a prior distill_run.
	var available int
	if err := d.Pool.QueryRow(ctx, `
		SELECT COUNT(*)
		  FROM evo.distill_candidates dc
		  JOIN evo.llm_traces t ON t.id = dc.trace_id
		  JOIN evo.models m ON m.id = t.model_id
		 WHERE dc.label = 'valid_correction'
		   AND dc.used_in_run IS NULL
		   AND m.trainable = true`).Scan(&available); err != nil {
		return DataprepOutput{}, fmt.Errorf("count candidates: %w", err)
	}

	if available < min {
		return DataprepOutput{
			Skipped:          true,
			AvailableSamples: available,
		}, nil
	}

	// Materialise the candidate set. We pull all available rows, not
	// just min — a successful run should consume the backlog.
	rows, err := d.Pool.Query(ctx, `
		SELECT dc.id, t.id, t.prompt, t.response, fu.response, t.model_id
		  FROM evo.distill_candidates dc
		  JOIN evo.llm_traces t  ON t.id  = dc.trace_id
		  JOIN evo.llm_traces fu ON fu.id = dc.followup_trace_id
		  JOIN evo.models m      ON m.id  = t.model_id
		 WHERE dc.label = 'valid_correction'
		   AND dc.used_in_run IS NULL
		   AND m.trainable = true
		 ORDER BY dc.created_at`)
	if err != nil {
		return DataprepOutput{}, fmt.Errorf("select candidates: %w", err)
	}
	defer rows.Close()

	type candidate struct {
		CandID     uuid.UUID
		TraceID    uuid.UUID
		Prompt     string
		Original   string
		FollowUp   string
		ModelID    string
	}
	var cands []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.CandID, &c.TraceID, &c.Prompt, &c.Original, &c.FollowUp, &c.ModelID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				break
			}
			return DataprepOutput{}, fmt.Errorf("scan candidate: %w", err)
		}
		cands = append(cands, c)
	}
	if err := rows.Err(); err != nil {
		return DataprepOutput{}, fmt.Errorf("rows err: %w", err)
	}
	if len(cands) == 0 {
		return DataprepOutput{Skipped: true, AvailableSamples: 0}, nil
	}

	parentModelID := cands[0].ModelID

	// Prepare output path. The training/ subdir is created lazily;
	// MkdirAll is a no-op if it exists.
	trainingDir := filepath.Join(in.Workspace, "training")
	if err := os.MkdirAll(trainingDir, 0o755); err != nil {
		return DataprepOutput{}, fmt.Errorf("mkdir training dir: %w", err)
	}
	jsonlPath := filepath.Join(trainingDir, in.RunID.String()+".jsonl")
	f, err := os.Create(jsonlPath)
	if err != nil {
		return DataprepOutput{}, fmt.Errorf("create jsonl: %w", err)
	}
	defer f.Close()

	enc := json.NewEncoder(f)

	// Per-candidate regeneration. Bulk operations are out — each call
	// is independent and the LLM cost is the dominant factor; we
	// optimise for correctness + heartbeat fidelity.
	consumedIDs := make([]uuid.UUID, 0, len(cands))
	written := 0
	for i, c := range cands {
		select {
		case <-ctx.Done():
			return DataprepOutput{}, ctx.Err()
		default:
		}
		// Heartbeat every iteration; the LLM call can be slow (10+s on
		// vLLM with a long context) so we lose nothing by being chatty.
		activity.RecordHeartbeat(ctx, fmt.Sprintf("dataprep %d/%d", i+1, len(cands)))

		regenPrompt := fmt.Sprintf(
			"You originally said:\n\n%s\n\nThe user gave this feedback:\n\n%s\n\nProduce a revised response that addresses the feedback.",
			c.Original, c.FollowUp)

		resp, err := d.Client.Complete(ctx, llmclient.ChatRequest{
			Session: llmclient.Session{
				ID:         in.SessionID,
				Kind:       in.SessionKind,
				ExternalID: in.RunID.String(),
			},
			User:  regenPrompt,
			Stage: "DISTILL_DATAPREP",
			Opts:  llmclient.CompletionOptions{MaxTokens: 1024},
		})
		if err != nil {
			// One bad row shouldn't kill the whole prep — log via
			// activity and skip. The candidate stays unmarked so a
			// retry will pick it up.
			activity.GetLogger(ctx).Warn("regeneration failed",
				"candidate_id", c.CandID, "err", err)
			continue
		}

		row := dpoRow{
			Prompt:   c.Prompt,
			Chosen:   resp.Text,
			Rejected: c.Original,
			ModelID:  c.ModelID,
		}
		if err := enc.Encode(row); err != nil {
			return DataprepOutput{}, fmt.Errorf("encode jsonl row: %w", err)
		}
		written++
		consumedIDs = append(consumedIDs, c.CandID)
	}

	if err := f.Sync(); err != nil {
		return DataprepOutput{}, fmt.Errorf("sync jsonl: %w", err)
	}

	// Stamp consumed candidates with the distill_run id so the next
	// run skips them. Single round-trip via UNNEST keeps the txn short.
	if len(consumedIDs) > 0 {
		ctxStamp, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if _, err := d.Pool.Exec(ctxStamp, `
			UPDATE evo.distill_candidates
			   SET used_in_run = $1
			 WHERE id = ANY($2::uuid[])`, in.RunID, consumedIDs); err != nil {
			return DataprepOutput{}, fmt.Errorf("stamp used_in_run: %w", err)
		}
	}

	return DataprepOutput{
		Skipped:          false,
		AvailableSamples: available,
		SampleCount:      written,
		JSONLPath:        jsonlPath,
		ParentModelID:    parentModelID,
	}, nil
}
