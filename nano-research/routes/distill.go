package routes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/workflows"
)

// DistillRunRow is the JSON shape returned to the SPA.
type DistillRunRow struct {
	ID            string   `json:"id"`
	ParentModelID string   `json:"parent_model_id"`
	NewModelID    *string  `json:"new_model_id,omitempty"`
	Status        string   `json:"status"`
	SampleCount   *int     `json:"sample_count,omitempty"`
	EvalOldMean   *float64 `json:"eval_old_mean,omitempty"`
	EvalNewMean   *float64 `json:"eval_new_mean,omitempty"`
	EvalDelta     *float64 `json:"eval_delta,omitempty"`
	AdapterPath   *string  `json:"adapter_path,omitempty"`
	Error         *string  `json:"error,omitempty"`
	StartedAt     string   `json:"started_at"`
	CompletedAt   *string  `json:"completed_at,omitempty"`
}

// TriggerDistillRequest is the POST body for /v1/nano/distill/trigger.
// All fields are optional — env defaults fill in what's missing.
type TriggerDistillRequest struct {
	ParentModelID      string  `json:"parent_model_id,omitempty"`
	NewModelID         string  `json:"new_model_id,omitempty"`
	MinSamples         int     `json:"min_samples,omitempty"`
	Threshold          float64 `json:"threshold,omitempty"`
	BaseCheckpointPath string  `json:"base_checkpoint_path,omitempty"`
	OutputAdapterPath  string  `json:"output_adapter_path,omitempty"`
}

// TriggerDistillResponse echoes the seed row + the temporal workflow id.
type TriggerDistillResponse struct {
	DistillRunID string `json:"distill_run_id"`
	WorkflowID   string `json:"workflow_id"`
}

// RegisterDistill wires the three admin endpoints:
//
//	POST /v1/nano/distill/trigger      — kick a training run manually
//	GET  /v1/nano/distill/runs         — list recent distill_runs rows
//	GET  /v1/nano/distill/runs/{id}    — single row
//
// Env defaults the operator typically wants pre-baked:
//
//	NANO_DISTILL_PARENT_MODEL_ID   — defaults to "qwen3.6-27b-base"
//	NANO_DISTILL_BASE_CKPT         — Blackwell-side path to the base checkpoint
//	NANO_DISTILL_OUTPUT_ROOT       — adapter output root; per-run subdir is added
//	NANO_DISTILL_MIN_SAMPLES       — fallback when the request omits it (500)
//	NANO_DISTILL_THRESHOLD         — fallback eval delta gate (0.5)
//	NANO_DISTILL_WORKSPACE_ROOT    — local workspace root (default /var/lib/nano-research)
//	NANO_DISTILL_JUDGE_BASE_URL    — optional override for the judge endpoint
//	NANO_DISTILL_JUDGE_MODEL_ID    — optional override for the judge model id
func RegisterDistill(r *mux.Router, pool *pgxpool.Pool, tc client.Client, logger *logrus.Logger) {
	r.HandleFunc("/v1/nano/distill/trigger", func(w http.ResponseWriter, req *http.Request) {
		var body TriggerDistillRequest
		if req.ContentLength > 0 {
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
				return
			}
		}
		// Validate optional string fields: length limits + charset.
		if len(body.ParentModelID) > 256 {
			writeErr(w, http.StatusBadRequest, "parent_model_id too long (max 256 chars)")
			return
		}
		if body.ParentModelID != "" && !isValidUTF8NoBOM(body.ParentModelID) {
			writeErr(w, http.StatusBadRequest, "parent_model_id contains invalid characters")
			return
		}
		if len(body.NewModelID) > 256 {
			writeErr(w, http.StatusBadRequest, "new_model_id too long (max 256 chars)")
			return
		}
		if body.NewModelID != "" && !isValidUTF8NoBOM(body.NewModelID) {
			writeErr(w, http.StatusBadRequest, "new_model_id contains invalid characters")
			return
		}
		if len(body.BaseCheckpointPath) > 1024 {
			writeErr(w, http.StatusBadRequest, "base_checkpoint_path too long (max 1024 chars)")
			return
		}
		if body.BaseCheckpointPath != "" && !isValidUTF8NoBOM(body.BaseCheckpointPath) {
			writeErr(w, http.StatusBadRequest, "base_checkpoint_path contains invalid characters")
			return
		}
		if len(body.OutputAdapterPath) > 1024 {
			writeErr(w, http.StatusBadRequest, "output_adapter_path too long (max 1024 chars)")
			return
		}
		if body.OutputAdapterPath != "" && !isValidUTF8NoBOM(body.OutputAdapterPath) {
			writeErr(w, http.StatusBadRequest, "output_adapter_path contains invalid characters")
			return
		}
		if body.MinSamples < 0 {
			writeErr(w, http.StatusBadRequest, "min_samples must be non-negative")
			return
		}
		if body.Threshold < 0 {
			writeErr(w, http.StatusBadRequest, "threshold must be non-negative")
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 10*time.Second)
		defer cancel()

		parent := firstNonEmpty(body.ParentModelID, os.Getenv("NANO_DISTILL_PARENT_MODEL_ID"), "qwen3.6-27b-base")
		newID := body.NewModelID
		if newID == "" {
			newID = fmt.Sprintf("%s-ft-%s", parent, time.Now().UTC().Format("2006-01-02-150405"))
		}
		minSamples := body.MinSamples
		if minSamples <= 0 {
			minSamples = envIntOr("NANO_DISTILL_MIN_SAMPLES", 500)
		}
		threshold := body.Threshold
		if threshold <= 0 {
			threshold = envFloatOr("NANO_DISTILL_THRESHOLD", 0.5)
		}
		baseCkpt := firstNonEmpty(body.BaseCheckpointPath, os.Getenv("NANO_DISTILL_BASE_CKPT"),
			"/path/to/qwen3.6-27b-nvfp8/")
		workspaceRoot := firstNonEmpty(os.Getenv("NANO_DISTILL_WORKSPACE_ROOT"), "/var/lib/nano-research")
		outputRoot := firstNonEmpty(os.Getenv("NANO_DISTILL_OUTPUT_ROOT"),
			"/path/to/checkpoints")

		// 1. Insert the seed distill_run row so the workflow has a target
		//    to update via MarkDistillStatus. Created before the workflow
		//    starts so a failure to enqueue is still recorded as 'pending'.
		distillRunID := uuid.New()
		if _, err := pool.Exec(ctx, `
			INSERT INTO evo.distill_runs (id, parent_model_id, status)
			VALUES ($1, $2, 'pending')`,
			distillRunID, parent); err != nil {
			writeErr(w, http.StatusInternalServerError, "create distill_run: "+err.Error())
			return
		}

		workspace := fmt.Sprintf("%s/distill/%s", workspaceRoot, distillRunID.String())
		if err := os.MkdirAll(workspace, 0o755); err != nil {
			writeErr(w, http.StatusInternalServerError, "mkdir distill workspace: "+err.Error())
			return
		}
		outputAdapter := firstNonEmpty(body.OutputAdapterPath,
			fmt.Sprintf("%s/%s/adapter", outputRoot, distillRunID.String()))

		// 2. Mint a session row for trace attribution during dataprep + eval.
		var sessionID uuid.UUID
		if err := pool.QueryRow(ctx, `
			INSERT INTO evo.llm_sessions (kind, external_id)
			VALUES ('nano-distill', $1::text) RETURNING id`,
			distillRunID.String()).Scan(&sessionID); err != nil {
			writeErr(w, http.StatusInternalServerError, "create session: "+err.Error())
			return
		}

		// 3. Kick off the workflow with RejectDuplicate ID reuse so only
		//    one distill run is active per (parent, day). The id encodes
		//    the parent so different parents can run in parallel if we
		//    ever need it.
		wfID := fmt.Sprintf("nano-distill-%s-%s", parent, time.Now().UTC().Format("20060102T150405"))
		_, err := tc.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:                       wfID,
			TaskQueue:                workflows.TaskQueue,
			WorkflowIDReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
			WorkflowExecutionTimeout: 8 * time.Hour,
		}, workflows.WorkflowDistillTrain, workflows.DistillTrainInput{
			DistillRunID:       distillRunID,
			ParentModelID:      parent,
			NewModelID:         newID,
			Workspace:          workspace,
			BaseCheckpointPath: baseCkpt,
			OutputAdapterPath:  outputAdapter,
			SessionID:          sessionID,
			SessionKind:        "nano-distill",
			MinSamples:         minSamples,
			Threshold:          threshold,
			JudgeBaseURL:       os.Getenv("NANO_DISTILL_JUDGE_BASE_URL"),
			JudgeModelID:       os.Getenv("NANO_DISTILL_JUDGE_MODEL_ID"),
		})
		if err != nil {
			logger.WithError(err).Error("temporal ExecuteWorkflow failed (distill)")
			_, _ = pool.Exec(ctx, `UPDATE evo.distill_runs SET status='failed', error=$2, completed_at=NOW() WHERE id=$1`,
				distillRunID, "start workflow: "+err.Error())
			writeErr(w, http.StatusInternalServerError, "start workflow: "+err.Error())
			return
		}
		writeJSON(w, http.StatusCreated, TriggerDistillResponse{
			DistillRunID: distillRunID.String(),
			WorkflowID:   wfID,
		})
	}).Methods(http.MethodPost)

	r.HandleFunc("/v1/nano/distill/runs", func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
		defer cancel()
		rows, err := pool.Query(ctx, `
			SELECT id, parent_model_id, new_model_id, status, sample_count,
			       eval_old_mean, eval_new_mean, eval_delta, adapter_path, error,
			       started_at, completed_at
			  FROM evo.distill_runs
			 ORDER BY started_at DESC
			 LIMIT 50`)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		defer rows.Close()
		out := []DistillRunRow{}
		for rows.Next() {
			row, err := scanDistillRun(rows)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					break
				}
				writeErr(w, http.StatusInternalServerError, err.Error())
				return
			}
			out = append(out, row)
		}
		writeJSON(w, http.StatusOK, out)
	}).Methods(http.MethodGet)

	r.HandleFunc("/v1/nano/distill/runs/{id}", func(w http.ResponseWriter, req *http.Request) {
		id, err := uuid.Parse(mux.Vars(req)["id"])
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid distill run id")
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
		defer cancel()
		row := pool.QueryRow(ctx, `
			SELECT id, parent_model_id, new_model_id, status, sample_count,
			       eval_old_mean, eval_new_mean, eval_delta, adapter_path, error,
			       started_at, completed_at
			  FROM evo.distill_runs WHERE id = $1`, id)
		out, err := scanDistillRun(row)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				writeErr(w, http.StatusNotFound, "not found")
				return
			}
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, out)
	}).Methods(http.MethodGet)
}

// scanLike is satisfied by both pgx.Row and pgx.Rows.
type scanLike interface {
	Scan(dest ...any) error
}

func scanDistillRun(s scanLike) (DistillRunRow, error) {
	var (
		id          uuid.UUID
		parent      string
		newID       *string
		status      string
		sampleCount *int
		oldMean     *float64
		newMean     *float64
		delta       *float64
		adapterPath *string
		errText     *string
		startedAt   time.Time
		completedAt *time.Time
	)
	if err := s.Scan(&id, &parent, &newID, &status, &sampleCount,
		&oldMean, &newMean, &delta, &adapterPath, &errText,
		&startedAt, &completedAt); err != nil {
		return DistillRunRow{}, err
	}
	out := DistillRunRow{
		ID:            id.String(),
		ParentModelID: parent,
		NewModelID:    newID,
		Status:        status,
		SampleCount:   sampleCount,
		EvalOldMean:   oldMean,
		EvalNewMean:   newMean,
		EvalDelta:     delta,
		AdapterPath:   adapterPath,
		Error:         errText,
		StartedAt:     startedAt.UTC().Format(time.RFC3339),
	}
	if completedAt != nil {
		s := completedAt.UTC().Format(time.RFC3339)
		out.CompletedAt = &s
	}
	return out, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func envIntOr(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func envFloatOr(key string, def float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return n
}
