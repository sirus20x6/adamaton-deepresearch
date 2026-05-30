package routes

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/client"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/store"
	"github.com/sirus20x6/adamaton-deepresearch/nano-research/workflows"
)

// RunsConfig holds the dependencies the runs handlers need. The
// workspace root is configurable so dev (Pi mount) and prod (a Pi-side
// tmpfs or NFS share) can differ; default is /var/lib/nano-research.
type RunsConfig struct {
	Pool          *pgxpool.Pool
	Temporal      client.Client
	WorkspaceRoot string
	Logger        *logrus.Logger
}

type CreateRunRequest struct {
	Topic   string `json:"topic"`
	Profile string `json:"profile,omitempty"`
}

type RunResponse struct {
	ID          uuid.UUID  `json:"id"`
	Topic       string     `json:"topic"`
	Profile     string     `json:"profile"`
	Status      string     `json:"status"`
	SessionID   uuid.UUID  `json:"session_id"`
	Workspace   string     `json:"workspace"`
	WorkflowID  *string    `json:"workflow_id,omitempty"`
	StartedAt   time.Time  `json:"started_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
}

func toRunResponse(r store.Run) RunResponse {
	return RunResponse{
		ID:          r.ID,
		Topic:       r.Topic,
		Profile:     r.Profile,
		Status:      r.Status,
		SessionID:   r.SessionID,
		Workspace:   r.Workspace,
		WorkflowID:  r.WorkflowID,
		StartedAt:   r.StartedAt,
		CompletedAt: r.CompletedAt,
	}
}

func RegisterRuns(r *mux.Router, cfg RunsConfig) {
	r.HandleFunc("/v1/nano/runs", func(w http.ResponseWriter, req *http.Request) {
		var body CreateRunRequest
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
			return
		}
		if body.Topic == "" {
			writeErr(w, http.StatusBadRequest, "topic required")
			return
		}
		if len(body.Topic) > 2048 {
			writeErr(w, http.StatusBadRequest, "topic too long (max 2048 chars)")
			return
		}
		if !isValidUTF8NoBOM(body.Topic) {
			writeErr(w, http.StatusBadRequest, "topic contains invalid characters")
			return
		}
		if body.Profile != "" {
			if len(body.Profile) > 128 {
				writeErr(w, http.StatusBadRequest, "profile too long (max 128 chars)")
				return
			}
			if !isValidUTF8NoBOM(body.Profile) {
				writeErr(w, http.StatusBadRequest, "profile contains invalid characters")
				return
			}
		}
		if body.Profile == "" {
			body.Profile = "local_quick"
		}

		ctx, cancel := context.WithTimeout(req.Context(), 10*time.Second)
		defer cancel()

		// 1. Allocate workspace directory on disk.
		runID := uuid.New()
		workspace := filepath.Join(cfg.WorkspaceRoot, runID.String())
		if err := os.MkdirAll(workspace, 0o755); err != nil {
			writeErr(w, http.StatusInternalServerError, "mkdir workspace: "+err.Error())
			return
		}

		// 2. Insert research_runs + llm_sessions atomically.
		run, err := store.CreateRunWithID(ctx, cfg.Pool, runID, body.Topic, body.Profile, workspace)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "create run: "+err.Error())
			return
		}

		// 3. Kick off the Temporal workflow.
		wfID := "nano-research-" + run.ID.String()
		_, err = cfg.Temporal.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID:        wfID,
			TaskQueue: workflows.TaskQueue,
		}, workflows.WorkflowResearch, workflows.ResearchInput{
			RunID:     run.ID,
			SessionID: run.SessionID,
			Topic:     run.Topic,
			Profile:   run.Profile,
			Workspace: run.Workspace,
		})
		if err != nil {
			cfg.Logger.WithError(err).Error("temporal ExecuteWorkflow failed")
			_ = store.MarkStatus(ctx, cfg.Pool, run.ID, "failed")
			writeErr(w, http.StatusInternalServerError, fmt.Sprintf("start workflow: %v", err))
			return
		}
		if err := store.AttachWorkflowID(ctx, cfg.Pool, run.ID, wfID); err != nil {
			cfg.Logger.WithError(err).Warn("AttachWorkflowID failed; run row will be missing workflow_id")
		}
		run.WorkflowID = &wfID

		writeJSON(w, http.StatusCreated, toRunResponse(run))
	}).Methods(http.MethodPost)

	r.HandleFunc("/v1/nano/runs", func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
		defer cancel()
		status := req.URL.Query().Get("status")
		runs, err := store.ListRuns(ctx, cfg.Pool, 50, status)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		out := make([]RunResponse, len(runs))
		for i, r := range runs {
			out[i] = toRunResponse(r)
		}
		writeJSON(w, http.StatusOK, out)
	}).Methods(http.MethodGet)

	r.HandleFunc("/v1/nano/runs/{id}", func(w http.ResponseWriter, req *http.Request) {
		id, err := uuid.Parse(mux.Vars(req)["id"])
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid run id")
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
		defer cancel()
		run, err := store.GetRun(ctx, cfg.Pool, id)
		if err != nil {
			writeErr(w, http.StatusNotFound, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, toRunResponse(run))
	}).Methods(http.MethodGet)
}
