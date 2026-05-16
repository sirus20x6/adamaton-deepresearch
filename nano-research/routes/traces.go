package routes

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

type TraceRow struct {
	ID              string `json:"id"`
	Stage           string `json:"stage,omitempty"`
	ModelID         string `json:"model_id"`
	ModelFamily     string `json:"model_family"`
	ModelKind       string `json:"model_kind"`
	Trainable       bool   `json:"trainable"`
	PreviousTraceID string `json:"previous_trace_id,omitempty"`
	SkillContext    string `json:"skill_context,omitempty"`
	MemoryContext   string `json:"memory_context,omitempty"`
	Prompt          string `json:"prompt"`
	Response        string `json:"response"`
	InputTokens     int    `json:"input_tokens,omitempty"`
	OutputTokens    int    `json:"output_tokens,omitempty"`
	LatencyMs       int    `json:"latency_ms,omitempty"`
	CreatedAt       string `json:"created_at"`
}

// RegisterTraces wires GET /v1/nano/runs/{id}/traces — joins llm_traces
// with the run's session_id and evo.models so the SPA can render model
// attribution badges + the trainable flag.
func RegisterTraces(r *mux.Router, pool *pgxpool.Pool, logger *logrus.Logger) {
	r.HandleFunc("/v1/nano/runs/{id}/traces", func(w http.ResponseWriter, req *http.Request) {
		id, err := uuid.Parse(mux.Vars(req)["id"])
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid run id")
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
		defer cancel()
		rows, err := pool.Query(ctx, `
			SELECT t.id, t.stage, t.model_id, m.family, m.kind, m.trainable,
			       t.previous_trace_id, t.skill_context, t.memory_context,
			       t.prompt, t.response, t.input_tokens, t.output_tokens,
			       t.latency_ms, t.created_at
			  FROM evo.llm_traces t
			  JOIN evo.research_runs r ON r.session_id = t.session_id
			  JOIN evo.models m ON m.id = t.model_id
			 WHERE r.id = $1
			 ORDER BY t.created_at`, id)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		defer rows.Close()
		out := []TraceRow{}
		for rows.Next() {
			var row TraceRow
			var stage, skill, mem *string
			var prev *uuid.UUID
			var created time.Time
			var inT, outT, lat *int
			if err := rows.Scan(
				&row.ID, &stage, &row.ModelID, &row.ModelFamily, &row.ModelKind, &row.Trainable,
				&prev, &skill, &mem, &row.Prompt, &row.Response, &inT, &outT, &lat, &created,
			); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					break
				}
				writeErr(w, http.StatusInternalServerError, err.Error())
				return
			}
			if stage != nil {
				row.Stage = *stage
			}
			if prev != nil {
				row.PreviousTraceID = prev.String()
			}
			if skill != nil {
				row.SkillContext = *skill
			}
			if mem != nil {
				row.MemoryContext = *mem
			}
			if inT != nil {
				row.InputTokens = *inT
			}
			if outT != nil {
				row.OutputTokens = *outT
			}
			if lat != nil {
				row.LatencyMs = *lat
			}
			row.CreatedAt = created.UTC().Format(time.RFC3339)
			out = append(out, row)
		}
		writeJSON(w, http.StatusOK, out)
	}).Methods(http.MethodGet)
}
