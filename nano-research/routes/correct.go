package routes

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

type CorrectStageRequest struct {
	PreviousTraceID string `json:"previous_trace_id"`
	Note            string `json:"note"`
}

// RegisterCorrect wires POST /v1/nano/runs/{id}/stages/{stage}/correct.
// The handler appends a synthetic trace row tied to previous_trace_id
// so the harvester (Phase G) will pick up the pair as a distillation
// candidate. The user's note becomes the "follow-up" response; the
// "previous" remains the original stage response. The trace is stamped
// with model_id "human:sirus20x6" (a closed/non-trainable virtual
// model) so the trainable flag prevents accidental distillation
// against a human-authored response.
//
// First call for a session inserts the virtual model row.
func RegisterCorrect(r *mux.Router, pool *pgxpool.Pool, logger *logrus.Logger) {
	r.HandleFunc("/v1/nano/runs/{id}/stages/{stage}/correct", func(w http.ResponseWriter, req *http.Request) {
		runID, err := uuid.Parse(mux.Vars(req)["id"])
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid run id")
			return
		}
		stage := mux.Vars(req)["stage"]
		if stage == "" {
			writeErr(w, http.StatusBadRequest, "stage required")
			return
		}
		if len(stage) > 64 {
			writeErr(w, http.StatusBadRequest, "stage too long (max 64 chars)")
			return
		}
		if !isValidUTF8NoBOM(stage) {
			writeErr(w, http.StatusBadRequest, "stage contains invalid characters")
			return
		}
		var body CorrectStageRequest
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid json: "+err.Error())
			return
		}
		if body.Note == "" {
			writeErr(w, http.StatusBadRequest, "note required")
			return
		}
		if len(body.Note) > 32768 {
			writeErr(w, http.StatusBadRequest, "note too long (max 32768 chars)")
			return
		}
		if !isValidUTF8NoBOM(body.Note) {
			writeErr(w, http.StatusBadRequest, "note contains invalid characters")
			return
		}
		if body.PreviousTraceID != "" && len(body.PreviousTraceID) > 64 {
			writeErr(w, http.StatusBadRequest, "previous_trace_id too long")
			return
		}
		var prevID *uuid.UUID
		if body.PreviousTraceID != "" {
			p, err := uuid.Parse(body.PreviousTraceID)
			if err != nil {
				writeErr(w, http.StatusBadRequest, "invalid previous_trace_id")
				return
			}
			prevID = &p
		}

		ctx, cancel := context.WithTimeout(req.Context(), 5*time.Second)
		defer cancel()

		// Look up the run's session_id.
		var sessionID uuid.UUID
		if err := pool.QueryRow(ctx, `SELECT session_id FROM evo.research_runs WHERE id = $1`, runID).Scan(&sessionID); err != nil {
			writeErr(w, http.StatusNotFound, "run not found: "+err.Error())
			return
		}

		// Ensure the "human:correction" virtual model exists.
		if _, err := pool.Exec(ctx, `
			INSERT INTO evo.models (id, family, kind, trainable, metadata)
			VALUES ('human:correction', 'human', 'closed', false,
			        '{"note": "synthetic model_id for user corrections"}')
			ON CONFLICT (id) DO NOTHING`); err != nil {
			writeErr(w, http.StatusInternalServerError, "ensure human model: "+err.Error())
			return
		}

		// Insert a trace row representing the correction. The prompt is
		// the user's note; the response field is intentionally identical
		// so the harvester sees a clean pair (no model "answer" to learn
		// against — the next stage's regenerated response is what
		// becomes the chosen target).
		traceID := uuid.New()
		if _, err := pool.Exec(ctx, `
			INSERT INTO evo.llm_traces
			  (id, session_id, previous_trace_id, model_id, stage,
			   prompt, response, metadata)
			VALUES ($1, $2, $3, 'human:correction', $4, $5, $5,
			        jsonb_build_object('source','correction-ui','run_id',$6::text))`,
			traceID, sessionID, prevID, stage, body.Note, runID.String()); err != nil {
			writeErr(w, http.StatusInternalServerError, "insert correction: "+err.Error())
			return
		}

		writeJSON(w, http.StatusCreated, map[string]any{
			"trace_id": traceID.String(),
			"stage":    stage,
		})
	}).Methods(http.MethodPost)
}
