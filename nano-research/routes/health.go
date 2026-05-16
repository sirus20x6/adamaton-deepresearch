// Package routes wires HTTP handlers onto the gorilla/mux router for the
// nano-research service. Each file in this package owns one endpoint
// family. Phase B ships /healthz + the runs stub; events + SSE + debug
// land in Phase E.
package routes

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

func RegisterHealth(r *mux.Router, pool *pgxpool.Pool, logger *logrus.Logger) {
	r.HandleFunc("/healthz", func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
		defer cancel()
		status := "ok"
		dbOK := true
		if err := pool.Ping(ctx); err != nil {
			logger.WithError(err).Warn("healthz: db ping failed")
			status = "degraded"
			dbOK = false
		}
		body := map[string]any{
			"status":  status,
			"service": "nano-research",
			"db":      dbOK,
		}
		w.Header().Set("Content-Type", "application/json")
		if !dbOK {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(body)
	}).Methods(http.MethodGet)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]any{"error": msg})
}
