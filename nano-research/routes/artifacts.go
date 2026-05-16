package routes

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/store"
)

type ArtifactRow struct {
	ID        string `json:"id"`
	Stage     string `json:"stage"`
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Path      string `json:"path"`
	Bytes     int64  `json:"bytes"`
	TraceID   string `json:"trace_id,omitempty"`
	CreatedAt string `json:"created_at"`
}

// RegisterArtifacts wires:
//   GET /v1/nano/runs/{id}/artifacts        → list rows
//   GET /v1/nano/runs/{id}/artifacts/{name} → stream file from workspace
func RegisterArtifacts(r *mux.Router, pool *pgxpool.Pool, workspaceRoot string, logger *logrus.Logger) {
	r.HandleFunc("/v1/nano/runs/{id}/artifacts", func(w http.ResponseWriter, req *http.Request) {
		id, err := uuid.Parse(mux.Vars(req)["id"])
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid run id")
			return
		}
		arts, err := store.ListArtifacts(req.Context(), pool, id)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		out := make([]ArtifactRow, len(arts))
		for i, a := range arts {
			row := ArtifactRow{
				ID: a.ID.String(), Stage: a.Stage, Kind: a.Kind,
				Name: a.Name, Path: a.Path, Bytes: a.Bytes,
				CreatedAt: a.CreatedAt.UTC().Format("2006-01-02T15:04:05Z"),
			}
			if a.TraceID != nil {
				row.TraceID = a.TraceID.String()
			}
			out[i] = row
		}
		writeJSON(w, http.StatusOK, out)
	}).Methods(http.MethodGet)

	r.HandleFunc("/v1/nano/runs/{id}/artifacts/{name}", func(w http.ResponseWriter, req *http.Request) {
		id, err := uuid.Parse(mux.Vars(req)["id"])
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid run id")
			return
		}
		run, err := store.GetRun(req.Context(), pool, id)
		if err != nil {
			writeErr(w, http.StatusNotFound, err.Error())
			return
		}
		name := mux.Vars(req)["name"]
		// Refuse paths that try to escape the workspace.
		if strings.Contains(name, "..") || strings.HasPrefix(name, "/") {
			writeErr(w, http.StatusBadRequest, "invalid artifact name")
			return
		}
		arts, err := store.ListArtifacts(req.Context(), pool, id)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		var rel string
		var contentType string
		for _, a := range arts {
			if a.Name == name {
				rel = a.Path
				contentType = contentTypeFor(a.Kind, a.Name)
				break
			}
		}
		if rel == "" {
			writeErr(w, http.StatusNotFound, "artifact not found")
			return
		}
		full := filepath.Join(run.Workspace, rel)
		// Belt: re-check after join.
		if !strings.HasPrefix(full, run.Workspace) {
			writeErr(w, http.StatusBadRequest, "path escape")
			return
		}
		fi, err := os.Stat(full)
		if err != nil {
			writeErr(w, http.StatusNotFound, "file gone: "+err.Error())
			return
		}
		f, err := os.Open(full)
		if err != nil {
			writeErr(w, http.StatusInternalServerError, err.Error())
			return
		}
		defer f.Close()
		w.Header().Set("Content-Type", contentType)
		http.ServeContent(w, req, name, fi.ModTime(), f)
	}).Methods(http.MethodGet)
}

func contentTypeFor(kind, name string) string {
	switch kind {
	case "pdf":
		return "application/pdf"
	case "figure":
		if strings.HasSuffix(name, ".svg") {
			return "image/svg+xml"
		}
		if strings.HasSuffix(name, ".png") {
			return "image/png"
		}
		return "application/octet-stream"
	case "markdown":
		return "text/markdown; charset=utf-8"
	case "code", "tex", "json", "log":
		return "text/plain; charset=utf-8"
	default:
		return "application/octet-stream"
	}
}
