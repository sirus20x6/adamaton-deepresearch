package store

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Artifact struct {
	ID        uuid.UUID
	RunID     uuid.UUID
	Stage     string
	Kind      string
	Name      string
	Path      string
	Bytes     int64
	TraceID   *uuid.UUID
	CreatedAt time.Time
}

// InsertArtifact upserts a row into evo.research_artifacts. The
// (run_id, stage, name) UNIQUE constraint lets us idempotently re-run
// a stage by relying on ON CONFLICT DO UPDATE — the latest write wins,
// which matches our retry semantics.
func InsertArtifact(ctx context.Context, pool *pgxpool.Pool, a Artifact) (uuid.UUID, error) {
	if a.ID == uuid.Nil {
		a.ID = uuid.New()
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO evo.research_artifacts (id, run_id, stage, kind, name, path, bytes, trace_id, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now())
		ON CONFLICT (run_id, stage, name) DO UPDATE
		  SET kind=EXCLUDED.kind, path=EXCLUDED.path, bytes=EXCLUDED.bytes,
		      trace_id=EXCLUDED.trace_id, created_at=now()
	`, a.ID, a.RunID, a.Stage, a.Kind, a.Name, a.Path, a.Bytes, a.TraceID)
	return a.ID, err
}

// ListArtifacts returns artifacts for a run ordered by stage then name.
// The stage ordering is alphabetical of the workflow constants which is
// NOT the pipeline order; callers that care should re-sort by
// workflows.OrderedStages.
func ListArtifacts(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID) ([]Artifact, error) {
	rows, err := pool.Query(ctx, `
		SELECT id, run_id, stage, kind, name, path, bytes, trace_id, created_at
		  FROM evo.research_artifacts WHERE run_id = $1 ORDER BY stage, name`, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Artifact{}
	for rows.Next() {
		var a Artifact
		if err := rows.Scan(&a.ID, &a.RunID, &a.Stage, &a.Kind, &a.Name, &a.Path, &a.Bytes, &a.TraceID, &a.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}
