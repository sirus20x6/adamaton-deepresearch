package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Run mirrors a row in evo.research_runs.
type Run struct {
	ID          uuid.UUID
	Topic       string
	Profile     string
	Status      string
	SessionID   uuid.UUID
	Workspace   string
	WorkflowID  *string
	StartedAt   time.Time
	CompletedAt *time.Time
}

// CreateRunWithID inserts a row in evo.research_runs and, atomically,
// the matching evo.llm_sessions row. Caller supplies the run id so the
// HTTP layer can allocate the workspace path before insert. Returns the
// new Run with status='pending'.
func CreateRunWithID(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, topic, profile, workspace string) (Run, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return Run{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	r := Run{
		ID:        runID,
		Topic:     topic,
		Profile:   profile,
		Status:    "pending",
		SessionID: uuid.New(),
		Workspace: workspace,
		StartedAt: time.Now().UTC(),
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO evo.llm_sessions (id, kind, external_id)
		VALUES ($1, 'nano-research', $2)
	`, r.SessionID, r.ID.String())
	if err != nil {
		return Run{}, fmt.Errorf("insert llm_sessions: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO evo.research_runs (id, topic, profile, status, session_id, workspace, started_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
	`, r.ID, r.Topic, r.Profile, r.Status, r.SessionID, r.Workspace, r.StartedAt)
	if err != nil {
		return Run{}, fmt.Errorf("insert research_runs: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Run{}, err
	}
	return r, nil
}

// MarkStatus updates the status (and completed_at if terminal) for a run.
func MarkStatus(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, status string) error {
	terminal := status == "completed" || status == "failed" || status == "cancelled"
	if terminal {
		_, err := pool.Exec(ctx, `
			UPDATE evo.research_runs SET status = $1, completed_at = now()
			 WHERE id = $2
		`, status, runID)
		return err
	}
	_, err := pool.Exec(ctx, `
		UPDATE evo.research_runs SET status = $1 WHERE id = $2
	`, status, runID)
	return err
}

// AttachWorkflowID stores the Temporal workflow id on the run row so the
// SPA can query workflow state directly.
func AttachWorkflowID(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID, wfID string) error {
	_, err := pool.Exec(ctx, `UPDATE evo.research_runs SET workflow_id = $1 WHERE id = $2`, wfID, runID)
	return err
}

// GetRun fetches a single run by id.
func GetRun(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID) (Run, error) {
	row := pool.QueryRow(ctx, `
		SELECT id, topic, profile, status, session_id, workspace, workflow_id, started_at, completed_at
		  FROM evo.research_runs WHERE id = $1
	`, runID)
	var r Run
	if err := row.Scan(&r.ID, &r.Topic, &r.Profile, &r.Status, &r.SessionID, &r.Workspace, &r.WorkflowID, &r.StartedAt, &r.CompletedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Run{}, fmt.Errorf("run %s not found", runID)
		}
		return Run{}, err
	}
	return r, nil
}

// ListRuns returns the most recent runs first.
func ListRuns(ctx context.Context, pool *pgxpool.Pool, limit int, status string) ([]Run, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var rows pgx.Rows
	var err error
	if status != "" {
		rows, err = pool.Query(ctx, `
			SELECT id, topic, profile, status, session_id, workspace, workflow_id, started_at, completed_at
			  FROM evo.research_runs WHERE status = $1
			 ORDER BY started_at DESC LIMIT $2
		`, status, limit)
	} else {
		rows, err = pool.Query(ctx, `
			SELECT id, topic, profile, status, session_id, workspace, workflow_id, started_at, completed_at
			  FROM evo.research_runs
			 ORDER BY started_at DESC LIMIT $1
		`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Run{}
	for rows.Next() {
		var r Run
		if err := rows.Scan(&r.ID, &r.Topic, &r.Profile, &r.Status, &r.SessionID, &r.Workspace, &r.WorkflowID, &r.StartedAt, &r.CompletedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}
