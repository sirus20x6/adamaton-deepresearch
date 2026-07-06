package store

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sirus20x6/adamaton-core/pgutil"
)

// testSchema is the minimal slice of the evo schema (migration
// 0007_nano_research) that the store package touches: llm_sessions,
// research_runs, research_artifacts.
const testSchema = `
CREATE SCHEMA IF NOT EXISTS evo;

CREATE TABLE evo.llm_sessions (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    kind        TEXT NOT NULL,
    external_id TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE evo.research_runs (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic        TEXT NOT NULL,
    profile      TEXT NOT NULL DEFAULT 'local_quick',
    status       TEXT NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending','running','completed','failed','cancelled')),
    session_id   UUID NOT NULL REFERENCES evo.llm_sessions(id),
    workspace    TEXT NOT NULL,
    workflow_id  TEXT,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE TABLE evo.research_artifacts (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id      UUID NOT NULL REFERENCES evo.research_runs(id) ON DELETE CASCADE,
    stage       TEXT NOT NULL,
    kind        TEXT NOT NULL
                 CHECK (kind IN ('markdown','code','figure','pdf','json','tex','log')),
    name        TEXT NOT NULL,
    path        TEXT NOT NULL,
    bytes       BIGINT,
    trace_id    UUID,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, stage, name)
);
`

// newTestPool spins up (or reuses) the shared test postgres container,
// applies the evo schema subset, and returns a pool. Skips when docker-
// backed tests are disabled per the repo convention.
func newTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if os.Getenv("GOGENTS_SKIP_DOCKER_TESTS") != "" {
		t.Skip("GOGENTS_SKIP_DOCKER_TESTS set")
	}
	pool := pgutil.NewTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, testSchema); err != nil {
		t.Fatalf("apply test schema: %v", err)
	}
	return pool
}

func TestCreateRunWithID_RoundTrip(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	runID := uuid.New()
	run, err := CreateRunWithID(ctx, pool, runID, "test topic", "local_quick", "/ws/"+runID.String())
	if err != nil {
		t.Fatalf("CreateRunWithID: %v", err)
	}
	if run.ID != runID {
		t.Errorf("run.ID = %s, want %s", run.ID, runID)
	}
	if run.Status != "pending" {
		t.Errorf("run.Status = %q, want pending", run.Status)
	}
	if run.SessionID == uuid.Nil {
		t.Error("run.SessionID is nil")
	}

	// The llm_sessions row must exist with kind + external_id linkage.
	var kind, externalID string
	if err := pool.QueryRow(ctx,
		`SELECT kind, external_id FROM evo.llm_sessions WHERE id = $1`, run.SessionID,
	).Scan(&kind, &externalID); err != nil {
		t.Fatalf("select llm_sessions: %v", err)
	}
	if kind != "nano-research" || externalID != runID.String() {
		t.Errorf("session row = (%q, %q), want (nano-research, %s)", kind, externalID, runID)
	}

	got, err := GetRun(ctx, pool, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if got.Topic != "test topic" || got.Profile != "local_quick" || got.Workspace != run.Workspace {
		t.Errorf("GetRun = %+v, want fields of %+v", got, run)
	}
	if got.WorkflowID != nil {
		t.Errorf("WorkflowID = %v, want nil before attach", *got.WorkflowID)
	}
	if got.CompletedAt != nil {
		t.Errorf("CompletedAt = %v, want nil for pending run", *got.CompletedAt)
	}
}

func TestGetRun_NotFound(t *testing.T) {
	pool := newTestPool(t)
	_, err := GetRun(context.Background(), pool, uuid.New())
	if err == nil {
		t.Fatal("want error for missing run, got nil")
	}
	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("error = %q, want substring 'not found'", err.Error())
	}
}

func TestMarkStatus(t *testing.T) {
	tests := []struct {
		status        string
		wantCompleted bool
	}{
		{"running", false},
		{"completed", true},
		{"failed", true},
		{"cancelled", true},
	}
	pool := newTestPool(t)
	ctx := context.Background()

	for _, tt := range tests {
		t.Run(tt.status, func(t *testing.T) {
			runID := uuid.New()
			if _, err := CreateRunWithID(ctx, pool, runID, "t", "p", "/ws"); err != nil {
				t.Fatalf("CreateRunWithID: %v", err)
			}
			if err := MarkStatus(ctx, pool, runID, tt.status); err != nil {
				t.Fatalf("MarkStatus(%s): %v", tt.status, err)
			}
			got, err := GetRun(ctx, pool, runID)
			if err != nil {
				t.Fatalf("GetRun: %v", err)
			}
			if got.Status != tt.status {
				t.Errorf("Status = %q, want %q", got.Status, tt.status)
			}
			if (got.CompletedAt != nil) != tt.wantCompleted {
				t.Errorf("CompletedAt set = %v, want %v", got.CompletedAt != nil, tt.wantCompleted)
			}
		})
	}
}

func TestAttachWorkflowID(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	runID := uuid.New()
	if _, err := CreateRunWithID(ctx, pool, runID, "t", "p", "/ws"); err != nil {
		t.Fatalf("CreateRunWithID: %v", err)
	}
	if err := AttachWorkflowID(ctx, pool, runID, "nano-research-"+runID.String()); err != nil {
		t.Fatalf("AttachWorkflowID: %v", err)
	}
	got, err := GetRun(ctx, pool, runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if got.WorkflowID == nil || *got.WorkflowID != "nano-research-"+runID.String() {
		t.Errorf("WorkflowID = %v, want nano-research-%s", got.WorkflowID, runID)
	}
}

func TestListRuns(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	// Three runs with staggered started_at so ordering is deterministic.
	ids := make([]uuid.UUID, 3)
	for i := range ids {
		ids[i] = uuid.New()
		if _, err := CreateRunWithID(ctx, pool, ids[i], "topic", "p", "/ws"); err != nil {
			t.Fatalf("CreateRunWithID: %v", err)
		}
		// Push started_at apart; CreateRunWithID stamps time.Now which
		// can collide at microsecond granularity.
		if _, err := pool.Exec(ctx,
			`UPDATE evo.research_runs SET started_at = now() + make_interval(secs => $1) WHERE id = $2`,
			i, ids[i]); err != nil {
			t.Fatalf("stagger started_at: %v", err)
		}
	}
	if err := MarkStatus(ctx, pool, ids[1], "completed"); err != nil {
		t.Fatalf("MarkStatus: %v", err)
	}

	t.Run("newest first", func(t *testing.T) {
		runs, err := ListRuns(ctx, pool, 50, "")
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		if len(runs) != 3 {
			t.Fatalf("len = %d, want 3", len(runs))
		}
		if runs[0].ID != ids[2] || runs[2].ID != ids[0] {
			t.Errorf("order = [%s %s %s], want newest-first [%s %s %s]",
				runs[0].ID, runs[1].ID, runs[2].ID, ids[2], ids[1], ids[0])
		}
	})

	t.Run("status filter", func(t *testing.T) {
		runs, err := ListRuns(ctx, pool, 50, "completed")
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		if len(runs) != 1 || runs[0].ID != ids[1] {
			t.Fatalf("filtered runs = %v, want exactly [%s]", runs, ids[1])
		}
	})

	t.Run("limit clamps to 50 default on bad values", func(t *testing.T) {
		for _, badLimit := range []int{0, -1, 201} {
			if _, err := ListRuns(ctx, pool, badLimit, ""); err != nil {
				t.Errorf("ListRuns(limit=%d): %v", badLimit, err)
			}
		}
	})

	t.Run("limit applies", func(t *testing.T) {
		runs, err := ListRuns(ctx, pool, 2, "")
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		if len(runs) != 2 {
			t.Errorf("len = %d, want 2", len(runs))
		}
	})
}

func TestInsertArtifact_UpsertAndList(t *testing.T) {
	pool := newTestPool(t)
	ctx := context.Background()

	runID := uuid.New()
	if _, err := CreateRunWithID(ctx, pool, runID, "t", "p", "/ws"); err != nil {
		t.Fatalf("CreateRunWithID: %v", err)
	}

	first := Artifact{
		RunID: runID, Stage: "WRITING", Kind: "markdown",
		Name: "report.md", Path: "artifacts/report.md", Bytes: 100,
	}
	id1, err := InsertArtifact(ctx, pool, first)
	if err != nil {
		t.Fatalf("InsertArtifact: %v", err)
	}
	if id1 == uuid.Nil {
		t.Fatal("InsertArtifact returned nil id")
	}

	// Same (run_id, stage, name) → upsert updates in place, row count
	// stays 1 and the payload columns take the new values.
	traceID := uuid.New()
	second := first
	second.Kind = "log"
	second.Path = "artifacts/report.v2.md"
	second.Bytes = 999
	second.TraceID = &traceID
	if _, err := InsertArtifact(ctx, pool, second); err != nil {
		t.Fatalf("InsertArtifact upsert: %v", err)
	}

	arts, err := ListArtifacts(ctx, pool, runID)
	if err != nil {
		t.Fatalf("ListArtifacts: %v", err)
	}
	if len(arts) != 1 {
		t.Fatalf("len = %d, want 1 after upsert", len(arts))
	}
	got := arts[0]
	if got.Kind != "log" || got.Path != "artifacts/report.v2.md" || got.Bytes != 999 {
		t.Errorf("upserted artifact = %+v, want kind=log path=artifacts/report.v2.md bytes=999", got)
	}
	if got.TraceID == nil || *got.TraceID != traceID {
		t.Errorf("TraceID = %v, want %s", got.TraceID, traceID)
	}

	// Ordering: stage then name, alphabetical.
	for _, a := range []Artifact{
		{RunID: runID, Stage: "CODING", Kind: "code", Name: "b.py", Path: "b.py"},
		{RunID: runID, Stage: "CODING", Kind: "code", Name: "a.py", Path: "a.py"},
	} {
		if _, err := InsertArtifact(ctx, pool, a); err != nil {
			t.Fatalf("InsertArtifact: %v", err)
		}
	}
	arts, err = ListArtifacts(ctx, pool, runID)
	if err != nil {
		t.Fatalf("ListArtifacts: %v", err)
	}
	if len(arts) != 3 {
		t.Fatalf("len = %d, want 3", len(arts))
	}
	wantOrder := []string{"a.py", "b.py", "report.md"}
	for i, want := range wantOrder {
		if arts[i].Name != want {
			t.Errorf("arts[%d].Name = %q, want %q (stage-then-name order)", i, arts[i].Name, want)
		}
	}

	// Unknown run → empty non-nil slice.
	none, err := ListArtifacts(ctx, pool, uuid.New())
	if err != nil {
		t.Fatalf("ListArtifacts(unknown): %v", err)
	}
	if none == nil || len(none) != 0 {
		t.Errorf("ListArtifacts(unknown) = %v, want empty non-nil slice", none)
	}
}

func TestDialPostgres_Errors(t *testing.T) {
	t.Run("unparseable dsn", func(t *testing.T) {
		if _, err := DialPostgres(context.Background(), "://not-a-dsn"); err == nil {
			t.Fatal("want parse error, got nil")
		} else if !strings.Contains(err.Error(), "parse dsn") {
			t.Errorf("error = %q, want parse dsn", err.Error())
		}
	})
	t.Run("unreachable host fails ping", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := DialPostgres(ctx, "postgres://u:p@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
		if err == nil {
			t.Fatal("want ping error, got nil")
		}
		if !strings.Contains(err.Error(), "ping") {
			t.Errorf("error = %q, want ping", err.Error())
		}
	})
}
