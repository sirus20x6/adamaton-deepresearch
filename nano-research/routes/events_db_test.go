package routes

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sirus20x6/adamaton-core/pgutil"
	"github.com/sirus20x6/adamaton-deepresearch/nano-research/store"
)

// eventsTestSchema is the subset of evo the SSE handler's poll path
// reads (research_runs + research_artifacts) plus llm_sessions for the
// run-row FK.
const eventsTestSchema = `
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
    kind        TEXT NOT NULL,
    name        TEXT NOT NULL,
    path        TEXT NOT NULL,
    bytes       BIGINT,
    trace_id    UUID,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, stage, name)
);
`

func newEventsTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if os.Getenv("GOGENTS_SKIP_DOCKER_TESTS") != "" {
		t.Skip("GOGENTS_SKIP_DOCKER_TESTS set")
	}
	pool := pgutil.NewTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := pool.Exec(ctx, eventsTestSchema); err != nil {
		t.Fatalf("apply events test schema: %v", err)
	}
	return pool
}

// TestEvents_TerminalRunEmitsDone exercises the poll-fallback terminal
// path against a real Postgres: a run already in status=completed must
// produce a "done" event within a couple of poll ticks and then the
// handler must close the stream on its own (auto-terminate).
func TestEvents_TerminalRunEmitsDone(t *testing.T) {
	pool := newEventsTestPool(t)
	ctx := context.Background()

	runID := uuid.New()
	if _, err := store.CreateRunWithID(ctx, pool, runID, "t", "p", "/ws"); err != nil {
		t.Fatalf("CreateRunWithID: %v", err)
	}
	if err := store.MarkStatus(ctx, pool, runID, "completed"); err != nil {
		t.Fatalf("MarkStatus: %v", err)
	}

	r := mux.NewRouter()
	RegisterEvents(r, pool, quietLogger())
	srv := httptest.NewServer(r)
	defer srv.Close()

	reqCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, srv.URL+"/v1/nano/runs/"+runID.String()+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET events: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	// Frame 1 must be the flushed hello; a later frame must be "done"
	// with the terminal status. The poller ticks at 1s, so if flushing
	// or the terminal-status branch were broken this read would hang
	// until the 15s request deadline fails the test.
	frame := readSSEFrame(t, resp.Body)
	if frame.event != "hello" {
		t.Fatalf("first event = %q, want hello", frame.event)
	}
	deadline := time.After(10 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatal("no done event within 10s of connecting to a completed run")
		default:
		}
		frame = readSSEFrame(t, resp.Body)
		if frame.event == "done" {
			break
		}
	}
	if want := `{"status":"completed"}`; frame.data != want {
		t.Errorf("done data = %q, want %q", frame.data, want)
	}

	// Auto-terminate: the server cancels its own context after done,
	// so the body reaches EOF without the client hanging up first.
	buf := make([]byte, 1)
	eof := make(chan error, 1)
	go func() {
		var err error
		for err == nil {
			_, err = resp.Body.Read(buf)
		}
		eof <- err
	}()
	select {
	case <-eof:
		// Stream closed server-side — expected.
	case <-time.After(10 * time.Second):
		t.Fatal("stream did not close after done event")
	}
}
