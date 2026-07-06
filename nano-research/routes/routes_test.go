package routes

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"
)

// deadPool returns a lazily-connected pgxpool whose every connection
// attempt fails fast (nothing listens on 127.0.0.1:1). Handlers backed
// by it exercise their DB-error paths without a database.
func deadPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig("postgres://u:p@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewWithConfig: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func quietLogger() *logrus.Logger {
	l := logrus.New()
	l.SetLevel(logrus.PanicLevel)
	return l
}

func TestIsValidUTF8NoBOM(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want bool
	}{
		{"plain ascii", "hello", true},
		{"empty", "", true},
		{"multibyte", "héllo wörld — ✓", true},
		{"null byte", "a\x00b", false},
		{"bom", "\uFEFFtopic", false},
		{"bom mid-string", "top\uFEFFic", false},
		{"invalid utf8", string([]byte{0xff, 0xfe, 0x41}), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isValidUTF8NoBOM(tt.in); got != tt.want {
				t.Errorf("isValidUTF8NoBOM(%q) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

func TestHealthz_DegradedWhenDBUnreachable(t *testing.T) {
	r := mux.NewRouter()
	RegisterHealth(r, deadPool(t), quietLogger())

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	var body struct {
		Status  string `json:"status"`
		Service string `json:"service"`
		DB      bool   `json:"db"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if body.Status != "degraded" || body.DB || body.Service != "nano-research" {
		t.Errorf("body = %+v, want degraded/false/nano-research", body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
}

func TestCreateRun_Validation(t *testing.T) {
	r := mux.NewRouter()
	RegisterRuns(r, RunsConfig{
		Pool:          deadPool(t),
		WorkspaceRoot: t.TempDir(),
		Logger:        quietLogger(),
	})

	long := strings.Repeat("x", 2049)
	longProfile := strings.Repeat("p", 129)

	tests := []struct {
		name     string
		body     string
		wantCode int
		wantErr  string
	}{
		{"invalid json", "{not json", http.StatusBadRequest, "invalid json"},
		{"missing topic", `{}`, http.StatusBadRequest, "topic required"},
		{"empty topic", `{"topic":""}`, http.StatusBadRequest, "topic required"},
		{"topic too long", `{"topic":"` + long + `"}`, http.StatusBadRequest, "topic too long"},
		{"topic with null byte", `{"topic":"a\u0000b"}`, http.StatusBadRequest, "invalid characters"},
		{"topic with bom", `{"topic":"\u` + `FEFFhi"}`, http.StatusBadRequest, "invalid characters"},
		{"profile too long", `{"topic":"ok","profile":"` + longProfile + `"}`, http.StatusBadRequest, "profile too long"},
		{"profile with bom", `{"topic":"ok","profile":"\u` + `FEFFx"}`, http.StatusBadRequest, "invalid characters"},
		// Valid input but the DB is unreachable → the handler must fail
		// with a 500 from CreateRunWithID, not panic on the nil Temporal
		// client (the workflow start comes after the insert).
		{"db down after validation", `{"topic":"ok"}`, http.StatusInternalServerError, "create run"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/nano/runs", strings.NewReader(tt.body))
			r.ServeHTTP(rec, req)
			if rec.Code != tt.wantCode {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantCode, rec.Body.String())
			}
			var e struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
				t.Fatalf("unmarshal error body: %v", err)
			}
			if !strings.Contains(e.Error, tt.wantErr) {
				t.Errorf("error = %q, want substring %q", e.Error, tt.wantErr)
			}
		})
	}
}

func TestGetRun_InvalidID(t *testing.T) {
	r := mux.NewRouter()
	RegisterRuns(r, RunsConfig{Pool: deadPool(t), WorkspaceRoot: t.TempDir(), Logger: quietLogger()})

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/nano/runs/not-a-uuid", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "invalid run id") {
		t.Errorf("body = %s", rec.Body.String())
	}
}

func TestListRuns_DBDown(t *testing.T) {
	r := mux.NewRouter()
	RegisterRuns(r, RunsConfig{Pool: deadPool(t), WorkspaceRoot: t.TempDir(), Logger: quietLogger()})

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/nano/runs", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
}

func TestCorrect_Validation(t *testing.T) {
	r := mux.NewRouter()
	RegisterCorrect(r, deadPool(t), quietLogger())

	runID := "0b7f31d6-9d1a-4f6e-9a90-1b2c3d4e5f60"
	longNote := strings.Repeat("n", 32769)

	tests := []struct {
		name     string
		url      string
		body     string
		wantCode int
		wantErr  string
	}{
		{"invalid run id", "/v1/nano/runs/xyz/stages/WRITING/correct", `{"note":"n"}`, http.StatusBadRequest, "invalid run id"},
		{"stage too long", "/v1/nano/runs/" + runID + "/stages/" + strings.Repeat("s", 65) + "/correct", `{"note":"n"}`, http.StatusBadRequest, "stage too long"},
		{"invalid json", "/v1/nano/runs/" + runID + "/stages/WRITING/correct", "{", http.StatusBadRequest, "invalid json"},
		{"note required", "/v1/nano/runs/" + runID + "/stages/WRITING/correct", `{}`, http.StatusBadRequest, "note required"},
		{"note too long", "/v1/nano/runs/" + runID + "/stages/WRITING/correct", `{"note":"` + longNote + `"}`, http.StatusBadRequest, "note too long"},
		{"bad previous trace id", "/v1/nano/runs/" + runID + "/stages/WRITING/correct", `{"note":"n","previous_trace_id":"nope"}`, http.StatusBadRequest, "invalid previous_trace_id"},
		{"db down after validation", "/v1/nano/runs/" + runID + "/stages/WRITING/correct", `{"note":"n"}`, http.StatusNotFound, "run not found"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, tt.url, strings.NewReader(tt.body))
			r.ServeHTTP(rec, req)
			if rec.Code != tt.wantCode {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tt.wantCode, rec.Body.String())
			}
			if !strings.Contains(rec.Body.String(), tt.wantErr) {
				t.Errorf("body = %s, want substring %q", rec.Body.String(), tt.wantErr)
			}
		})
	}
}

func TestArtifactsAndTraces_InvalidID(t *testing.T) {
	r := mux.NewRouter()
	pool := deadPool(t)
	RegisterArtifacts(r, pool, t.TempDir(), quietLogger())
	RegisterTraces(r, pool, quietLogger())

	for _, path := range []string{
		"/v1/nano/runs/bogus/artifacts",
		"/v1/nano/runs/bogus/traces",
	} {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", path, rec.Code)
		}
	}
}

// --- SSE stream tests -------------------------------------------------

func TestEvents_InvalidRunID(t *testing.T) {
	r := mux.NewRouter()
	RegisterEvents(r, deadPool(t), quietLogger())

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/nano/runs/not-a-uuid/events", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
}

// noFlushWriter hides the Flusher interface of the wrapped recorder so
// the handler's streaming-unsupported branch triggers.
type noFlushWriter struct{ http.ResponseWriter }

func TestEvents_StreamingUnsupported(t *testing.T) {
	r := mux.NewRouter()
	RegisterEvents(r, deadPool(t), quietLogger())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/nano/runs/0b7f31d6-9d1a-4f6e-9a90-1b2c3d4e5f60/events", nil)
	r.ServeHTTP(noFlushWriter{rec}, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "streaming unsupported") {
		t.Errorf("body = %s", rec.Body.String())
	}
}

// TestEvents_HelloIsFlushedImmediately drives the SSE endpoint over a
// real HTTP connection (httptest.Server) and asserts the handler flushes
// the initial "hello" event immediately — before any DB poll or LISTEN
// round-trip succeeds (the pool here is unreachable, so if the hello
// were buffered rather than flushed the read below would block until
// the test timeout).
func TestEvents_HelloIsFlushedImmediately(t *testing.T) {
	r := mux.NewRouter()
	RegisterEvents(r, deadPool(t), quietLogger())
	srv := httptest.NewServer(r)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	runID := "0b7f31d6-9d1a-4f6e-9a90-1b2c3d4e5f60"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/nano/runs/"+runID+"/events", nil)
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
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}
	if cc := resp.Header.Get("Cache-Control"); cc != "no-cache" {
		t.Errorf("Cache-Control = %q, want no-cache", cc)
	}

	// Read exactly the first SSE frame. This returns only if the
	// handler Flush()ed after writing — the connection stays open (no
	// EOF), so a buffered write would never reach the client.
	frame := readSSEFrame(t, resp.Body)
	if frame.event != "hello" {
		t.Fatalf("first event = %q, want hello", frame.event)
	}
	var hello struct {
		RunID string `json:"run_id"`
	}
	if err := json.Unmarshal([]byte(frame.data), &hello); err != nil {
		t.Fatalf("hello data %q: %v", frame.data, err)
	}
	if hello.RunID != runID {
		t.Errorf("hello run_id = %q, want %q", hello.RunID, runID)
	}
	// Cancel the request; the handler's ctx unwinds and the stream ends.
	cancel()
}

type sseFrame struct {
	event string
	data  string
}

// readSSEFrame reads one "event:.../data:..." frame terminated by a
// blank line, byte-by-byte so it never over-reads past the frame.
func readSSEFrame(t *testing.T, r interface{ Read([]byte) (int, error) }) sseFrame {
	t.Helper()
	var buf []byte
	b := make([]byte, 1)
	for {
		n, err := r.Read(b)
		if err != nil {
			t.Fatalf("read SSE stream: %v (got %q so far)", err, buf)
		}
		if n == 0 {
			continue
		}
		buf = append(buf, b[0])
		if len(buf) >= 2 && buf[len(buf)-1] == '\n' && buf[len(buf)-2] == '\n' {
			break
		}
	}
	var f sseFrame
	for _, line := range strings.Split(strings.TrimSpace(string(buf)), "\n") {
		switch {
		case strings.HasPrefix(line, "event: "):
			f.event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			f.data = strings.TrimPrefix(line, "data: ")
		}
	}
	return f
}
