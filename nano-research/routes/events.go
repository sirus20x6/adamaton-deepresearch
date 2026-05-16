package routes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sirupsen/logrus"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// RegisterEvents wires GET /v1/nano/runs/{id}/events as a Server-Sent
// Events stream.
//
// Phase P: the stream is push-driven by Postgres LISTEN/NOTIFY. The
// nano-research worker emits NOTIFY on `nano_events_<run_id_no_dashes>`
// at run.started / stage.started / stage.finished / run.completed; this
// handler holds a dedicated pool connection in LISTEN mode and forwards
// each notification as a named SSE event with the embedded JSON payload.
//
// Backwards compat: a goroutine still polls run status + artifact count
// once per second and emits the old "change" event if no LISTEN
// notification has been observed in the last 60 seconds. That guards
// against pre-migration DBs (no nano_event_channel function) and against
// missed notifications (e.g. brief Postgres restart between Acquire and
// the first LISTEN). When events flow, the polling fallback stays
// quiet — its emit gate only fires if no notification has been seen
// recently.
//
// Auto-terminate: the handler returns when a `run.completed`
// notification arrives, or when the polled status reaches a terminal
// state, whichever happens first.
func RegisterEvents(r *mux.Router, pool *pgxpool.Pool, logger *logrus.Logger) {
	r.HandleFunc("/v1/nano/runs/{id}/events", func(w http.ResponseWriter, req *http.Request) {
		id, err := uuid.Parse(mux.Vars(req)["id"])
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid run id")
			return
		}
		flusher, ok := w.(http.Flusher)
		if !ok {
			writeErr(w, http.StatusInternalServerError, "streaming unsupported")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)

		ctx, cancel := context.WithTimeout(req.Context(), 30*time.Minute)
		defer cancel()

		// SSE write helper. SSE is single-writer per connection by
		// design; the stream() goroutine sends only through this
		// channel so the HTTP response is touched from one goroutine.
		type sseMsg struct {
			Event string
			Data  string
		}
		out := make(chan sseMsg, 32)
		send := func(event, data string) {
			select {
			case out <- sseMsg{event, data}:
			case <-ctx.Done():
			}
		}
		send("hello", `{"run_id":"`+id.String()+`"}`)

		// Notification consumer: a dedicated pool connection in
		// LISTEN mode. pgxpool conns are short-lived (returned to the
		// pool on Release); we hold ours for the lifetime of the SSE
		// stream so the LISTEN registration persists.
		channel := activities.ChannelFor(id)
		notifyCh := make(chan string, 32)
		listenErrCh := make(chan error, 1)
		go func() {
			conn, err := pool.Acquire(ctx)
			if err != nil {
				listenErrCh <- fmt.Errorf("acquire: %w", err)
				return
			}
			defer conn.Release()
			// LISTEN takes an unquoted identifier. Channel name is
			// constructed from a UUID with dashes stripped, so it's
			// safe ([a-z0-9]+) — no SQL injection surface.
			if _, err := conn.Exec(ctx, fmt.Sprintf("LISTEN %s", channel)); err != nil {
				// If the migration hasn't been applied or the channel
				// name is rejected, we still want the poll fallback to
				// run; log + signal completion without killing the
				// stream.
				logger.WithError(err).WithField("channel", channel).
					Warn("LISTEN failed; falling back to poll-only")
				listenErrCh <- err
				return
			}
			pgxConn := conn.Conn()
			for {
				n, err := pgxConn.WaitForNotification(ctx)
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						return
					}
					listenErrCh <- err
					return
				}
				if n == nil {
					continue
				}
				select {
				case notifyCh <- n.Payload:
				case <-ctx.Done():
					return
				}
			}
		}()

		// Fallback poller. Runs in its own goroutine; main loop reads
		// the poll channel and only emits a "change" event when no
		// LISTEN notification has been observed in the last 60s
		// (gateUntil tracks the wall-clock cutoff).
		type pollResult struct {
			status        string
			artifactCount int
			err           error
		}
		pollCh := make(chan pollResult, 4)
		go func() {
			ticker := time.NewTicker(1 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					status, count, err := pollRun(ctx, pool, id)
					select {
					case pollCh <- pollResult{status, count, err}:
					case <-ctx.Done():
						return
					}
				}
			}
		}()

		heartbeat := time.NewTicker(30 * time.Second)
		defer heartbeat.Stop()

		lastNotify := time.Now()
		fallbackAfter := 60 * time.Second
		lastStatus := ""
		lastArtifacts := -1
		runCompleted := false

		// Main loop. Writes happen here so the HTTP response is
		// single-threaded.
		writeLoop := func() {
			for {
				select {
				case <-ctx.Done():
					return
				case msg := <-out:
					fmt.Fprintf(w, "event: %s\ndata: %s\n\n", msg.Event, msg.Data)
					flusher.Flush()
					if runCompleted && msg.Event == "done" {
						return
					}
				}
			}
		}
		// Run the write loop in a goroutine so we can multiplex the
		// notify/poll/heartbeat sources on the main goroutine. The
		// write loop returns on ctx cancel.
		writerDone := make(chan struct{})
		go func() {
			writeLoop()
			close(writerDone)
		}()

		for {
			select {
			case <-ctx.Done():
				<-writerDone
				return
			case <-writerDone:
				return
			case <-heartbeat.C:
				send("heartbeat", `{"at":"`+time.Now().UTC().Format(time.RFC3339)+`"}`)
			case payload := <-notifyCh:
				lastNotify = time.Now()
				// Re-encode-on-the-wire? The notify payload is already
				// JSON; we forward it as-is. Decode just enough to
				// extract the event type for SSE event-name routing.
				var env struct {
					Type string `json:"type"`
				}
				if err := json.Unmarshal([]byte(payload), &env); err != nil || env.Type == "" {
					// Malformed envelope: forward under a generic name
					// rather than dropping; the SPA's fallback handler
					// will at least see it.
					send("change", payload)
					continue
				}
				send(env.Type, payload)
				if env.Type == "run.completed" {
					runCompleted = true
					send("done", payload)
					// Drain to let the writer finish flushing the
					// terminal events; ctx cancellation closes the
					// LISTEN goroutine and the poll goroutine.
					cancel()
				}
			case err := <-listenErrCh:
				// LISTEN goroutine exited. If it was a real error,
				// drop into pure-poll mode by lowering the gate so
				// poll events emit immediately. If ctx is done, exit.
				if err != nil && !errors.Is(err, context.Canceled) {
					logger.WithError(err).Debug("LISTEN goroutine exited; relying on poll fallback")
					lastNotify = time.Time{}
				}
			case p := <-pollCh:
				if p.err != nil {
					if strings.Contains(p.err.Error(), "no rows") {
						// Run row missing: ephemeral right after
						// CreateRunRecord; keep waiting.
						continue
					}
					logger.WithError(p.err).Debug("events poll failed")
					continue
				}
				gateExpired := time.Since(lastNotify) > fallbackAfter
				// Even when LISTEN is healthy, we want to terminate on
				// poll-observed terminal status — that catches
				// out-of-band status changes (admin SQL update,
				// manual cancel) the workflow didn't notify on.
				if p.status == "completed" || p.status == "failed" || p.status == "cancelled" {
					if !runCompleted {
						runCompleted = true
						send("done", fmt.Sprintf(`{"status":"%s"}`, p.status))
						cancel()
					}
					continue
				}
				if !gateExpired {
					// LISTEN is healthy; suppress redundant change
					// events. Update tracking state so a later
					// fallback emit reports the correct delta.
					lastStatus = p.status
					lastArtifacts = p.artifactCount
					continue
				}
				if p.status != lastStatus || p.artifactCount != lastArtifacts {
					send("change", fmt.Sprintf(`{"status":"%s","artifacts":%d,"at":"%s"}`,
						p.status, p.artifactCount, time.Now().UTC().Format(time.RFC3339)))
					lastStatus = p.status
					lastArtifacts = p.artifactCount
				}
			}
		}
	}).Methods(http.MethodGet)
}

func pollRun(ctx context.Context, pool *pgxpool.Pool, runID uuid.UUID) (string, int, error) {
	var status string
	var count int
	err := pool.QueryRow(ctx, `SELECT status FROM evo.research_runs WHERE id = $1`, runID).Scan(&status)
	if err != nil {
		return "", 0, err
	}
	err = pool.QueryRow(ctx, `SELECT COUNT(*) FROM evo.research_artifacts WHERE run_id = $1`, runID).Scan(&count)
	if err != nil {
		return "", 0, err
	}
	return status, count, nil
}
