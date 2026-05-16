package activities

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EventDeps bundles the dependencies for the EmitEvent activity.
//
// EmitEvent is the workflow-side half of the Phase P NOTIFY/LISTEN push
// pipeline. Workflows call it at significant transitions (run.started,
// stage.started, stage.finished, run.completed); routes/events.go's SSE
// handler subscribes to the matching channel via LISTEN and forwards each
// notification to the SPA as a named event.
//
// Channel naming is `nano_events_<run_id_no_dashes>`. Postgres identifier
// rules forbid hyphens in channel names; dropping the dashes gives us a
// safe 38-char identifier that's deterministic from the run id (no
// separate lookup table needed).
type EventDeps struct {
	Pool *pgxpool.Pool
}

// EmitEventInput is the Temporal-side payload. Keep Payload small —
// Postgres pg_notify caps total payload at 8000 bytes. The SPA can refetch
// the full run/artifact rows on demand; events are state-transition
// markers, not data carriers.
type EmitEventInput struct {
	RunID     uuid.UUID
	EventType string
	Payload   map[string]any
}

// notifyEnvelope is the JSON written into NOTIFY payload. The SPA-bound
// SSE event uses EventType as the SSE event name, so the envelope's
// `type` field is redundant on the wire but kept here so the LISTEN
// consumer doesn't need an out-of-band hint.
type notifyEnvelope struct {
	Type    string         `json:"type"`
	Payload map[string]any `json:"payload,omitempty"`
	TS      string         `json:"ts"`
}

// ChannelFor returns the Postgres LISTEN/NOTIFY channel name for a given
// run id. Mirrors the SQL helper evo.nano_event_channel(UUID). Exported
// so routes/events.go uses the same derivation.
func ChannelFor(runID uuid.UUID) string {
	return "nano_events_" + strings.ReplaceAll(runID.String(), "-", "")
}

// EmitEvent publishes a single named event on the run's NOTIFY channel.
// It's intentionally fire-and-forget from the SPA's perspective: if the
// notification is dropped (no LISTEN-er attached, payload too large), the
// run still proceeds normally and the SPA falls back to its polling
// queries. Errors here log and propagate so the Temporal retry policy
// can decide (DB outage = retry; oversize payload = workflow-author bug
// that should surface).
func (d *EventDeps) EmitEvent(ctx context.Context, in EmitEventInput) error {
	if d.Pool == nil {
		return fmt.Errorf("EmitEvent: nil pool")
	}
	if in.EventType == "" {
		return fmt.Errorf("EmitEvent: EventType required")
	}
	env := notifyEnvelope{
		Type:    in.EventType,
		Payload: in.Payload,
		TS:      time.Now().UTC().Format(time.RFC3339Nano),
	}
	body, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal envelope: %w", err)
	}
	// pg_notify(channel, payload) is the parameterised form — using
	// `NOTIFY <channel>, <literal>` would require quoting and identifier
	// escaping ourselves. pg_notify takes both as text, so the channel
	// name passes through cleanly.
	channel := ChannelFor(in.RunID)
	if _, err := d.Pool.Exec(ctx, `SELECT pg_notify($1, $2)`, channel, string(body)); err != nil {
		return fmt.Errorf("pg_notify %s: %w", channel, err)
	}
	return nil
}
