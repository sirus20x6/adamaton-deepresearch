package activities

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"go.temporal.io/sdk/activity"
)

// StageMetrics holds the Prometheus collectors for per-stage workflow
// observability. Mirrors the llmclient.SinkMetrics pattern: NewStageMetrics
// constructs the collectors, the caller registers them once at startup with
// a prometheus.Registerer (so tests can instantiate without touching the
// global registry).
//
// StageFailures is a CounterVec keyed by the pipeline stage name
// (IDEATION, PLANNING, …) and an "outcome" label distinguishing a
// soft-failed stage (the run continued past it) from a hard-failed one
// (a halt-on-fail stage such as SETUP/CODING that aborted the run). This
// lets dashboards alert on "CODING is failing repeatedly" without having
// to parse workflow logs.
type StageMetrics struct {
	StageFailures *prometheus.CounterVec
}

// Outcome label values for StageFailures.
const (
	// StageOutcomeSoft is recorded when a non-halting stage failed but the
	// run carried on (placeholder/continue path).
	StageOutcomeSoft = "soft"
	// StageOutcomeHalt is recorded when a halt-on-fail stage (SETUP/CODING)
	// failed and aborted the whole run.
	StageOutcomeHalt = "halt"
)

// NewStageMetrics constructs the collectors. The caller registers them
// with a prometheus.Registerer (typically the worker's local registry).
func NewStageMetrics() *StageMetrics {
	return &StageMetrics{
		StageFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nano_research_stage_failures_total",
			Help: "Per-stage failure count for the nano-research pipeline, labelled by stage and outcome (soft = run continued, halt = run aborted).",
		}, []string{"stage", "outcome"}),
	}
}

// Register registers every collector on r. Call once at worker startup;
// re-registration on the same registry panics by design.
func (m *StageMetrics) Register(r prometheus.Registerer) {
	r.MustRegister(m.StageFailures)
}

// StageMetricsDeps bundles the dependencies for the RecordStageFailure
// activity. Side effects (incrementing a process-global Prometheus
// counter) belong in an activity, not the deterministic workflow body —
// a counter bumped inside the workflow would re-increment on every replay.
type StageMetricsDeps struct {
	Metrics *StageMetrics
}

// RecordStageFailureInput is the Temporal-side payload.
type RecordStageFailureInput struct {
	Stage   string
	Outcome string // StageOutcomeSoft | StageOutcomeHalt
}

// RecordStageFailure increments the per-stage failure counter. It is
// invoked fire-and-forget by ResearchWorkflow when a stage child fails,
// so it must never change the run's control flow: a nil Metrics or an
// empty stage is reported as an error for the Temporal retry policy to
// observe, but the workflow ignores the result.
func (d *StageMetricsDeps) RecordStageFailure(ctx context.Context, in RecordStageFailureInput) error {
	if d.Metrics == nil || d.Metrics.StageFailures == nil {
		return fmt.Errorf("RecordStageFailure: nil metrics")
	}
	if in.Stage == "" {
		return fmt.Errorf("RecordStageFailure: empty stage")
	}
	outcome := in.Outcome
	if outcome == "" {
		outcome = StageOutcomeSoft
	}
	d.Metrics.StageFailures.WithLabelValues(in.Stage, outcome).Inc()
	activity.GetLogger(ctx).Info("recorded stage failure",
		"stage", in.Stage, "outcome", outcome)
	return nil
}
