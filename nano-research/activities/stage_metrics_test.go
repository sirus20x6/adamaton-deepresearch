package activities

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"go.temporal.io/sdk/testsuite"
)

// counterValue reads the current value of the {stage,outcome} cell.
func counterValue(t *testing.T, m *StageMetrics, stage, outcome string) float64 {
	t.Helper()
	c, err := m.StageFailures.GetMetricWithLabelValues(stage, outcome)
	if err != nil {
		t.Fatalf("GetMetricWithLabelValues(%q,%q): %v", stage, outcome, err)
	}
	var out dto.Metric
	if err := c.Write(&out); err != nil {
		t.Fatalf("Write metric: %v", err)
	}
	return out.GetCounter().GetValue()
}

// runRecord executes RecordStageFailure through Temporal's activity
// environment, which supplies the activity context that activity.GetLogger
// needs (a bare call panics with "Not an activity context"). The deps
// struct still owns the StageMetrics pointer, so the counter mutation is
// observable on m after the call.
func runRecord(t *testing.T, d *StageMetricsDeps, in RecordStageFailureInput) error {
	t.Helper()
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestActivityEnvironment()
	env.RegisterActivity(d.RecordStageFailure)
	_, err := env.ExecuteActivity(d.RecordStageFailure, in)
	return err
}

func TestRecordStageFailureIncrements(t *testing.T) {
	m := NewStageMetrics()
	d := &StageMetricsDeps{Metrics: m}

	if err := runRecord(t, d, RecordStageFailureInput{Stage: "CODING", Outcome: StageOutcomeHalt}); err != nil {
		t.Fatalf("RecordStageFailure: %v", err)
	}
	if err := runRecord(t, d, RecordStageFailureInput{Stage: "CODING", Outcome: StageOutcomeHalt}); err != nil {
		t.Fatalf("RecordStageFailure: %v", err)
	}
	if err := runRecord(t, d, RecordStageFailureInput{Stage: "ANALYSIS", Outcome: StageOutcomeSoft}); err != nil {
		t.Fatalf("RecordStageFailure: %v", err)
	}

	if got := counterValue(t, m, "CODING", StageOutcomeHalt); got != 2 {
		t.Errorf("CODING/halt counter = %v, want 2", got)
	}
	if got := counterValue(t, m, "ANALYSIS", StageOutcomeSoft); got != 1 {
		t.Errorf("ANALYSIS/soft counter = %v, want 1", got)
	}
	// A label cell that was never touched stays at zero (and a soft CODING
	// failure is a distinct series from a halt CODING failure).
	if got := counterValue(t, m, "CODING", StageOutcomeSoft); got != 0 {
		t.Errorf("CODING/soft counter = %v, want 0", got)
	}
}

func TestRecordStageFailureDefaultsOutcomeToSoft(t *testing.T) {
	m := NewStageMetrics()
	d := &StageMetricsDeps{Metrics: m}
	if err := runRecord(t, d, RecordStageFailureInput{Stage: "WRITING"}); err != nil {
		t.Fatalf("RecordStageFailure: %v", err)
	}
	if got := counterValue(t, m, "WRITING", StageOutcomeSoft); got != 1 {
		t.Errorf("WRITING/soft counter = %v, want 1 (empty outcome should default to soft)", got)
	}
}

func TestRecordStageFailureValidation(t *testing.T) {
	// These guard clauses return before touching activity.GetLogger, so a
	// bare (non-Temporal) context is fine and lets us assert the error
	// without the activity environment.
	dNil := &StageMetricsDeps{Metrics: nil}
	if err := dNil.RecordStageFailure(context.Background(), RecordStageFailureInput{Stage: "CODING"}); err == nil {
		t.Error("expected error with nil metrics")
	}

	d := &StageMetricsDeps{Metrics: NewStageMetrics()}
	if err := d.RecordStageFailure(context.Background(), RecordStageFailureInput{Stage: ""}); err == nil {
		t.Error("expected error with empty stage")
	}
}

func TestStageMetricsRegister(t *testing.T) {
	m := NewStageMetrics()
	reg := prometheus.NewRegistry()
	// Register must not panic and must succeed on a fresh registry.
	m.Register(reg)
	// A CounterVec exports no metric family until at least one label cell
	// is observed, so touch one before gathering.
	m.StageFailures.WithLabelValues("SETUP", StageOutcomeHalt).Inc()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var found bool
	for _, mf := range mfs {
		if mf.GetName() == "nano_research_stage_failures_total" {
			found = true
		}
	}
	if !found {
		t.Error("nano_research_stage_failures_total not registered")
	}
}
