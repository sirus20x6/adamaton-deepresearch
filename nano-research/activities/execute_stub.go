package activities

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/google/uuid"
)

// ExecuteDeps owns the EXECUTION stage activities. The v1 ship stubs
// execution by writing a synthetic metrics.json so the rest of the
// pipeline (ANALYSIS → FIGURE_GEN → WRITING → REVIEW) can run end-to-
// end on a Pi without a GPU. Real Blackwell ssh+rsync dispatch lands in
// the Phase D.1 follow-up; the wire shape on disk
// (metrics.json + logs/*.jsonl) matches what real execution will emit.
type ExecuteDeps struct{}

type ExecuteStubInput struct {
	RunID     uuid.UUID
	Workspace string
}

type ExecuteStubOutput struct {
	MetricsPath string
}

// ExecuteStub writes a deterministic synthetic experiment result.
// The shape mirrors what a real PyTorch script would emit. Used until
// DispatchToBlackwellActivity lands.
func (d *ExecuteDeps) ExecuteStub(ctx context.Context, in ExecuteStubInput) (ExecuteStubOutput, error) {
	dir := filepath.Join(in.Workspace, "05_execution")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return ExecuteStubOutput{}, err
	}
	metrics := map[string]any{
		"exp_001": map[string]any{
			"variant_a": map[string]any{
				"epoch_test_acc":   []float64{0.901, 0.943, 0.961, 0.972, 0.980},
				"epoch_train_loss": []float64{0.412, 0.211, 0.140, 0.103, 0.082},
				"final_test_acc":   0.980,
			},
			"variant_b": map[string]any{
				"epoch_test_acc":   []float64{0.914, 0.951, 0.971, 0.979, 0.984},
				"epoch_train_loss": []float64{0.398, 0.193, 0.124, 0.091, 0.073},
				"final_test_acc":   0.984,
			},
		},
		"_stub": true,
	}
	path := filepath.Join(dir, "metrics.json")
	body, _ := json.MarshalIndent(metrics, "", "  ")
	if err := os.WriteFile(path, body, 0o644); err != nil {
		return ExecuteStubOutput{}, err
	}
	logsDir := filepath.Join(dir, "logs")
	_ = os.MkdirAll(logsDir, 0o755)
	_ = os.WriteFile(filepath.Join(logsDir, "exp_001.jsonl"),
		[]byte(`{"step":1,"loss":0.412,"metric_name":"test_acc","metric_value":0.901}
{"step":2,"loss":0.211,"metric_name":"test_acc","metric_value":0.943}
`), 0o644)
	return ExecuteStubOutput{MetricsPath: "05_execution/metrics.json"}, nil
}
