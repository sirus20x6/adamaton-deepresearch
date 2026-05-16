package activities

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DistillPromoteDeps owns the Phase Q promote step. After a successful
// eval it writes the new evo.models row, retires the old head, and
// hot-loads the LoRA adapter into the running vLLM at VLLMHost:VLLMPort
// via POST /v1/load_lora_adapter. The vLLM must have been started with
// --enable-lora — that's documented as a one-time op (the swap script
// header repeats this).
//
// If the eval delta is below threshold the activity returns Promoted=false
// without touching the registry — the workflow then marks the distill_run
// status='rejected'.
type DistillPromoteDeps struct {
	Pool     *pgxpool.Pool
	VLLMHost string
	VLLMPort string

	// HTTPClient overrides the default http.Client (10s timeout).
	// Optional; production wiring leaves it nil.
	HTTPClient *http.Client
}

// PromoteInput is the activity payload.
type PromoteInput struct {
	DistillRunID  string  `json:"distill_run_id"`
	ParentModelID string  `json:"parent_model_id"`
	NewModelID    string  `json:"new_model_id"`
	AdapterPath   string  `json:"adapter_path"`
	EvalDelta     float64 `json:"eval_delta"`
	EvalOldMean   float64 `json:"eval_old_mean"`
	EvalNewMean   float64 `json:"eval_new_mean"`
	Threshold     float64 `json:"threshold,omitempty"`

	// BaseEndpoint is the vLLM URL the new model row carries (e.g.
	// "http://10.0.4.37:9080/v1"). Optional; defaults to the parent's.
	BaseEndpoint string `json:"base_endpoint,omitempty"`
}

// PromoteOutput is what the activity returns to the workflow.
type PromoteOutput struct {
	Promoted      bool   `json:"promoted"`
	NewModelRowID string `json:"new_model_row_id,omitempty"`
	Reason        string `json:"reason,omitempty"`
}

// Promote evaluates the delta against the threshold and either does
// nothing (Promoted=false) or runs the registry update + LoRA load.
func (d *DistillPromoteDeps) Promote(ctx context.Context, in PromoteInput) (PromoteOutput, error) {
	if d.Pool == nil {
		return PromoteOutput{}, errors.New("DistillPromoteDeps: Pool nil")
	}
	threshold := in.Threshold
	if threshold <= 0 {
		threshold = 0.5
	}
	if in.EvalDelta < threshold {
		return PromoteOutput{
			Promoted: false,
			Reason:   fmt.Sprintf("eval delta %.3f < threshold %.3f", in.EvalDelta, threshold),
		}, nil
	}
	if in.NewModelID == "" || in.ParentModelID == "" || in.AdapterPath == "" {
		return PromoteOutput{}, errors.New("DistillPromoteDeps: NewModelID, ParentModelID, AdapterPath all required to promote")
	}

	// Resolve the new model's base endpoint. If unspecified, fall back
	// to the parent's — most finetunes share the parent's vLLM.
	baseEndpoint := in.BaseEndpoint
	if baseEndpoint == "" {
		if err := d.Pool.QueryRow(ctx,
			`SELECT base_endpoint FROM evo.models WHERE id = $1`, in.ParentModelID,
		).Scan(&baseEndpoint); err != nil {
			return PromoteOutput{}, fmt.Errorf("lookup parent endpoint: %w", err)
		}
	}

	// Metadata payload that pins lineage + adapter path + eval scores.
	meta := map[string]any{
		"parent_model_id":  in.ParentModelID,
		"distill_run_id":   in.DistillRunID,
		"adapter_path":     in.AdapterPath,
		"eval_old_mean":    in.EvalOldMean,
		"eval_new_mean":    in.EvalNewMean,
		"eval_delta":       in.EvalDelta,
		"promoted_at":      time.Now().UTC().Format(time.RFC3339),
	}
	metaJSON, err := json.Marshal(meta)
	if err != nil {
		return PromoteOutput{}, fmt.Errorf("marshal metadata: %w", err)
	}

	// One transaction for the registry edits. The LoRA load is best-
	// effort — if it fails we surface the error but leave the registry
	// rows intact; the operator can retry via the swap script directly.
	tx, err := d.Pool.Begin(ctx)
	if err != nil {
		return PromoteOutput{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO evo.models
		  (id, family, kind, trainable, base_endpoint, parent_model_id, metadata)
		SELECT $1, family, kind, trainable, $2, $3, $4::jsonb
		  FROM evo.models WHERE id = $3`,
		in.NewModelID, baseEndpoint, in.ParentModelID, metaJSON,
	); err != nil {
		return PromoteOutput{}, fmt.Errorf("insert new model row: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE evo.models SET retired_at = NOW() WHERE id = $1 AND retired_at IS NULL`,
		in.ParentModelID,
	); err != nil {
		return PromoteOutput{}, fmt.Errorf("retire parent: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return PromoteOutput{}, fmt.Errorf("commit tx: %w", err)
	}

	// Hot-swap the LoRA into the running vLLM. We POST directly rather
	// than ssh-ing the swap_vllm_lora.sh script because the activity
	// already has the host:port and HTTP is reachable from the worker.
	// The shell script remains the manual op path.
	if d.VLLMHost != "" {
		if err := d.loadLoRA(ctx, in.NewModelID, in.AdapterPath); err != nil {
			return PromoteOutput{
				Promoted:      true,
				NewModelRowID: in.NewModelID,
				Reason:        fmt.Sprintf("registry updated; LoRA load failed: %v", err),
			}, nil
		}
	}

	return PromoteOutput{
		Promoted:      true,
		NewModelRowID: in.NewModelID,
	}, nil
}

// loadLoRA POSTs to vLLM's /v1/load_lora_adapter. Returns a non-nil
// error on non-2xx.
func (d *DistillPromoteDeps) loadLoRA(ctx context.Context, name, path string) error {
	host := d.VLLMHost
	port := d.VLLMPort
	if port == "" {
		port = "9080"
	}
	url := fmt.Sprintf("http://%s:%s/v1/load_lora_adapter", host, port)
	body, err := json.Marshal(map[string]string{"name": name, "path": path})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	hc := d.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("load_lora_adapter request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("load_lora_adapter status %d: %s", resp.StatusCode, string(b))
	}
	return nil
}
