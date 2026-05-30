package activities

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/store"
)

type PersistDeps struct {
	Pool *pgxpool.Pool
}

type PersistArtifactInput struct {
	RunID     uuid.UUID
	Stage     string
	Kind      string
	Name      string
	Workspace string
	Body      string
	TraceID   *uuid.UUID
}

type PersistArtifactOutput struct {
	ArtifactID   uuid.UUID
	RelativePath string
	Bytes        int64
}

// PersistArtifact writes Body to {workspace}/{stage_dir}/{name} and
// inserts a row in evo.research_artifacts. The stage directory naming
// is the canonical "NN_lowercase" form per the workspace layout in the
// plan (01_ideation/, 02_planning/, ...).
func (d *PersistDeps) PersistArtifact(ctx context.Context, in PersistArtifactInput) (PersistArtifactOutput, error) {
	if in.Workspace == "" {
		return PersistArtifactOutput{}, errors.New("PersistArtifact: Workspace required")
	}
	log := activity.GetLogger(ctx)
	subdir := stageDir(in.Stage)
	full := filepath.Join(in.Workspace, subdir, in.Name)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		log.Error("PersistArtifact: mkdir failed",
			"run_id", in.RunID,
			"stage", in.Stage,
			"path", filepath.Dir(full),
			"error", err.Error(),
		)
		return PersistArtifactOutput{}, fmt.Errorf("mkdir %s: %w", filepath.Dir(full), err)
	}
	if err := os.WriteFile(full, []byte(in.Body), 0o644); err != nil {
		log.Error("PersistArtifact: write failed",
			"run_id", in.RunID,
			"stage", in.Stage,
			"path", full,
			"error", err.Error(),
		)
		return PersistArtifactOutput{}, fmt.Errorf("write %s: %w", full, err)
	}
	rel := filepath.Join(subdir, in.Name)
	id, err := store.InsertArtifact(ctx, d.Pool, store.Artifact{
		RunID:   in.RunID,
		Stage:   in.Stage,
		Kind:    in.Kind,
		Name:    in.Name,
		Path:    rel,
		Bytes:   int64(len(in.Body)),
		TraceID: in.TraceID,
	})
	if err != nil {
		log.Error("PersistArtifact: DB insert failed",
			"run_id", in.RunID,
			"stage", in.Stage,
			"name", in.Name,
			"kind", in.Kind,
			"error", err.Error(),
		)
		return PersistArtifactOutput{}, fmt.Errorf("insert artifact: %w", err)
	}
	return PersistArtifactOutput{ArtifactID: id, RelativePath: rel, Bytes: int64(len(in.Body))}, nil
}

// stageDir maps a stage constant to its workspace subdir name.
func stageDir(stage string) string {
	switch stage {
	case "IDEATION":
		return "01_ideation"
	case "PLANNING":
		return "02_planning"
	case "DEEP_SEARCH":
		return "02b_deepsearch"
	case "SETUP":
		return "03_setup"
	case "CODING":
		return "04_coding"
	case "EXECUTION":
		return "05_execution"
	case "ANALYSIS":
		return "06_analysis"
	case "FIGURE_GEN":
		return "07_figures"
	case "WRITING":
		return "08_writing"
	case "REVIEW":
		return "09_review"
	case "REFINE":
		return "10_refine"
	default:
		return "_misc"
	}
}
