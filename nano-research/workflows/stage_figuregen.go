package workflows

import (
	"os"
	"path/filepath"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// StageFigureGenWorkflow extracts the FigureSpec JSON block out of
// analysis.md and runs gnuplot for each spec. Deterministic — no LLM.
func StageFigureGenWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    2,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	var loadOut activities.LoadFileOutput
	if err := workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
		Workspace: in.Workspace,
		RelPath:   "06_analysis/analysis.md",
	}).Get(ctx, &loadOut); err != nil {
		// No analysis to extract figures from — soft skip.
		return StageOutput{Skipped: true, Notes: "no analysis.md found"}, nil
	}

	var out activities.RenderFiguresOutput
	if err := workflow.ExecuteActivity(ctx, ActRenderFigures, activities.RenderFiguresInput{
		RunID:        in.RunID,
		Workspace:    in.Workspace,
		AnalysisBody: loadOut.Body,
	}).Get(ctx, &out); err != nil {
		return StageOutput{Skipped: true, Notes: "render failed: " + err.Error()}, nil
	}
	refs := []StageArtifactRef{}
	for _, id := range out.Rendered {
		refs = append(refs, StageArtifactRef{
			Stage: StageFigureGen, Kind: "pdf", Name: id + ".pdf",
			Path: filepath.Join("07_figures", id+".pdf"),
		})
	}
	_ = os.Stat // placeholder to keep os import in case future code needs it
	return StageOutput{Artifacts: refs}, nil
}
