package workflows

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// StageWritingWorkflow does two things:
//  1. Calls the LLM with writing.tmpl to produce 6 fenced LaTeX sections
//     (abstract, intro, method, results, discussion, conclusion).
//  2. Calls AssemblePaper to wrap them in main.tmpl, drop a refs.bib,
//     symlink figures/, and (if tectonic available) compile paper.pdf.
func StageWritingWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	// Step 1: run the standard stage to land 08_writing/writing.md.
	out, err := runStandardStage(ctx, in, stageConfig{
		Stage:        StageWriting,
		TemplateFile: "writing.tmpl",
		LoadPrior: map[string]string{
			"Ideas":    "01_ideation/ideas.md",
			"Plan":     "02_planning/plan.md",
			"Analysis": "06_analysis/analysis.md",
			"Figures":  "07_figures/manifest.json",
		},
		ArtifactName: "writing.md",
		ArtifactKind: "markdown",
		MaxTokens:    4096,
		FailureMode:  "placeholder",
	})
	if err != nil {
		return out, err
	}

	// Step 2: assemble paper.tex + refs.bib + (optional) paper.pdf.
	// LoadFile + AssemblePaper are deterministic — modest retries are fine
	// (vLLM bounces don't apply to either; tectonic failure is captured
	// in AssemblePaperOutput.Note rather than via activity retry).
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	var writingBody activities.LoadFileOutput
	if err := workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
		Workspace: in.Workspace, RelPath: "08_writing/writing.md",
	}).Get(ctx, &writingBody); err != nil {
		return out, nil
	}
	var analysisBody activities.LoadFileOutput
	_ = workflow.ExecuteActivity(ctx, ActLoadFile, activities.LoadFileInput{
		Workspace: in.Workspace, RelPath: "06_analysis/analysis.md",
	}).Get(ctx, &analysisBody)

	var assembled activities.AssemblePaperOutput
	if err := workflow.ExecuteActivity(ctx, ActAssemblePaper, activities.AssemblePaperInput{
		RunID:        in.RunID,
		Workspace:    in.Workspace,
		Topic:        in.Topic,
		WritingBody:  writingBody.Body,
		AnalysisBody: analysisBody.Body,
	}).Get(ctx, &assembled); err != nil {
		return out, nil
	}
	if assembled.TexPath != "" {
		out.Artifacts = append(out.Artifacts, StageArtifactRef{
			Stage: StageWriting, Kind: "tex", Name: "paper.tex", Path: assembled.TexPath,
		})
	}
	if assembled.PDFPath != "" {
		out.Artifacts = append(out.Artifacts, StageArtifactRef{
			Stage: StageWriting, Kind: "pdf", Name: "paper.pdf", Path: assembled.PDFPath,
		})
	}
	if assembled.Note != "" {
		out.Notes = assembled.Note
	}
	return out, nil
}
