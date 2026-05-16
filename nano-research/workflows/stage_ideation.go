package workflows

import "go.temporal.io/sdk/workflow"

func StageIdeationWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	return runStandardStage(ctx, in, stageConfig{
		Stage:        StageIdeation,
		TemplateFile: "ideation.tmpl",
		LoadPrior:    nil, // first stage; no prior artifacts
		ArtifactName: "ideas.md",
		ArtifactKind: "markdown",
		MaxTokens:    2048,
		FailureMode:  "placeholder",
	})
}
