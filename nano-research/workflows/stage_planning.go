package workflows

import "go.temporal.io/sdk/workflow"

func StagePlanningWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	return runStandardStage(ctx, in, stageConfig{
		Stage:        StagePlanning,
		TemplateFile: "planning.tmpl",
		LoadPrior: map[string]string{
			"Ideas": "01_ideation/ideas.md",
		},
		ArtifactName: "plan.md",
		ArtifactKind: "markdown",
		MaxTokens:    2048,
		FailureMode:  "placeholder",
	})
}
