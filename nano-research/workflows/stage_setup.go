package workflows

import "go.temporal.io/sdk/workflow"

func StageSetupWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	return runStandardStage(ctx, in, stageConfig{
		Stage:        StageSetup,
		TemplateFile: "setup.tmpl",
		LoadPrior: map[string]string{
			"Plan":        "02_planning/plan.md",
			"Experiments": "02_planning/plan.md", // experiments.json is fenced inside plan.md; same source
		},
		ArtifactName: "setup.md",
		ArtifactKind: "markdown",
		MaxTokens:    2048,
		FailureMode:  "halt",
	})
}
