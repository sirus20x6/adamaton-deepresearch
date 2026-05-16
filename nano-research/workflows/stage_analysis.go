package workflows

import "go.temporal.io/sdk/workflow"

func StageAnalysisWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	return runStandardStage(ctx, in, stageConfig{
		Stage:        StageAnalysis,
		TemplateFile: "analysis.tmpl",
		LoadPrior: map[string]string{
			"Plan":    "02_planning/plan.md",
			"Metrics": "05_execution/metrics.json",
		},
		ArtifactName: "analysis.md",
		ArtifactKind: "markdown",
		MaxTokens:    3072,
		FailureMode:  "placeholder",
	})
}
