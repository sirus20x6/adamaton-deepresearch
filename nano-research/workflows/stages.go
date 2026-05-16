package workflows

import (
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamomaton-deepresearch/nano-research/activities"
)

// stageConfig is what runStandardStage needs to know: which template
// to render, what prior-stage artifacts to load, what to call the
// produced artifact, and the LLM tuning. Hard stages (CODING,
// EXECUTION) override the FailureMode default of "placeholder" with
// "halt".
type stageConfig struct {
	Stage          string
	TemplateFile   string
	LoadPrior      map[string]string // field → workspace-relative path
	ArtifactName   string            // e.g. "ideas.md"
	ArtifactKind   string            // markdown | code | json | tex
	MaxTokens      int
	Temperature    *float64
	FailureMode    string // "placeholder" (default) | "halt" | "retry"
}

// runStandardStage is the body every stage uses. It compiles a skill
// context, queries memory, renders the prompt, calls the LLM, and
// persists the response as the named artifact. Returns the artifact
// ref + trace id so the parent workflow can chain forward.
//
// Retry policy is intentionally aggressive: vLLM bounces (model swaps,
// OOM recovery, GPU reset) are common and we treat them as transient.
// MaximumAttempts=0 means "retry forever" up to the workflow execution
// timeout (set by the parent ResearchWorkflow's ChildWorkflowOptions).
// Non-retryable errors (HTTP 4xx from the LLM — bad request, model not
// found) short-circuit via NonRetryableErrorTypes so a misconfigured
// model id doesn't sit retrying for hours.
func runStandardStage(ctx workflow.Context, in StageInput, cfg stageConfig) (StageOutput, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    2 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    60 * time.Second,
			MaximumAttempts:    0, // unlimited; workflow execution timeout is the real bound
			// 4xx LLM responses are user errors (bad model id, malformed
			// prompt). Match by error string fragment via the wrapped
			// error's Type — see clientErrorIsRetryable.
			NonRetryableErrorTypes: []string{"BadRequestError", "NotFoundError", "AuthError"},
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)
	logger := workflow.GetLogger(ctx)

	// 1. SkillRAE context — query string is the stage prompt's first
	// line plus the topic so the retriever finds relevant procedural
	// skills. Soft failure: empty context if skills-rae is down.
	skillQuery := cfg.Stage + ": " + in.Topic
	var skillOut activities.CompileSkillContextOutput
	if err := workflow.ExecuteActivity(ctx, ActCompileSkillContext, activities.CompileSkillContextInput{
		Query:        skillQuery,
		TaskID:       in.RunID.String(),
		TopK:         5,
		BudgetTokens: 1500,
	}).Get(ctx, &skillOut); err != nil {
		logger.Warn("skill context failed; continuing without injection", "stage", cfg.Stage, "err", err)
	}

	// 2. Memory snippets keyed by per-run domain.
	var memOut activities.QueryMemoryOutput
	if err := workflow.ExecuteActivity(ctx, ActQueryMemory, activities.QueryMemoryInput{
		Domain: "research/" + in.RunID.String(),
		TopK:   5,
	}).Get(ctx, &memOut); err != nil {
		logger.Warn("memory query failed; continuing without injection", "stage", cfg.Stage, "err", err)
	}

	// 3. Render the prompt with prior artifacts inlined.
	var prompt activities.RenderPromptOutput
	if err := workflow.ExecuteActivity(ctx, ActRenderPrompt, activities.RenderPromptInput{
		Workspace:      in.Workspace,
		Topic:          in.Topic,
		Profile:        in.Profile,
		Stage:          cfg.Stage,
		TemplateFile:   cfg.TemplateFile,
		LoadPriorFiles: cfg.LoadPrior,
	}).Get(ctx, &prompt); err != nil {
		return StageOutput{}, err
	}

	// 4. Single LLM call.
	prevTrace := in.PriorTrace[priorStageFor(cfg.Stage)]
	var prevTraceP *uuid.UUID
	if prevTrace != uuid.Nil {
		prevTraceP = &prevTrace
	}
	var llm activities.CallLLMOutput
	if err := workflow.ExecuteActivity(ctx, ActCallLLM, activities.CallLLMInput{
		SessionID:       in.SessionID,
		SessionKind:     "nano-research",
		SessionExtID:    in.RunID.String(),
		Stage:           cfg.Stage,
		System:          systemPromptFor(cfg.Stage),
		User:            prompt.Text,
		SkillContext:    skillOut.Context,
		MemoryContext:   memOut.Context,
		PreviousTraceID: prevTraceP,
		MaxTokens:       cfg.MaxTokens,
		Temperature:     cfg.Temperature,
	}).Get(ctx, &llm); err != nil {
		if cfg.FailureMode == "halt" {
			return StageOutput{}, err
		}
		// Soft fail: persist a placeholder and let the run continue.
		logger.Warn("LLM call failed; persisting placeholder", "stage", cfg.Stage, "err", err)
		llm.Text = "[stage failed: " + err.Error() + "]"
	}

	// 5. Persist artifact.
	var persisted activities.PersistArtifactOutput
	traceP := &llm.TraceID
	if llm.TraceID == uuid.Nil {
		traceP = nil
	}
	if err := workflow.ExecuteActivity(ctx, ActPersistArtifact, activities.PersistArtifactInput{
		RunID:     in.RunID,
		Stage:     cfg.Stage,
		Kind:      cfg.ArtifactKind,
		Name:      cfg.ArtifactName,
		Workspace: in.Workspace,
		Body:      llm.Text,
		TraceID:   traceP,
	}).Get(ctx, &persisted); err != nil {
		return StageOutput{}, err
	}

	ref := StageArtifactRef{
		Stage:   cfg.Stage,
		Kind:    cfg.ArtifactKind,
		Name:    cfg.ArtifactName,
		Path:    persisted.RelativePath,
		TraceID: traceP,
	}
	logger.Info("stage complete", "stage", cfg.Stage, "artifact", cfg.ArtifactName, "trace_id", llm.TraceID, "input_tokens", llm.InputTokens, "output_tokens", llm.OutputTokens)
	return StageOutput{
		Artifacts: []StageArtifactRef{ref},
		LastTrace: llm.TraceID,
		Skipped:   false,
	}, nil
}

// priorStageFor returns the stage whose trace id is the "previous turn"
// for chaining purposes. We use a strict pipeline order — each stage's
// previous turn is the immediately preceding stage.
func priorStageFor(stage string) string {
	for i, s := range OrderedStages {
		if s == stage && i > 0 {
			return OrderedStages[i-1]
		}
	}
	return ""
}

// systemPromptFor returns the per-stage system message. Inlined to keep
// the activity stateless (no template parsing for a single-line string).
func systemPromptFor(stage string) string {
	switch stage {
	case StageIdeation:
		return "You are a senior research scientist. Generate concrete, falsifiable hypotheses with brief rationales. Output should be terse, technical, and grounded in the cited literature when provided."
	case StagePlanning:
		return "You are an experimental physicist + ML engineer. Design experiments that test the proposed hypotheses with the minimum compute. Output is a numbered plan plus a JSON block describing each experiment's variables, expected metrics, and success criteria."
	case StageSetup:
		return "You are a meticulous environment engineer. Produce a minimal, reproducible Python environment spec and a small repo skeleton sufficient to run the planned experiments. Prefer the smallest set of dependencies that work."
	case StageCoding:
		return "You are a senior PyTorch engineer. Generate complete, runnable training scripts for the planned experiments. Code must be self-contained, deterministic (seed everything), and emit JSONL metric lines to stdout."
	case StageAnalysis:
		return "You are a careful data analyst. Parse the training logs + metrics and summarise what the experiment showed. Be precise about what is supported by the data and what is speculation. Emit a FigureSpec JSON block describing the plots that would best convey the finding."
	case StageWriting:
		return "You are an experienced academic writer. Produce LaTeX for the requested paper section. Match the prior-section voice; cite figures and tables by label; do not invent numbers — every quantitative claim must trace to the metrics or analysis."
	case StageReview:
		return "You are a top-tier conference reviewer. Critique the paper from your perspective. Be specific and tough but fair. Output scores (1-5) for soundness, novelty, clarity, and overall, then a paragraph of justification per dimension."
	default:
		return "You are a careful research assistant."
	}
}
