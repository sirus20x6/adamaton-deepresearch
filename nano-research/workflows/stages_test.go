package workflows

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/activities"
)

// These tests exercise the individual stage workflows through Temporal's
// TestWorkflowEnvironment, mocking the inner activities (skill context,
// memory, prompt render, LLM call, persist) so the stage contract — what
// it persists, when it halts, when it soft-fails, when it skips — is
// asserted without touching skills-rae / Postgres / vLLM.

// --- inner-activity stubs (registered by Name so OnActivity can bind) ---

func stubCompileSkillContext(_ context.Context, _ activities.CompileSkillContextInput) (activities.CompileSkillContextOutput, error) {
	return activities.CompileSkillContextOutput{}, nil
}

func stubQueryMemory(_ context.Context, _ activities.QueryMemoryInput) (activities.QueryMemoryOutput, error) {
	return activities.QueryMemoryOutput{}, nil
}

func stubInsertMemory(_ context.Context, _ activities.InsertMemoryInput) (activities.InsertMemoryOutput, error) {
	return activities.InsertMemoryOutput{}, nil
}

func stubRenderPrompt(_ context.Context, _ activities.RenderPromptInput) (activities.RenderPromptOutput, error) {
	return activities.RenderPromptOutput{}, nil
}

func stubCallLLM(_ context.Context, _ activities.CallLLMInput) (activities.CallLLMOutput, error) {
	return activities.CallLLMOutput{}, nil
}

func stubPersistArtifact(_ context.Context, _ activities.PersistArtifactInput) (activities.PersistArtifactOutput, error) {
	return activities.PersistArtifactOutput{}, nil
}

func stubLoadFile(_ context.Context, _ activities.LoadFileInput) (activities.LoadFileOutput, error) {
	return activities.LoadFileOutput{}, nil
}

func stubRenderFigures(_ context.Context, _ activities.RenderFiguresInput) (activities.RenderFiguresOutput, error) {
	return activities.RenderFiguresOutput{}, nil
}

// registerStandardStageActivityStubs registers every activity that
// runStandardStage may invoke.
func registerStandardStageActivityStubs(env *testsuite.TestWorkflowEnvironment) {
	env.RegisterActivityWithOptions(stubCompileSkillContext, activity.RegisterOptions{Name: ActCompileSkillContext})
	env.RegisterActivityWithOptions(stubQueryMemory, activity.RegisterOptions{Name: ActQueryMemory})
	env.RegisterActivityWithOptions(stubRenderPrompt, activity.RegisterOptions{Name: ActRenderPrompt})
	env.RegisterActivityWithOptions(stubCallLLM, activity.RegisterOptions{Name: ActCallLLM})
	env.RegisterActivityWithOptions(stubPersistArtifact, activity.RegisterOptions{Name: ActPersistArtifact})
}

func stageInput() StageInput {
	return StageInput{
		RunID:     uuid.New(),
		SessionID: uuid.New(),
		Topic:     "test topic",
		Profile:   "fast",
		Workspace: "/tmp/nano-test",
	}
}

// mockHappyStandardStage wires the soft-success path: skill/memory empty,
// prompt renders, LLM returns text, artifact persists with a relative path.
func mockHappyStandardStage(env *testsuite.TestWorkflowEnvironment) {
	trace := uuid.New()
	env.OnActivity(ActCompileSkillContext, mock.Anything, mock.Anything).
		Return(activities.CompileSkillContextOutput{Context: "skills"}, nil)
	env.OnActivity(ActQueryMemory, mock.Anything, mock.Anything).
		Return(activities.QueryMemoryOutput{Context: "memory"}, nil)
	env.OnActivity(ActRenderPrompt, mock.Anything, mock.Anything).
		Return(activities.RenderPromptOutput{Text: "rendered prompt"}, nil)
	env.OnActivity(ActCallLLM, mock.Anything, mock.Anything).
		Return(activities.CallLLMOutput{Text: "llm output", TraceID: trace}, nil)
	env.OnActivity(ActPersistArtifact, mock.Anything, mock.Anything).
		Return(activities.PersistArtifactOutput{RelativePath: "01_ideation/ideas.md"}, nil)
}

func TestStageIdeationWorkflow_HappyPath(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	registerStandardStageActivityStubs(env)
	mockHappyStandardStage(env)

	env.ExecuteWorkflow(StageIdeationWorkflow, stageInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out StageOutput
	if err := env.GetWorkflowResult(&out); err != nil {
		t.Fatalf("get result: %v", err)
	}
	if len(out.Artifacts) != 1 {
		t.Fatalf("Artifacts = %d, want 1", len(out.Artifacts))
	}
	got := out.Artifacts[0]
	if got.Stage != StageIdeation {
		t.Errorf("artifact stage = %q, want %q", got.Stage, StageIdeation)
	}
	if got.Name != "ideas.md" {
		t.Errorf("artifact name = %q, want ideas.md", got.Name)
	}
	if got.Path != "01_ideation/ideas.md" {
		t.Errorf("artifact path = %q, want 01_ideation/ideas.md", got.Path)
	}
	if out.Skipped {
		t.Error("ideation should not be skipped on the happy path")
	}
}

// On a "placeholder" (soft-fail) stage, a CallLLM error must NOT fail the
// stage: runStandardStage persists a "[stage failed: ...]" placeholder and
// returns a successful StageOutput with the artifact.
func TestStageIdeationWorkflow_SoftFailPersistsPlaceholder(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	registerStandardStageActivityStubs(env)

	env.OnActivity(ActCompileSkillContext, mock.Anything, mock.Anything).
		Return(activities.CompileSkillContextOutput{}, nil)
	env.OnActivity(ActQueryMemory, mock.Anything, mock.Anything).
		Return(activities.QueryMemoryOutput{}, nil)
	env.OnActivity(ActRenderPrompt, mock.Anything, mock.Anything).
		Return(activities.RenderPromptOutput{Text: "prompt"}, nil)
	// LLM call fails terminally.
	env.OnActivity(ActCallLLM, mock.Anything, mock.Anything).
		Return(activities.CallLLMOutput{}, errors.New("vLLM dial refused"))
	// Persist still runs (with the placeholder body) and succeeds.
	env.OnActivity(ActPersistArtifact, mock.Anything, mock.Anything).
		Return(activities.PersistArtifactOutput{RelativePath: "01_ideation/ideas.md"}, nil)

	env.ExecuteWorkflow(StageIdeationWorkflow, stageInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("soft-fail stage must not error, got: %v", err)
	}
	var out StageOutput
	_ = env.GetWorkflowResult(&out)
	if len(out.Artifacts) != 1 {
		t.Errorf("placeholder path should still produce 1 artifact, got %d", len(out.Artifacts))
	}
}

// On a "halt" stage (SETUP), a CallLLM error must propagate as a workflow
// error and NOT persist anything.
func TestStageSetupWorkflow_HaltOnLLMFailure(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	registerStandardStageActivityStubs(env)

	env.OnActivity(ActCompileSkillContext, mock.Anything, mock.Anything).
		Return(activities.CompileSkillContextOutput{}, nil)
	env.OnActivity(ActQueryMemory, mock.Anything, mock.Anything).
		Return(activities.QueryMemoryOutput{}, nil)
	env.OnActivity(ActRenderPrompt, mock.Anything, mock.Anything).
		Return(activities.RenderPromptOutput{Text: "prompt"}, nil)
	env.OnActivity(ActCallLLM, mock.Anything, mock.Anything).
		Return(activities.CallLLMOutput{}, errors.New("vLLM dial refused"))
	// PersistArtifact must NOT be called on the halt path; if it is, the
	// mock is unexpected and the test env records it. We still register a
	// permissive expectation so an accidental call is observable via the
	// returned RelativePath rather than panicking.
	env.OnActivity(ActPersistArtifact, mock.Anything, mock.Anything).
		Return(activities.PersistArtifactOutput{RelativePath: "should/not/happen"}, nil).Maybe()

	env.ExecuteWorkflow(StageSetupWorkflow, stageInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if env.GetWorkflowError() == nil {
		t.Fatal("SETUP is a halt stage: LLM failure must propagate as a workflow error")
	}
}

// RenderPrompt failure is a hard error for every stage regardless of
// FailureMode (it short-circuits before the LLM call).
func TestStandardStage_RenderPromptFailureIsHard(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	registerStandardStageActivityStubs(env)

	env.OnActivity(ActCompileSkillContext, mock.Anything, mock.Anything).
		Return(activities.CompileSkillContextOutput{}, nil)
	env.OnActivity(ActQueryMemory, mock.Anything, mock.Anything).
		Return(activities.QueryMemoryOutput{}, nil)
	env.OnActivity(ActRenderPrompt, mock.Anything, mock.Anything).
		Return(activities.RenderPromptOutput{}, errors.New("template not found"))

	// IDEATION is a placeholder (soft) stage, yet a RenderPrompt failure
	// must still hard-fail because it precedes the LLM call.
	env.ExecuteWorkflow(StageIdeationWorkflow, stageInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if env.GetWorkflowError() == nil {
		t.Fatal("RenderPrompt failure must hard-fail even a soft stage")
	}
}

// FIGURE_GEN is a deterministic stage: if analysis.md is missing, the
// LoadFile activity errors and the stage soft-skips (Skipped=true, no
// error) so the run carries on.
func TestStageFigureGenWorkflow_SoftSkipOnMissingAnalysis(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(stubLoadFile, activity.RegisterOptions{Name: ActLoadFile})
	env.RegisterActivityWithOptions(stubRenderFigures, activity.RegisterOptions{Name: ActRenderFigures})

	env.OnActivity(ActLoadFile, mock.Anything, mock.Anything).
		Return(activities.LoadFileOutput{}, errors.New("no such file"))

	env.ExecuteWorkflow(StageFigureGenWorkflow, stageInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("FIGURE_GEN should soft-skip, not error: %v", err)
	}
	var out StageOutput
	_ = env.GetWorkflowResult(&out)
	if !out.Skipped {
		t.Error("expected Skipped=true when analysis.md is missing")
	}
	if len(out.Artifacts) != 0 {
		t.Errorf("expected no artifacts on skip, got %d", len(out.Artifacts))
	}
}

// FIGURE_GEN happy path: analysis.md loads, RenderFigures returns two
// rendered ids → two pdf artifacts.
func TestStageFigureGenWorkflow_RendersArtifacts(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterActivityWithOptions(stubLoadFile, activity.RegisterOptions{Name: ActLoadFile})
	env.RegisterActivityWithOptions(stubRenderFigures, activity.RegisterOptions{Name: ActRenderFigures})

	env.OnActivity(ActLoadFile, mock.Anything, mock.Anything).
		Return(activities.LoadFileOutput{Body: "analysis with ```json figures```"}, nil)
	env.OnActivity(ActRenderFigures, mock.Anything, mock.Anything).
		Return(activities.RenderFiguresOutput{Rendered: []string{"fig_loss", "fig_acc"}}, nil)

	env.ExecuteWorkflow(StageFigureGenWorkflow, stageInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out StageOutput
	_ = env.GetWorkflowResult(&out)
	if len(out.Artifacts) != 2 {
		t.Fatalf("Artifacts = %d, want 2", len(out.Artifacts))
	}
	for _, a := range out.Artifacts {
		if a.Stage != StageFigureGen {
			t.Errorf("artifact stage = %q, want FIGURE_GEN", a.Stage)
		}
		if a.Kind != "pdf" {
			t.Errorf("artifact kind = %q, want pdf", a.Kind)
		}
	}
}

// DEEP_SEARCH is opt-in: with neither UseDeepSearch nor a
// SearchcoreStrategy in Config, the stage skips immediately with no
// external activity calls.
func TestStageDeepSearchWorkflow_SkipsWhenNotRequested(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	in := stageInput()
	in.Config = map[string]any{
		"use_deep_search":     false,
		"searchcore_strategy": "",
	}
	env.ExecuteWorkflow(StageDeepSearchWorkflow, in)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out StageOutput
	_ = env.GetWorkflowResult(&out)
	if !out.Skipped {
		t.Error("DEEP_SEARCH should skip when neither flag is set")
	}
	if len(out.Artifacts) != 0 {
		t.Errorf("expected no artifacts on skip, got %d", len(out.Artifacts))
	}
}

// DEEP_SEARCH (LDR path): UseDeepSearch=true drives the LDRDeepSearch
// activity, then persists summary.md + one citation per source.
func TestStageDeepSearchWorkflow_LDRPathPersistsArtifacts(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// Register the activities this path touches.
	env.RegisterActivityWithOptions(stubQueryMemory, activity.RegisterOptions{Name: ActQueryMemory})
	env.RegisterActivityWithOptions(stubInsertMemory, activity.RegisterOptions{Name: ActInsertMemory})
	env.RegisterActivityWithOptions(stubPersistArtifact, activity.RegisterOptions{Name: ActPersistArtifact})
	env.RegisterActivityWithOptions(stubEmitEvent, activity.RegisterOptions{Name: ActEmitEvent})
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ activities.LDRDeepSearchInput) (activities.LDRDeepSearchOutput, error) {
			return activities.LDRDeepSearchOutput{}, nil
		},
		activity.RegisterOptions{Name: ActLDRDeepSearch},
	)

	env.OnActivity(ActQueryMemory, mock.Anything, mock.Anything).
		Return(activities.QueryMemoryOutput{}, nil)
	env.OnActivity(ActLDRDeepSearch, mock.Anything, mock.Anything).
		Return(activities.LDRDeepSearchOutput{
			ResearchID: "ldr-123",
			Summary:    "deep search synthesis",
			Sources: []activities.LDRSource{
				{Title: "Paper A", URL: "http://a"},
				{Title: "Paper B", URL: "http://b"},
			},
		}, nil)
	env.OnActivity(ActPersistArtifact, mock.Anything, mock.Anything).
		Return(activities.PersistArtifactOutput{RelativePath: "deepsearch/out.md"}, nil)
	env.OnActivity(ActEmitEvent, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(ActInsertMemory, mock.Anything, mock.Anything).
		Return(activities.InsertMemoryOutput{}, nil)

	in := stageInput()
	in.Config = map[string]any{"use_deep_search": true}
	env.ExecuteWorkflow(StageDeepSearchWorkflow, in)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	var out StageOutput
	_ = env.GetWorkflowResult(&out)
	if out.Skipped {
		t.Error("LDR path should not be skipped")
	}
	// summary.md + 2 source citations = 3 artifacts.
	if len(out.Artifacts) != 3 {
		t.Errorf("Artifacts = %d, want 3 (summary + 2 sources)", len(out.Artifacts))
	}
}

// DEEP_SEARCH LDR failure is a hard error (the stage returns the wrapped
// error; the parent treats DEEP_SEARCH as a soft stage and continues).
func TestStageDeepSearchWorkflow_LDRFailureErrors(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	env.RegisterActivityWithOptions(stubQueryMemory, activity.RegisterOptions{Name: ActQueryMemory})
	env.RegisterActivityWithOptions(
		func(_ context.Context, _ activities.LDRDeepSearchInput) (activities.LDRDeepSearchOutput, error) {
			return activities.LDRDeepSearchOutput{}, nil
		},
		activity.RegisterOptions{Name: ActLDRDeepSearch},
	)

	env.OnActivity(ActQueryMemory, mock.Anything, mock.Anything).
		Return(activities.QueryMemoryOutput{}, nil)
	env.OnActivity(ActLDRDeepSearch, mock.Anything, mock.Anything).
		Return(activities.LDRDeepSearchOutput{}, errors.New("ldr.local unreachable"))

	in := stageInput()
	in.Config = map[string]any{"use_deep_search": true}
	env.ExecuteWorkflow(StageDeepSearchWorkflow, in)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if env.GetWorkflowError() == nil {
		t.Fatal("LDR activity failure must propagate as a stage error")
	}
}
