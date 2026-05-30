package workflows

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/activities"
)

// Stub activity functions. env.OnActivity needs the activity registered
// under its Name first so it can resolve the call signature; these stubs
// carry the same input shapes as the real activities and are always
// overridden by an OnActivity(...).Return(...) expectation, so their
// bodies never run. Registering by Name lets the workflow's
// ExecuteActivity(ActName, ...) calls resolve in the test env.

func stubMarkRunStatus(_ context.Context, _ uuid.UUID, _ string) error { return nil }

func stubEmitEvent(_ context.Context, _ activities.EmitEventInput) error { return nil }

func stubRecordStageFailure(_ context.Context, _ activities.RecordStageFailureInput) error {
	return nil
}

// registerParentActivityStubs registers the parent-level activities by
// Name so OnActivity expectations can be attached.
func registerParentActivityStubs(env *testsuite.TestWorkflowEnvironment) {
	env.RegisterActivityWithOptions(stubMarkRunStatus, activity.RegisterOptions{Name: ActMarkRunStatus})
	env.RegisterActivityWithOptions(stubEmitEvent, activity.RegisterOptions{Name: ActEmitEvent})
	env.RegisterActivityWithOptions(stubRecordStageFailure, activity.RegisterOptions{Name: ActRecordStageFailure})
}

// The parent ResearchWorkflow tests exercise the orchestration contract
// of research.go: stage ordering, halt-on-fail (SETUP/CODING) vs
// soft-fail (everything else) error propagation, artifact accumulation,
// and run-status transitions. Child stage workflows are replaced with
// lightweight stubs registered under their real Name so the
// ExecuteChildWorkflow(name, ...) calls in the parent resolve; the
// parent-level activities (MarkRunStatus, EmitEvent, RecordStageFailure)
// are mocked via env.OnActivity so no DB / Prometheus side effects run.

// stageBehavior controls what a stubbed stage child workflow does.
type stageBehavior struct {
	// fail, when non-nil, makes the stub return this error.
	fail error
	// artifacts is how many StageArtifactRefs the stub returns on success.
	artifacts int
	// skipped marks the StageOutput as skipped.
	skipped bool
}

// newStageStub builds a child-workflow stub for a single stage. It reads
// the StageInput (to keep the activity payload contract honest) and
// returns a StageOutput shaped by b. The returned func is registered
// under the stage's real workflow Name.
func newStageStub(stage string, b stageBehavior) func(workflow.Context, StageInput) (StageOutput, error) {
	return func(ctx workflow.Context, in StageInput) (StageOutput, error) {
		if b.fail != nil {
			return StageOutput{}, b.fail
		}
		refs := make([]StageArtifactRef, 0, b.artifacts)
		for i := 0; i < b.artifacts; i++ {
			refs = append(refs, StageArtifactRef{
				Stage: stage,
				Kind:  "markdown",
				Name:  "artifact.md",
				Path:  "00_stub/artifact.md",
			})
		}
		out := StageOutput{Artifacts: refs, Skipped: b.skipped}
		if b.artifacts > 0 {
			out.LastTrace = uuid.New()
		}
		return out, nil
	}
}

// stageWorkflowName maps a stage constant to its registered workflow Name.
var stageWorkflowName = map[string]string{
	StageIdeation:   WorkflowStageIdeation,
	StagePlanning:   WorkflowStagePlanning,
	StageDeepSearch: WorkflowStageDeepSearch,
	StageSetup:      WorkflowStageSetup,
	StageCoding:     WorkflowStageCoding,
	StageExecution:  WorkflowStageExecution,
	StageAnalysis:   WorkflowStageAnalysis,
	StageFigureGen:  WorkflowStageFigureGen,
	StageWriting:    WorkflowStageWriting,
	StageReview:     WorkflowStageReview,
	StageRefine:     WorkflowStageRefine,
}

// registerStageStubs registers a stub child workflow for every stage in
// OrderedStages, applying per-stage overrides from behaviors (any stage
// not in the map gets the supplied default).
func registerStageStubs(env *testsuite.TestWorkflowEnvironment, def stageBehavior, behaviors map[string]stageBehavior) {
	for _, stage := range OrderedStages {
		b := def
		if override, ok := behaviors[stage]; ok {
			b = override
		}
		env.RegisterWorkflowWithOptions(
			newStageStub(stage, b),
			workflow.RegisterOptions{Name: stageWorkflowName[stage]},
		)
	}
}

// mockParentActivities wires no-op mocks for the parent-level activities.
// MarkRunStatus is mocked with a stricter matcher only when the caller
// wants to assert a specific transition; here we accept any status.
func mockParentActivities(env *testsuite.TestWorkflowEnvironment) {
	registerParentActivityStubs(env)
	env.OnActivity(ActMarkRunStatus, mock.Anything, mock.Anything, mock.Anything).
		Return(nil)
	env.OnActivity(ActEmitEvent, mock.Anything, mock.Anything).
		Return(nil)
	env.OnActivity(ActRecordStageFailure, mock.Anything, mock.Anything).
		Return(nil)
}

func researchInput() ResearchInput {
	return ResearchInput{
		RunID:     uuid.New(),
		SessionID: uuid.New(),
		Topic:     "test topic",
		Profile:   "fast",
		Workspace: "/tmp/nano-test",
	}
}

func TestResearchWorkflow_HappyPath(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// Every stage produces exactly one artifact and succeeds.
	registerStageStubs(env, stageBehavior{artifacts: 1}, nil)
	mockParentActivities(env)

	in := researchInput()
	env.ExecuteWorkflow(ResearchWorkflow, in)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow returned error: %v", err)
	}
	var res ResearchResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatalf("get result: %v", err)
	}
	if res.RunID != in.RunID {
		t.Errorf("RunID = %v, want %v", res.RunID, in.RunID)
	}
	// 11 stages × 1 artifact each.
	if want := len(OrderedStages); res.ArtifactCount != want {
		t.Errorf("ArtifactCount = %d, want %d", res.ArtifactCount, want)
	}
	if len(res.FailedStages) != 0 {
		t.Errorf("FailedStages = %v, want none", res.FailedStages)
	}
}

func TestResearchWorkflow_SetupFailureHalts(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	setupErr := errors.New("env setup blew up")
	registerStageStubs(env, stageBehavior{artifacts: 1}, map[string]stageBehavior{
		StageSetup: {fail: setupErr},
	})
	mockParentActivities(env)

	in := researchInput()
	env.ExecuteWorkflow(ResearchWorkflow, in)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	// SETUP is a halt-on-fail stage: the parent must propagate the error.
	if env.GetWorkflowError() == nil {
		t.Fatal("expected workflow error from SETUP halt, got nil")
	}

	// Downstream stages (CODING and later) must NOT have executed. Their
	// stubs each produce 1 artifact, so an artifact count above what the
	// pre-SETUP stages contribute would mean the halt leaked through.
	// Pre-SETUP stages: IDEATION, PLANNING, DEEP_SEARCH = 3 artifacts.
	var res ResearchResult
	_ = env.GetWorkflowResult(&res)
	preSetup := 0
	for _, s := range OrderedStages {
		if s == StageSetup {
			break
		}
		preSetup++
	}
	if res.ArtifactCount > preSetup {
		t.Errorf("ArtifactCount = %d after SETUP halt, want <= %d (no downstream stages)",
			res.ArtifactCount, preSetup)
	}
}

func TestResearchWorkflow_CodingFailureHalts(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	codingErr := errors.New("debug loop exhausted")
	registerStageStubs(env, stageBehavior{artifacts: 1}, map[string]stageBehavior{
		StageCoding: {fail: codingErr},
	})
	mockParentActivities(env)

	in := researchInput()
	env.ExecuteWorkflow(ResearchWorkflow, in)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if env.GetWorkflowError() == nil {
		t.Fatal("expected workflow error from CODING halt, got nil")
	}

	// Stages up to and including SETUP ran (4 artifacts:
	// IDEATION, PLANNING, DEEP_SEARCH, SETUP); EXECUTION onward did not.
	var res ResearchResult
	_ = env.GetWorkflowResult(&res)
	upToSetup := 0
	for _, s := range OrderedStages {
		upToSetup++
		if s == StageSetup {
			break
		}
	}
	if res.ArtifactCount > upToSetup {
		t.Errorf("ArtifactCount = %d after CODING halt, want <= %d", res.ArtifactCount, upToSetup)
	}
}

func TestResearchWorkflow_SoftFailContinues(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	// ANALYSIS is a soft-fail stage. Its failure must NOT halt the run:
	// the run completes, ANALYSIS appears in FailedStages, and the other
	// stages still contribute artifacts.
	analysisErr := errors.New("analysis LLM unavailable")
	registerStageStubs(env, stageBehavior{artifacts: 1}, map[string]stageBehavior{
		StageAnalysis: {fail: analysisErr},
	})
	mockParentActivities(env)

	in := researchInput()
	env.ExecuteWorkflow(ResearchWorkflow, in)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("soft-fail stage must not error the run, got: %v", err)
	}
	var res ResearchResult
	if err := env.GetWorkflowResult(&res); err != nil {
		t.Fatalf("get result: %v", err)
	}
	if len(res.FailedStages) != 1 || res.FailedStages[0] != StageAnalysis {
		t.Errorf("FailedStages = %v, want [%s]", res.FailedStages, StageAnalysis)
	}
	// All stages except ANALYSIS produced their artifact.
	if want := len(OrderedStages) - 1; res.ArtifactCount != want {
		t.Errorf("ArtifactCount = %d, want %d (all but ANALYSIS)", res.ArtifactCount, want)
	}
}

func TestResearchWorkflow_MultipleSoftFails(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	registerStageStubs(env, stageBehavior{artifacts: 1}, map[string]stageBehavior{
		StageIdeation: {fail: errors.New("ideation down")},
		StageReview:   {fail: errors.New("review down")},
	})
	mockParentActivities(env)

	env.ExecuteWorkflow(ResearchWorkflow, researchInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("two soft fails must not error the run, got: %v", err)
	}
	var res ResearchResult
	_ = env.GetWorkflowResult(&res)
	if len(res.FailedStages) != 2 {
		t.Errorf("FailedStages = %v, want 2 entries", res.FailedStages)
	}
	// Order must follow pipeline order: IDEATION before REVIEW.
	if res.FailedStages[0] != StageIdeation || res.FailedStages[1] != StageReview {
		t.Errorf("FailedStages order = %v, want [IDEATION REVIEW]", res.FailedStages)
	}
}

func TestResearchWorkflow_MarkRunningFailureAborts(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	registerStageStubs(env, stageBehavior{artifacts: 1}, nil)
	registerParentActivityStubs(env)

	// The very first MarkRunStatus("running") fails terminally. The parent
	// returns immediately without running any stage. Use a non-retryable
	// error so the activity's 3-attempt retry policy doesn't spin.
	env.OnActivity(ActMarkRunStatus, mock.Anything, mock.Anything, mock.Anything).
		Return(temporal.NewNonRetryableApplicationError("db down", "DBError", nil))
	env.OnActivity(ActEmitEvent, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(ActRecordStageFailure, mock.Anything, mock.Anything).Return(nil)

	env.ExecuteWorkflow(ResearchWorkflow, researchInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if env.GetWorkflowError() == nil {
		t.Fatal("expected workflow error when MarkRunStatus(running) fails")
	}
}

func TestResearchWorkflow_EmitEventFailureIsNonFatal(t *testing.T) {
	ts := &testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()

	registerStageStubs(env, stageBehavior{artifacts: 1}, nil)
	registerParentActivityStubs(env)

	// EmitEvent always fails: the run must still complete cleanly because
	// emitEvent swallows the error by design.
	env.OnActivity(ActMarkRunStatus, mock.Anything, mock.Anything, mock.Anything).Return(nil)
	env.OnActivity(ActEmitEvent, mock.Anything, mock.Anything).
		Return(errors.New("notify channel down"))
	env.OnActivity(ActRecordStageFailure, mock.Anything, mock.Anything).Return(nil)

	env.ExecuteWorkflow(ResearchWorkflow, researchInput())

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("EmitEvent failure must not fail the run, got: %v", err)
	}
	var res ResearchResult
	_ = env.GetWorkflowResult(&res)
	if want := len(OrderedStages); res.ArtifactCount != want {
		t.Errorf("ArtifactCount = %d, want %d", res.ArtifactCount, want)
	}
}
