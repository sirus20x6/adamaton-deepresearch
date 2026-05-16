// Package workflows defines the Temporal workflow + activity name
// constants and the StageInput/StageOutput shapes for nano-research.
// Workflows are deterministic by construction; activities are where the
// side effects (LLM calls, file writes, gnuplot/tectonic subprocess,
// Blackwell dispatch) live.
package workflows

import "github.com/google/uuid"

// TaskQueue is the Temporal queue name the nano-research worker watches.
const TaskQueue = "nano-research"

// Stage names. Single source of truth — used by the workflow names
// (ResearchStageIdeationWorkflow etc.), the prompt template selector,
// and the workspace per-stage subdir naming.
const (
	StageIdeation  = "IDEATION"
	StagePlanning  = "PLANNING"
	StageSetup     = "SETUP"
	StageCoding    = "CODING"
	StageExecution = "EXECUTION"
	StageAnalysis  = "ANALYSIS"
	StageFigureGen = "FIGURE_GEN"
	StageWriting   = "WRITING"
	StageReview    = "REVIEW"
	StageRefine    = "REFINE"
)

// OrderedStages is the canonical pipeline order. Iterating this slice
// keeps the parent ResearchWorkflow free of magic strings.
var OrderedStages = []string{
	StageIdeation, StagePlanning, StageSetup, StageCoding, StageExecution,
	StageAnalysis, StageFigureGen, StageWriting, StageReview, StageRefine,
}

// Workflow registration names (used by RegisterWorkflowWithOptions).
const (
	WorkflowResearch         = "ResearchWorkflow"
	WorkflowStageIdeation    = "StageIdeationWorkflow"
	WorkflowStagePlanning    = "StagePlanningWorkflow"
	WorkflowStageSetup       = "StageSetupWorkflow"
	WorkflowStageCoding      = "StageCodingWorkflow"
	WorkflowStageExecution   = "StageExecutionWorkflow"
	WorkflowStageAnalysis    = "StageAnalysisWorkflow"
	WorkflowStageFigureGen   = "StageFigureGenWorkflow"
	WorkflowStageWriting     = "StageWritingWorkflow"
	WorkflowStageReview      = "StageReviewWorkflow"
	WorkflowStageRefine      = "StageRefineWorkflow"
	WorkflowHarvestCandidates = "HarvestCandidatesWorkflow"
)

// Activity registration names.
const (
	ActCreateRunRecord     = "CreateRunRecord"
	ActMarkRunStatus       = "MarkRunStatus"
	ActCompileSkillContext = "CompileSkillContext"
	ActQueryMemory         = "QueryMemory"
	ActRenderPrompt        = "RenderPrompt"
	ActCallLLM             = "CallLLM"
	ActPersistArtifact     = "PersistArtifact"
	ActLoadFile            = "LoadFile"
	ActExecuteStub         = "ExecuteStub"
	ActRenderFigures       = "RenderFigures"
	ActAssemblePaper       = "AssemblePaper"
	ActHarvestCandidates   = "HarvestCandidates"
	ActEmitEvent           = "EmitEvent"
)

// ResearchInput is the parent workflow's input.
type ResearchInput struct {
	RunID     uuid.UUID
	SessionID uuid.UUID
	Topic     string
	Profile   string
	Workspace string
}

// ResearchResult is the parent workflow's return value. ArtifactCount
// is the number of rows that landed in evo.research_artifacts; failed
// stages may still contribute placeholder artifacts.
type ResearchResult struct {
	RunID         uuid.UUID
	ArtifactCount int
	FailedStages  []string
}

// StageArtifactRef points to a produced artifact on disk + the trace
// row that produced it (nullable for deterministic stages like
// FIGURE_GEN).
type StageArtifactRef struct {
	Stage   string
	Kind    string
	Name    string
	Path    string
	TraceID *uuid.UUID
}

// StageInput is what every stage workflow receives. Paths, not bytes —
// the workspace is on disk; Temporal payloads carry references so the
// 2 MB activity payload limit isn't busted by 50-file CODING stages.
type StageInput struct {
	RunID      uuid.UUID
	SessionID  uuid.UUID
	Topic      string
	Profile    string
	Workspace  string
	Prior      []StageArtifactRef
	PriorTrace map[string]uuid.UUID
	Config     map[string]any
}

// StageOutput is what every stage workflow returns.
type StageOutput struct {
	Artifacts []StageArtifactRef
	LastTrace uuid.UUID
	Skipped   bool
	Notes     string
}
