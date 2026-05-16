// Command nano-research-worker is the Temporal worker for nano-research.
// It watches the "nano-research" task queue and dispatches the
// ResearchWorkflow + its stage children + their activities.
//
// Configuration:
//
//	NANO_RESEARCH_DSN              — postgres DSN (shared evo DB)
//	TEMPORAL_ADDRESS               — temporal frontend (default localhost:7233)
//	TEMPORAL_NAMESPACE             — namespace (default default)
//	NANO_RESEARCH_LOG_LEVEL        — logrus level (default info)
//	SKILLS_RAE_URL                 — http://skills-rae:7376 (optional; empty disables skill context)
//	QWEN_BASE_URL                  — vLLM endpoint, e.g. http://10.0.4.37:9080/v1
//	QWEN_API_KEY                   — vLLM api key (often empty)
//	QWEN_MODEL                     — wire model name, e.g. Qwen/Qwen3.6-27B-Instruct
//	QWEN_MODEL_ID                  — evo.models.id, e.g. qwen3.6-27b-base
//	NANO_WORKER_LABEL              — optional identity tag surfaced in
//	                                 `temporal task-queue describe` so
//	                                 multi-host deployments (e.g. pi5 vs
//	                                 pi5-speaker) are distinguishable.
//
// Stateless. Activities use suite structs (Deps) so unit tests stub them.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-core/workerregistry"
	"github.com/sirus20x6/adamaton-deepresearch/nano-research/activities"
	"github.com/sirus20x6/adamaton-deepresearch/nano-research/internal/memory"
	"github.com/sirus20x6/adamaton-deepresearch/nano-research/internal/skillrae"
	"github.com/sirus20x6/adamaton-deepresearch/nano-research/store"
	"github.com/sirus20x6/adamaton-deepresearch/nano-research/workflows"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "nano-research-worker: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	logger := newLogger()
	dsn := os.Getenv("NANO_RESEARCH_DSN")
	if dsn == "" {
		return errors.New("NANO_RESEARCH_DSN is required")
	}
	temporalAddr := envOr("TEMPORAL_ADDRESS", "localhost:7233")
	temporalNS := envOr("TEMPORAL_NAMESPACE", "default")
	qwenURL := os.Getenv("QWEN_BASE_URL")
	if qwenURL == "" {
		return errors.New("QWEN_BASE_URL is required (vLLM endpoint, e.g. http://10.0.4.37:9080/v1)")
	}
	qwenModel := envOr("QWEN_MODEL", "Qwen/Qwen3.6-27B-Instruct")
	qwenModelID := envOr("QWEN_MODEL_ID", "qwen3.6-27b-base")
	qwenAPIKey := os.Getenv("QWEN_API_KEY")
	skillsURL := os.Getenv("SKILLS_RAE_URL")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := store.DialPostgres(ctx, dsn)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer pool.Close()
	logger.Info("postgres pool ready")

	// Trace sink shared across all LLM call activities. Metrics are
	// registered on the worker's local registry (we don't expose
	// /metrics from the worker today; the HTTP service does).
	sinkMetrics := llmclient.NewSinkMetrics()
	sinkMetrics.Register(prometheus.NewRegistry())
	sink := llmclient.NewSink(llmclient.SinkConfig{Pool: pool, Logger: logger, Metrics: sinkMetrics})
	defer sink.Stop(context.Background())
	llmClient := &llmclient.Client{
		BaseURL: qwenURL,
		APIKey:  qwenAPIKey,
		Model:   qwenModel,
		ModelID: qwenModelID,
		Sink:    sink,
		Logger:  logger,
	}
	logger.WithFields(logrus.Fields{
		"model_id": qwenModelID, "model": qwenModel, "endpoint": qwenURL,
	}).Info("llm client ready")

	skillsClient := skillrae.New(skillsURL)
	if skillsClient.Enabled() {
		logger.WithField("url", skillsURL).Info("skill-rae client ready")
	} else {
		logger.Info("SKILLS_RAE_URL unset; stages will run without skill injection")
	}

	memClient := &memory.Client{Pool: pool}

	tc, err := client.Dial(client.Options{HostPort: temporalAddr, Namespace: temporalNS})
	if err != nil {
		return fmt.Errorf("temporal dial: %w", err)
	}
	defer tc.Close()
	logger.WithFields(logrus.Fields{"addr": temporalAddr, "ns": temporalNS}).Info("temporal client ready")

	wopts := worker.Options{
		MaxConcurrentActivityExecutionSize:     8,
		MaxConcurrentWorkflowTaskExecutionSize: 8,
	}
	workerLabel := os.Getenv("NANO_WORKER_LABEL")
	if workerLabel != "" {
		host, _ := os.Hostname()
		wopts.Identity = fmt.Sprintf("%s@%s:%d", workerLabel, host, os.Getpid())
		logger.WithField("identity", wopts.Identity).Info("worker identity set")
	}
	w := worker.New(tc, workflows.TaskQueue, wopts)

	// Self-register with evo.workers so the dashboard's /api/v1/workers
	// (and /api/v1/racks) sees this node. NANO_WORKER_LABEL is the
	// multi-host disambiguator (e.g. "pi5" vs "pi5-speaker"); without
	// it the default container-ID suffix would land in the UI.
	regOpts := workerregistry.RegisterOptions{
		Identity:       "nano-research-worker",
		DeclaredQueues: []string{workflows.TaskQueue},
		Logger:         logger,
	}
	if workerLabel != "" {
		regOpts.IdentityOverride = fmt.Sprintf("nano-research-worker@%s", workerLabel)
	}
	if sess, err := workerregistry.Register(ctx, pool, regOpts); err != nil {
		logger.WithError(err).Warn("worker self-registration failed; worker continues without a workers row")
	} else {
		defer sess.Close(context.Background())
	}

	// Parent + stage workflows.
	w.RegisterWorkflowWithOptions(workflows.ResearchWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowResearch})
	w.RegisterWorkflowWithOptions(workflows.StageIdeationWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageIdeation})
	w.RegisterWorkflowWithOptions(workflows.StagePlanningWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStagePlanning})
	w.RegisterWorkflowWithOptions(workflows.StageSetupWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageSetup})
	w.RegisterWorkflowWithOptions(workflows.StageCodingWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageCoding})
	w.RegisterWorkflowWithOptions(workflows.StageExecutionWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageExecution})
	w.RegisterWorkflowWithOptions(workflows.StageAnalysisWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageAnalysis})
	w.RegisterWorkflowWithOptions(workflows.StageFigureGenWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageFigureGen})
	w.RegisterWorkflowWithOptions(workflows.StageWritingWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageWriting})
	w.RegisterWorkflowWithOptions(workflows.StageReviewWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageReview})
	w.RegisterWorkflowWithOptions(workflows.StageRefineWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowStageRefine})

	// Activities.
	runsDeps := &activities.RunsDeps{Pool: pool}
	w.RegisterActivityWithOptions(runsDeps.MarkRunStatus, activity.RegisterOptions{Name: workflows.ActMarkRunStatus})

	skillDeps := &activities.SkillRAEDeps{Client: skillsClient}
	w.RegisterActivityWithOptions(skillDeps.CompileSkillContext, activity.RegisterOptions{Name: workflows.ActCompileSkillContext})

	memDeps := &activities.MemoryDeps{Client: memClient}
	w.RegisterActivityWithOptions(memDeps.QueryMemory, activity.RegisterOptions{Name: workflows.ActQueryMemory})

	promptDeps := &activities.PromptDeps{}
	w.RegisterActivityWithOptions(promptDeps.RenderPrompt, activity.RegisterOptions{Name: workflows.ActRenderPrompt})

	llmDeps := &activities.LLMDeps{Client: llmClient}
	w.RegisterActivityWithOptions(llmDeps.CallLLM, activity.RegisterOptions{Name: workflows.ActCallLLM})

	persistDeps := &activities.PersistDeps{Pool: pool}
	w.RegisterActivityWithOptions(persistDeps.PersistArtifact, activity.RegisterOptions{Name: workflows.ActPersistArtifact})

	loadDeps := &activities.LoadFileDeps{}
	w.RegisterActivityWithOptions(loadDeps.LoadFile, activity.RegisterOptions{Name: workflows.ActLoadFile})

	execDeps := &activities.ExecuteDeps{}
	w.RegisterActivityWithOptions(execDeps.ExecuteStub, activity.RegisterOptions{Name: workflows.ActExecuteStub})

	figDeps := &activities.FigureDeps{Pool: pool}
	w.RegisterActivityWithOptions(figDeps.RenderFigures, activity.RegisterOptions{Name: workflows.ActRenderFigures})

	writeDeps := &activities.WritingDeps{Pool: pool}
	w.RegisterActivityWithOptions(writeDeps.AssemblePaper, activity.RegisterOptions{Name: workflows.ActAssemblePaper})

	harvestDeps := &activities.HarvestDeps{Pool: pool}
	w.RegisterActivityWithOptions(harvestDeps.HarvestCandidates, activity.RegisterOptions{Name: workflows.ActHarvestCandidates})

	// Phase P: EmitEvent publishes pg_notify on a per-run channel so
	// the HTTP service's SSE handler can push named events to the SPA
	// without polling.
	evtDeps := &activities.EventDeps{Pool: pool}
	w.RegisterActivityWithOptions(evtDeps.EmitEvent, activity.RegisterOptions{Name: workflows.ActEmitEvent})

	w.RegisterWorkflowWithOptions(workflows.HarvestCandidatesWorkflow, workflow.RegisterOptions{Name: workflows.WorkflowHarvestCandidates})

	// Phase K: real Blackwell EXECUTION dispatch.
	dispDeps := &activities.DispatchBlackwellDeps{}
	w.RegisterActivityWithOptions(dispDeps.DispatchToBlackwell, activity.RegisterOptions{Name: workflows.ActDispatchBlackwell})

	// Phase L: preflight + debug-loop activities for CODING/EXECUTION repair.
	preflightDeps := &activities.PreflightDeps{}
	w.RegisterActivityWithOptions(preflightDeps.Preflight, activity.RegisterOptions{Name: workflows.ActPreflight})
	debugDeps := &activities.DebugDeps{Client: llmClient}
	w.RegisterActivityWithOptions(debugDeps.DebugCode, activity.RegisterOptions{Name: workflows.ActDebugCode})

	// Phase M: citation checker — calls plugin-host's openalex / semantic-scholar
	// search endpoints to validate refs.bib entries before REVIEW.
	citationsDeps := &activities.CitationsDeps{
		Pool:          pool,
		PluginHostURL: envOr("PLUGIN_HOST_URL", "http://plugin-host:7375"),
	}
	w.RegisterActivityWithOptions(citationsDeps.CheckCitations, activity.RegisterOptions{Name: workflows.ActCheckCitations})

	go func() {
		<-ctx.Done()
		logger.Info("shutdown signal received; stopping worker")
		w.Stop()
	}()

	logger.WithField("queue", workflows.TaskQueue).Info("nano-research-worker starting")
	if err := w.Run(worker.InterruptCh()); err != nil {
		return fmt.Errorf("worker run: %w", err)
	}
	logger.Info("nano-research-worker stopped")
	return nil
}

func newLogger() *logrus.Logger {
	lg := logrus.New()
	if lvl, err := logrus.ParseLevel(envOr("NANO_RESEARCH_LOG_LEVEL", "info")); err == nil {
		lg.SetLevel(lvl)
	}
	return lg
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
