package workflows

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-deepresearch/nano-research/activities"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	searchcorewf "github.com/sirus20x6/adamaton-deepresearch/searchcore/workflows"
)

// StageDeepSearchWorkflow is the optional retrieval-warmup stage between
// PLANNING and SETUP. When ResearchInput.UseDeepSearch is true, it asks
// our deployed LDR (LearningCircuit/local-deep-research at ldr.local) for
// a multi-iteration search synthesis, persists the result as research
// artifacts, writes a memory insight, and emits a nano_event for SSE
// observability. When UseDeepSearch is false the stage returns Skipped=true
// without making any external calls.
//
// Memory hooks (A.5/A.6):
//   - read: QueryMemory("research/<topic-slug>") snippets are prepended
//     to LDR's query as context. Soft-fail; empty memory is fine.
//   - write: the LDR summary lands in evo.insights with the same domain.
//
// Phase B will introduce a SearchcoreStrategy field on ResearchInput that
// takes precedence over LDR; this stage will dispatch StrategyDispatchWorkflow
// instead. Both paths coexist until B.9's parity gate.
func StageDeepSearchWorkflow(ctx workflow.Context, in StageInput) (StageOutput, error) {
	logger := workflow.GetLogger(ctx)
	strategyID, _ := in.Config["searchcore_strategy"].(string)
	useDS, _ := in.Config["use_deep_search"].(bool)
	if strategyID == "" && !useDS {
		logger.Info("DEEP_SEARCH skipped (neither SearchcoreStrategy nor UseDeepSearch set)")
		return StageOutput{Skipped: true, Notes: "neither UseDeepSearch nor SearchcoreStrategy set"}, nil
	}

	// Phase B path: SearchcoreStrategy takes precedence over LDR.
	if strategyID != "" {
		logger.Info("DEEP_SEARCH dispatching via searchcore", "strategy_id", strategyID)
		childOpts := workflow.ChildWorkflowOptions{
			WorkflowExecutionTimeout: 6 * time.Hour,
		}
		childCtx := workflow.WithChildOptions(ctx, childOpts)

		// Resolve budget constants from Config, falling back to defaults
		// (MaxAdapterCalls=12, MaxWallClock=15m) so behaviour is unchanged
		// when the config keys are absent.
		maxAdapterCalls := 12
		if v, ok := in.Config["searchcore_max_adapter_calls"].(int); ok && v > 0 {
			maxAdapterCalls = v
		}
		maxWallClock := 15 * time.Minute
		if v, ok := in.Config["searchcore_max_wall_clock_seconds"].(int); ok && v > 0 {
			maxWallClock = time.Duration(v) * time.Second
		}
		jaccardThreshold := 0.0
		if v, ok := in.Config["searchcore_jaccard_align_threshold"].(float64); ok && v > 0 {
			jaccardThreshold = v
		}
		orphanCarryCap := 0
		if v, ok := in.Config["searchcore_orphan_carry_cap"].(int); ok && v > 0 {
			orphanCarryCap = v
		}

		strategyIn := searchcore.Input{
			RunID:      in.RunID,
			QuestionID: in.RunID,
			Question:   in.Topic,
			Mode:       searchcore.ModeFresh,
			Budget: searchcore.Budget{
				MaxAdapterCalls:       maxAdapterCalls,
				MaxWallClock:          maxWallClock,
				JaccardAlignThreshold: jaccardThreshold,
				OrphanCarryCap:        orphanCarryCap,
			},
		}
		var dispatchOut searchcorewf.DispatchOutput
		if err := workflow.ExecuteChildWorkflow(childCtx, searchcorewf.WorkflowStrategyDispatch,
			searchcorewf.DispatchInput{StrategyID: strategyID, StrategyIn: strategyIn},
		).Get(childCtx, &dispatchOut); err != nil {
			return StageOutput{}, fmt.Errorf("searchcore dispatch %q: %w", strategyID, err)
		}

		// Persist the strategy summary as an artifact, mirroring the LDR path.
		summaryPersistIn := activities.PersistArtifactInput{
			RunID:     in.RunID,
			Stage:     StageDeepSearch,
			Kind:      "markdown",
			Name:      "summary.md",
			Workspace: in.Workspace,
			Body:      dispatchOut.StrategyOut.Summary,
		}
		var summaryPersistOut activities.PersistArtifactOutput
		persistCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    500 * time.Millisecond,
				BackoffCoefficient: 2.0,
				MaximumAttempts:    3,
			},
		})
		if err := workflow.ExecuteActivity(persistCtx, ActPersistArtifact, summaryPersistIn).Get(persistCtx, &summaryPersistOut); err != nil {
			return StageOutput{}, fmt.Errorf("persist searchcore summary: %w", err)
		}

		emitEvent(ctx, in.RunID, "deepsearch.completed", map[string]any{
			"strategy":   strategyID,
			"elapsed_ms": dispatchOut.ElapsedMs,
			"n_claims":   len(dispatchOut.StrategyOut.ClaimIDs),
		})

		return StageOutput{
			Artifacts: []StageArtifactRef{{
				Stage: StageDeepSearch, Kind: "markdown", Name: "summary.md",
				Path: summaryPersistOut.RelativePath,
			}},
			Notes: fmt.Sprintf("searchcore strategy=%s, %d claims", strategyID, len(dispatchOut.StrategyOut.ClaimIDs)),
		}, nil
	}

	// Phase A fall-through: existing UseDeepSearch + LDR path stays exactly as-is.

	// 1. Memory read (A.5)
	memAO := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    250 * time.Millisecond,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    2,
		},
	}
	memCtx := workflow.WithActivityOptions(ctx, memAO)
	domain := "research/" + slugify(in.Topic)
	var memOut activities.QueryMemoryOutput
	if err := workflow.ExecuteActivity(memCtx, ActQueryMemory, activities.QueryMemoryInput{
		Domain: domain, TopK: 5,
	}).Get(memCtx, &memOut); err != nil {
		logger.Warn("QueryMemory failed; continuing without context", "err", err.Error())
		memOut = activities.QueryMemoryOutput{}
	}

	// 2. LDR call (A.1's activity)
	ldrAO := workflow.ActivityOptions{
		StartToCloseTimeout: 16 * time.Minute,
		HeartbeatTimeout:    1 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    60 * time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	ldrCtx := workflow.WithActivityOptions(ctx, ldrAO)
	ldrIn := activities.LDRDeepSearchInput{
		RunID:                 in.RunID,
		Query:                 in.Topic,
		ContextPrefix:         memOut.Context,
		Iterations:            4,
		QuestionsPerIteration: 3,
	}
	var ldrOut activities.LDRDeepSearchOutput
	if err := workflow.ExecuteActivity(ldrCtx, ActLDRDeepSearch, ldrIn).Get(ldrCtx, &ldrOut); err != nil {
		return StageOutput{}, fmt.Errorf("LDR deep-search: %w", err)
	}
	logger.Info("LDR completed",
		"research_id", ldrOut.ResearchID,
		"n_sources", len(ldrOut.Sources),
		"n_findings", len(ldrOut.Findings),
		"elapsed_ms", ldrOut.ElapsedMs,
	)

	// 3. Persist artifacts (A.3)
	persistAO := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    500 * time.Millisecond,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	persistCtx := workflow.WithActivityOptions(ctx, persistAO)

	artifacts := []StageArtifactRef{}

	// summary.md (the LDR synthesis)
	summaryPersistIn := activities.PersistArtifactInput{
		RunID:     in.RunID,
		Stage:     StageDeepSearch,
		Kind:      "markdown",
		Name:      "summary.md",
		Workspace: in.Workspace,
		Body:      ldrOut.Summary,
	}
	var summaryPersistOut activities.PersistArtifactOutput
	if err := workflow.ExecuteActivity(persistCtx, ActPersistArtifact, summaryPersistIn).Get(persistCtx, &summaryPersistOut); err != nil {
		return StageOutput{}, fmt.Errorf("persist summary: %w", err)
	}
	artifacts = append(artifacts, StageArtifactRef{
		Stage: StageDeepSearch, Kind: "markdown", Name: "summary.md",
		Path: summaryPersistOut.RelativePath,
	})

	// one source-{N}.json per citation
	for i, src := range ldrOut.Sources {
		srcJSON := fmt.Sprintf(`{"title":%q,"url":%q}`, src.Title, src.URL)
		srcIn := activities.PersistArtifactInput{
			RunID:     in.RunID,
			Stage:     StageDeepSearch,
			Kind:      "citation",
			Name:      fmt.Sprintf("source-%03d.json", i+1),
			Workspace: in.Workspace,
			Body:      srcJSON,
		}
		var srcOut activities.PersistArtifactOutput
		if err := workflow.ExecuteActivity(persistCtx, ActPersistArtifact, srcIn).Get(persistCtx, &srcOut); err != nil {
			// Non-fatal: log + continue. One missing citation doesn't fail the stage.
			logger.Warn("persist source failed", "i", i, "err", err.Error())
			continue
		}
		artifacts = append(artifacts, StageArtifactRef{
			Stage: StageDeepSearch, Kind: "citation",
			Name: srcIn.Name, Path: srcOut.RelativePath,
		})
	}

	// 4. Emit event (A.4)
	emitEvent(ctx, in.RunID, "deepsearch.completed", map[string]any{
		"strategy":    "ldr-v0",
		"research_id": ldrOut.ResearchID,
		"iterations":  ldrOut.LDRIterations,
		"elapsed_ms":  ldrOut.ElapsedMs,
		"n_sources":   len(ldrOut.Sources),
		"n_findings":  len(ldrOut.Findings),
	})

	// 5. Memory write (A.6)
	memWriteAO := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    500 * time.Millisecond,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    2,
		},
	}
	memWriteCtx := workflow.WithActivityOptions(ctx, memWriteAO)
	var insertOut activities.InsertMemoryOutput
	insertIn := activities.InsertMemoryInput{
		Domain: domain,
		Title:  in.Topic,
		Body:   ldrOut.Summary,
		Tags:   []string{"deepsearch", "ldr-v0"},
	}
	// Soft-fail by design; InsertMemory already returns (-1, nil) on failure.
	if err := workflow.ExecuteActivity(memWriteCtx, ActInsertMemory, insertIn).Get(memWriteCtx, &insertOut); err != nil {
		logger.Warn("InsertMemory failed (continuing)", "err", err.Error())
	}

	return StageOutput{
		Artifacts: artifacts,
		Notes:     fmt.Sprintf("ldr research_id=%s, %d sources, %d findings", ldrOut.ResearchID, len(ldrOut.Sources), len(ldrOut.Findings)),
	}, nil
}

// slugify is a tiny URL-slug helper: lowercase, replace non-alphanumeric
// with '-', collapse runs, trim. Used for the "research/<slug>" memory
// domain so reads and writes line up. Cap at 80 chars.
func slugify(s string) string {
	out := make([]byte, 0, len(s))
	lastDash := false
	for i := 0; i < len(s) && len(out) < 80; i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z':
			out = append(out, c+32)
			lastDash = false
		case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'):
			out = append(out, c)
			lastDash = false
		case !lastDash && len(out) > 0:
			out = append(out, '-')
			lastDash = true
		}
	}
	for len(out) > 0 && out[len(out)-1] == '-' {
		out = out[:len(out)-1]
	}
	return string(out)
}
