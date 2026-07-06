package workflows

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

func TestPerStrategyWorkflowName(t *testing.T) {
	tests := []struct {
		name       string
		strategyID string
		want       string
	}{
		{"single segment", "iterdrag", "Strategy_IterdragWorkflow"},
		{"two segments", "iterative_refinement", "Strategy_IterativeRefinementWorkflow"},
		{"three segments", "dual_confidence_with_rejection", "Strategy_DualConfidenceWithRejectionWorkflow"},
		{"parallel constrained", "parallel_constrained", "Strategy_ParallelConstrainedWorkflow"},
		{"evidence based v2", "evidence_based_v2", "Strategy_EvidenceBasedV2Workflow"},
		{"empty id", "", "Strategy_Workflow"},
		{"leading underscore", "_x", "Strategy_XWorkflow"},
		{"trailing underscore", "x_", "Strategy_XWorkflow"},
		{"consecutive underscores", "a__b", "Strategy_ABWorkflow"},
		{"digits pass through", "v2_beta", "Strategy_V2BetaWorkflow"},
		{"already capitalized stays", "Foo_bar", "Strategy_FooBarWorkflow"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := PerStrategyWorkflowName(tt.strategyID); got != tt.want {
				t.Errorf("PerStrategyWorkflowName(%q) = %q, want %q", tt.strategyID, got, tt.want)
			}
		})
	}
}

func TestSnakeToCamel(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"a", "A"},
		{"snake_case", "SnakeCase"},
		{"_", ""},
		{"a_b_c", "ABC"},
		{"with3_digits4", "With3Digits4"},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			if got := snakeToCamel(tt.in); got != tt.want {
				t.Errorf("snakeToCamel(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

// fakeChildOutput is the canned searchcore.Output the fake child workflow
// returns in dispatcher happy-path tests.
func fakeChildOutput() searchcore.Output {
	return searchcore.Output{
		Summary:       "child-summary",
		StoppedReason: "iterations_complete",
	}
}

func TestStrategyDispatchWorkflow(t *testing.T) {
	childOK := func(ctx workflow.Context, in searchcore.Input) (searchcore.Output, error) {
		return fakeChildOutput(), nil
	}
	childErr := func(ctx workflow.Context, in searchcore.Input) (searchcore.Output, error) {
		return searchcore.Output{}, errors.New("child exploded")
	}

	tests := []struct {
		name          string
		in            DispatchInput
		registerChild map[string]func(workflow.Context, searchcore.Input) (searchcore.Output, error)
		wantErr       string
		wantSummary   string
	}{
		{
			name:    "empty strategy id errors immediately",
			in:      DispatchInput{},
			wantErr: "StrategyID required",
		},
		{
			name: "happy path round-trips child output",
			in: DispatchInput{
				StrategyID: "fake_ok",
				StrategyIn: searchcore.Input{Question: "q", QuestionID: uuid.New()},
			},
			registerChild: map[string]func(workflow.Context, searchcore.Input) (searchcore.Output, error){
				"Strategy_FakeOkWorkflow": childOK,
			},
			wantSummary: "child-summary",
		},
		{
			name: "child failure propagates with strategy id",
			in: DispatchInput{
				StrategyID: "fake_err",
				StrategyIn: searchcore.Input{Question: "q", QuestionID: uuid.New()},
			},
			registerChild: map[string]func(workflow.Context, searchcore.Input) (searchcore.Output, error){
				"Strategy_FakeErrWorkflow": childErr,
			},
			wantErr: "fake_err",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var ts testsuite.WorkflowTestSuite
			env := ts.NewTestWorkflowEnvironment()
			env.RegisterWorkflowWithOptions(StrategyDispatchWorkflow, workflow.RegisterOptions{Name: WorkflowStrategyDispatch})
			for name, fn := range tt.registerChild {
				env.RegisterWorkflowWithOptions(fn, workflow.RegisterOptions{Name: name})
			}

			env.ExecuteWorkflow(StrategyDispatchWorkflow, tt.in)

			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}
			err := env.GetWorkflowError()
			if tt.wantErr != "" {
				if err == nil {
					t.Fatalf("want error containing %q, got nil", tt.wantErr)
				}
				if !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error %q does not contain %q", err.Error(), tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected workflow error: %v", err)
			}
			var out DispatchOutput
			if err := env.GetWorkflowResult(&out); err != nil {
				t.Fatalf("GetWorkflowResult: %v", err)
			}
			if out.StrategyOut.Summary != tt.wantSummary {
				t.Errorf("Summary = %q, want %q", out.StrategyOut.Summary, tt.wantSummary)
			}
			if out.ElapsedMs < 0 {
				t.Errorf("ElapsedMs = %d, want >= 0", out.ElapsedMs)
			}
		})
	}
}

// Note: dispatching to an UNregistered child workflow is not covered here —
// the Temporal test environment panics on unknown workflow types instead of
// returning the not-found error a real server would produce.

// registerStrategyActivities registers fake implementations of every
// activity name the workflow-side Deps (deps.go) execute: CallLLM,
// AdapterSearch, AdapterFetch, QueryMemory, WriteClaimBatch. Each fake
// records its invocation count into counters.
type activityCounters struct {
	llmCalls     int
	searchCalls  int
	fetchCalls   int
	memoryCalls  int
	batchWrites  int
	batchClaims  int
	searchedByID map[string]int
}

func registerStrategyActivities(env *testsuite.TestWorkflowEnvironment, c *activityCounters) {
	c.searchedByID = map[string]int{}

	env.RegisterActivityWithOptions(func(ctx context.Context, req llmclient.ChatRequest) (llmclient.ChatResponse, error) {
		c.llmCalls++
		return llmclient.ChatResponse{
			Text: "SYNTHESIS:\nsynthesized answer [1]\n\nNEXT_QUERY:\nfollow-up query [1]\n",
		}, nil
	}, activity.RegisterOptions{Name: "CallLLM"})

	env.RegisterActivityWithOptions(func(ctx context.Context, in struct {
		AdapterID string
		Query     string
		N         int
	}) (struct{ Hits []searchcore.AdapterHit }, error) {
		c.searchCalls++
		c.searchedByID[in.AdapterID]++
		return struct{ Hits []searchcore.AdapterHit }{Hits: []searchcore.AdapterHit{
			{URL: "https://example.com/1", Title: "hit-1", Snippet: "snippet one", Trust: 0.7},
			{URL: "https://example.com/2", Title: "hit-2", Snippet: "snippet two", Trust: 0.5},
		}}, nil
	}, activity.RegisterOptions{Name: "AdapterSearch"})

	env.RegisterActivityWithOptions(func(ctx context.Context, in struct {
		AdapterID string
		URL       string
	}) (struct{ Content searchcore.AdapterContent }, error) {
		c.fetchCalls++
		return struct{ Content searchcore.AdapterContent }{}, nil
	}, activity.RegisterOptions{Name: "AdapterFetch"})

	env.RegisterActivityWithOptions(func(ctx context.Context, in struct {
		Domain string
		TopK   int
	}) (struct {
		Context    string
		SnippetIDs []int64
	}, error) {
		c.memoryCalls++
		return struct {
			Context    string
			SnippetIDs []int64
		}{}, nil
	}, activity.RegisterOptions{Name: "QueryMemory"})

	env.RegisterActivityWithOptions(func(ctx context.Context, b map[string]any) (struct {
		InsertedClaims   int
		InsertedEvidence int
		InsertedEdges    int
	}, error) {
		c.batchWrites++
		if claims, ok := b["Claims"].([]any); ok {
			c.batchClaims += len(claims)
		}
		return struct {
			InsertedClaims   int
			InsertedEvidence int
			InsertedEdges    int
		}{}, nil
	}, activity.RegisterOptions{Name: "WriteClaimBatch"})
}

// TestStrategyWorkflows_EndToEnd runs each per-strategy child workflow
// through the Temporal test environment with all leaf activities mocked,
// asserting that the wrapper wires Deps correctly (activities actually
// get invoked) and that the strategy output survives the round-trip.
func TestStrategyWorkflows_EndToEnd(t *testing.T) {
	tests := []struct {
		name       string
		wfName     string
		wf         any
		minLLM     int
		minSearch  int
		minBatches int
	}{
		{
			name:       "iterative_refinement",
			wfName:     "Strategy_IterativeRefinementWorkflow",
			wf:         Strategy_IterativeRefinementWorkflow,
			minLLM:     1,
			minSearch:  1,
			minBatches: 1,
		},
		{
			name:      "dual_confidence_with_rejection",
			wfName:    "Strategy_DualConfidenceWithRejectionWorkflow",
			wf:        Strategy_DualConfidenceWithRejectionWorkflow,
			minLLM:    1,
			minSearch: 1,
		},
		{
			name:      "parallel_constrained",
			wfName:    "Strategy_ParallelConstrainedWorkflow",
			wf:        Strategy_ParallelConstrainedWorkflow,
			minLLM:    1,
			minSearch: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var ts testsuite.WorkflowTestSuite
			env := ts.NewTestWorkflowEnvironment()
			env.RegisterWorkflowWithOptions(tt.wf, workflow.RegisterOptions{Name: tt.wfName})
			var c activityCounters
			registerStrategyActivities(env, &c)

			in := searchcore.Input{
				RunID:      uuid.New(),
				QuestionID: uuid.New(),
				Question:   "what is the airspeed of an unladen swallow?",
				Mode:       searchcore.ModeFresh,
				// Small budget keeps iteration counts low so the test
				// finishes fast; every strategy honors MaxAdapterCalls.
				Budget: searchcore.Budget{MaxAdapterCalls: 3},
			}
			env.ExecuteWorkflow(tt.wfName, in)

			if !env.IsWorkflowCompleted() {
				t.Fatal("workflow did not complete")
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("workflow error: %v", err)
			}
			var out searchcore.Output
			if err := env.GetWorkflowResult(&out); err != nil {
				t.Fatalf("GetWorkflowResult: %v", err)
			}
			if out.StoppedReason == "" {
				t.Error("StoppedReason empty; want a terminal reason")
			}
			if c.llmCalls < tt.minLLM {
				t.Errorf("CallLLM invoked %d times, want >= %d", c.llmCalls, tt.minLLM)
			}
			if c.searchCalls < tt.minSearch {
				t.Errorf("AdapterSearch invoked %d times, want >= %d", c.searchCalls, tt.minSearch)
			}
			if c.batchWrites < tt.minBatches {
				t.Errorf("WriteClaimBatch invoked %d times, want >= %d", c.batchWrites, tt.minBatches)
			}
		})
	}
}

// TestDispatchThroughToStrategy exercises the full path the production
// caller takes: StrategyDispatchWorkflow → child strategy workflow →
// mocked leaf activities.
func TestDispatchThroughToStrategy(t *testing.T) {
	var ts testsuite.WorkflowTestSuite
	env := ts.NewTestWorkflowEnvironment()
	env.RegisterWorkflowWithOptions(StrategyDispatchWorkflow, workflow.RegisterOptions{Name: WorkflowStrategyDispatch})
	env.RegisterWorkflowWithOptions(Strategy_IterativeRefinementWorkflow, workflow.RegisterOptions{Name: "Strategy_IterativeRefinementWorkflow"})
	var c activityCounters
	registerStrategyActivities(env, &c)

	env.ExecuteWorkflow(StrategyDispatchWorkflow, DispatchInput{
		StrategyID: "iterative_refinement",
		StrategyIn: searchcore.Input{
			RunID:      uuid.New(),
			QuestionID: uuid.New(),
			Question:   "q",
			Budget:     searchcore.Budget{MaxAdapterCalls: 3},
		},
	})

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow error: %v", err)
	}
	var out DispatchOutput
	if err := env.GetWorkflowResult(&out); err != nil {
		t.Fatalf("GetWorkflowResult: %v", err)
	}
	if out.StrategyOut.StoppedReason == "" {
		t.Error("StoppedReason empty after dispatch round-trip")
	}
	if c.llmCalls == 0 {
		t.Error("dispatch never reached the strategy's LLM activity")
	}
}
