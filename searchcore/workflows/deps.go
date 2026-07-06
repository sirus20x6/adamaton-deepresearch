package workflows

import (
	"context"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/sirupsen/logrus"
	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/sink"
)

// newWorkflowDeps builds a searchcore.Deps with closures over wfCtx for
// each activity-backed interface. Reused by every per-strategy workflow.
// Keep this helper short — it's the Temporal/strategy bridge.
//
// Originally introduced alongside Strategy_IterativeRefinementWorkflow in
// B.5a; lifted into its own file in B.5b so each per-strategy workflow file
// stays focused on its own strategy and doesn't import helpers from a sibling
// strategy's file.
func newWorkflowDeps(wfCtx workflow.Context) searchcore.Deps {
	// Every ExecuteActivity issued through the Deps closures needs a
	// StartToClose (or ScheduleToClose) timeout, or Temporal rejects the
	// command with InvalidArgument. The per-strategy workflows call
	// newWorkflowDeps directly off their child-workflow context, which
	// inherits no activity options across the workflow boundary — so set
	// defaults here (surfaced by the workflows testsuite tests; production
	// would fail identically on the first leaf activity call).
	wfCtx = workflow.WithActivityOptions(wfCtx, workflow.ActivityOptions{
		StartToCloseTimeout: 5 * time.Minute,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	})
	return searchcore.Deps{
		LLM:      &wfLLMRunner{wfCtx: wfCtx},
		Adapters: &wfAdapterSet{wfCtx: wfCtx},
		Sink:     sink.NewPg(sink.NewFlusherForWorkflow(wfCtx)),
		Skills:   &wfSkillsClient{wfCtx: wfCtx},
		Memory:   &wfMemoryReader{wfCtx: wfCtx},
		Logger:   logrus.New(), // workflow log lines go via workflow.GetLogger; strategy logging via logrus is fine for non-replay-sensitive debug
	}
}

// wfLLMRunner wraps ActCallLLM (nano-research's existing LLM activity).
type wfLLMRunner struct{ wfCtx workflow.Context }

func (l *wfLLMRunner) Complete(_ context.Context, req llmclient.ChatRequest) (llmclient.ChatResponse, error) {
	var resp llmclient.ChatResponse
	err := workflow.ExecuteActivity(l.wfCtx, "CallLLM", req).Get(l.wfCtx, &resp)
	return resp, err
}

// wfAdapterSet wraps the AdapterSearch / AdapterFetch activities from B.4.
type wfAdapterSet struct{ wfCtx workflow.Context }

func (a *wfAdapterSet) Has(adapterID string) bool {
	// Without a round-trip we can't ask the worker. Strategies should
	// assume registered adapters exist; the activity will error cleanly
	// if not.
	return true
}

func (a *wfAdapterSet) Search(_ context.Context, adapterID, query string, n int) ([]searchcore.AdapterHit, error) {
	var out struct{ Hits []searchcore.AdapterHit }
	err := workflow.ExecuteActivity(a.wfCtx, "AdapterSearch", struct {
		AdapterID string
		Query     string
		N         int
	}{adapterID, query, n}).Get(a.wfCtx, &out)
	return out.Hits, err
}

func (a *wfAdapterSet) Fetch(_ context.Context, adapterID, url string) (searchcore.AdapterContent, error) {
	var out struct{ Content searchcore.AdapterContent }
	err := workflow.ExecuteActivity(a.wfCtx, "AdapterFetch", struct {
		AdapterID string
		URL       string
	}{adapterID, url}).Get(a.wfCtx, &out)
	return out.Content, err
}

// wfSkillsClient: stub for Phase B — skills-rae compile not yet wired.
type wfSkillsClient struct{ wfCtx workflow.Context }

func (s *wfSkillsClient) Compile(_ context.Context, _ string, _ int, _ int) (string, error) {
	return "", nil
}

// wfMemoryReader wraps ActQueryMemory + (Phase B.7) ActQueryMemoryByEmbedding.
type wfMemoryReader struct{ wfCtx workflow.Context }

func (m *wfMemoryReader) Query(_ context.Context, domain string, topK int) ([]searchcore.MemoryInsight, error) {
	var out struct {
		Context    string
		SnippetIDs []int64
	}
	err := workflow.ExecuteActivity(m.wfCtx, "QueryMemory", struct {
		Domain string
		TopK   int
	}{domain, topK}).Get(m.wfCtx, &out)
	if err != nil {
		return nil, err
	}
	// The existing QueryMemory activity returns a formatted context block,
	// not raw snippets. For Phase B.7, MemoryReader will switch to a
	// structured-return shape. For B.5a we fake it with a single insight.
	if out.Context == "" {
		return nil, nil
	}
	return []searchcore.MemoryInsight{{
		Title:  "memory-context",
		Body:   out.Context,
		Domain: domain,
	}}, nil
}

func (m *wfMemoryReader) QueryByEmbedding(_ context.Context, _ []float32, _ int) ([]searchcore.MemoryInsight, error) {
	// B.7 wires the real embedding query. Return empty for now.
	return nil, nil
}
