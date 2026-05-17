package strategies

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/sink"
)

// iterdragFakeLLM cycles between two prompt templates by call ordinal.
//
// IterDRAG's LLM cadence inside Run is:
//
//	iter 0:               answer-only (1 call)
//	iter N>0:             next-question, then answer (2 calls)
//
// So with iterations=4 the sequence of calls is:
//
//	call 1: answer-0          → "synthesis-1"
//	call 2: next-question-1   → "sub-question 2 follow-up"
//	call 3: answer-1          → "synthesis-2"
//	call 4: next-question-2   → "sub-question 3 follow-up"
//	call 5: answer-2          → "synthesis-3"
//	call 6: next-question-3   → "sub-question 4 follow-up"
//	call 7: answer-3          → "synthesis-4"
//
// We don't switch on the prompt text — we switch on (call_index, parity)
// because the strategy's first call is always an answer call and every
// subsequent pair is (next-q, answer). This keeps the fixture aligned with
// the strategy's actual control flow.
type iterdragFakeLLM struct{ calls int }

func (f *iterdragFakeLLM) Complete(_ context.Context, _ llmclient.ChatRequest) (llmclient.ChatResponse, error) {
	f.calls++
	// call 1 is the root answer; thereafter calls alternate next-q, answer.
	// next-q calls have ordinals 2, 4, 6, ... ; answer calls have 1, 3, 5, 7.
	if f.calls == 1 || f.calls%2 == 1 {
		// answer call. Number it by the answer index: call 1 → 1, call 3 → 2, ...
		ai := (f.calls + 1) / 2
		return llmclient.ChatResponse{
			Text:    "synthesis-" + itoa(ai),
			TraceID: uuid.Nil,
		}, nil
	}
	// next-question call. Number it by the question index: call 2 → 2, call 4 → 3, ...
	qi := f.calls/2 + 1
	return llmclient.ChatResponse{
		Text:    "sub-question " + itoa(qi) + " follow-up?",
		TraceID: uuid.Nil,
	}, nil
}

// iterdragFakeAdapters returns 2 hits per Search, identical to the
// iterative_refinement test fixture. iterdrag only consults "searxng".
type iterdragFakeAdapters struct{}

func (iterdragFakeAdapters) Has(_ string) bool { return true }

func (iterdragFakeAdapters) Search(_ context.Context, _, query string, _ int) ([]searchcore.AdapterHit, error) {
	return []searchcore.AdapterHit{
		{URL: "https://example.com/a", Title: "hit-a", Snippet: "snippet-a for " + query, Trust: 0.5},
		{URL: "https://example.com/b", Title: "hit-b", Snippet: "snippet-b for " + query, Trust: 0.6},
	}, nil
}

func (iterdragFakeAdapters) Fetch(_ context.Context, _, _ string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{}, nil
}

func TestIterDrag(t *testing.T) {
	s := IterDrag{}

	if s.ID() != "iterdrag" {
		t.Fatalf("ID() = %q, want %q", s.ID(), "iterdrag")
	}
	if len(s.QuestionClass()) == 0 {
		t.Errorf("QuestionClass() empty")
	}

	memSink := sink.New()
	llm := &iterdragFakeLLM{}
	deps := searchcore.Deps{
		LLM:      llm,
		Adapters: iterdragFakeAdapters{},
		Sink:     memSink,
	}

	in := searchcore.Input{
		RunID:      uuid.New(),
		QuestionID: uuid.New(),
		Question:   "what is the airspeed of an unladen swallow?",
		Mode:       searchcore.ModeFresh,
		Budget:     searchcore.Budget{MaxAdapterCalls: 12}, // → iterations = 4
	}

	out, err := s.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	// 4 iterations:
	//   1 root  → 1 LLM call (answer)
	//   3 follow-ups × 2 LLM calls (next-q, answer) = 6
	//   total = 7 LLM calls
	if got, want := llm.calls, 7; got != want {
		t.Errorf("LLM calls = %d, want %d", got, want)
	}
	if got, want := len(memSink.Claims), 4; got != want {
		t.Fatalf("len(Claims) = %d, want %d", got, want)
	}
	// Chain of derives_from edges between consecutive claims = N-1 = 3.
	if got, want := len(memSink.Edges), 3; got != want {
		t.Fatalf("len(Edges) = %d, want %d", got, want)
	}
	// Evidence: 2 hits per iteration × 4 iterations = 8.
	if got, want := len(memSink.Evidence), 8; got != want {
		t.Errorf("len(Evidence) = %d, want %d", got, want)
	}
	if memSink.Flushes != 1 {
		t.Errorf("Flushes = %d, want 1", memSink.Flushes)
	}

	// Every edge is a derives_from edge.
	for i, e := range memSink.Edges {
		if e.Kind != searchcore.EdgeDerivesFrom {
			t.Errorf("Edges[%d].Kind = %q, want %q", i, e.Kind, searchcore.EdgeDerivesFrom)
		}
		if e.SrcClaimID == uuid.Nil || e.DstClaimID == uuid.Nil {
			t.Errorf("Edges[%d] has nil endpoints", i)
		}
		if e.SrcClaimID == e.DstClaimID {
			t.Errorf("Edges[%d] is a self-edge", i)
		}
	}

	// The edges form a chain: edge[i].Dst == claim[i].ID and edge[i].Src == claim[i+1].ID.
	for i := 0; i < len(memSink.Edges); i++ {
		wantSrc := memSink.Claims[i+1].ID
		wantDst := memSink.Claims[i].ID
		if memSink.Edges[i].SrcClaimID != wantSrc {
			t.Errorf("Edges[%d].SrcClaimID = %v, want claim[%d].ID = %v",
				i, memSink.Edges[i].SrcClaimID, i+1, wantSrc)
		}
		if memSink.Edges[i].DstClaimID != wantDst {
			t.Errorf("Edges[%d].DstClaimID = %v, want claim[%d].ID = %v",
				i, memSink.Edges[i].DstClaimID, i, wantDst)
		}
	}

	// Per-claim propagation: strategy id, n_sources, run/question linkage, mode.
	for i, c := range memSink.Claims {
		if c.StrategyID != "iterdrag" {
			t.Errorf("Claims[%d].StrategyID = %q, want %q", i, c.StrategyID, "iterdrag")
		}
		if c.RunID != in.RunID {
			t.Errorf("Claims[%d].RunID mismatch", i)
		}
		if c.QuestionID != in.QuestionID {
			t.Errorf("Claims[%d].QuestionID mismatch", i)
		}
		if c.Mode != searchcore.ModeFresh {
			t.Errorf("Claims[%d].Mode = %v, want ModeFresh", i, c.Mode)
		}
		if c.NSources != 2 {
			t.Errorf("Claims[%d].NSources = %d, want 2", i, c.NSources)
		}
		if !strings.HasPrefix(c.Text, "synthesis-") {
			t.Errorf("Claims[%d].Text = %q, want synthesis-* prefix", i, c.Text)
		}
	}

	// Evidence rows bind to a known claim and carry the searxng source id.
	claimIDSet := map[uuid.UUID]struct{}{}
	for _, c := range memSink.Claims {
		claimIDSet[c.ID] = struct{}{}
	}
	for i, e := range memSink.Evidence {
		if _, ok := claimIDSet[e.ClaimID]; !ok {
			t.Errorf("Evidence[%d].ClaimID not in claim set", i)
		}
		if e.SourceID != "searxng" {
			t.Errorf("Evidence[%d].SourceID = %q, want %q", i, e.SourceID, "searxng")
		}
		if e.ClaimID == uuid.Nil {
			t.Errorf("Evidence[%d].ClaimID is uuid.Nil", i)
		}
	}

	// Output shape.
	if out.StoppedReason != "chain_complete" {
		t.Errorf("StoppedReason = %q, want chain_complete", out.StoppedReason)
	}
	if got, want := len(out.ClaimIDs), 4; got != want {
		t.Errorf("len(ClaimIDs) = %d, want %d", got, want)
	}
	if got, want := len(out.SourcesUsed), 4; got != want {
		t.Errorf("len(SourcesUsed) = %d, want %d", got, want)
	}
	if !strings.HasPrefix(out.Summary, "IterDRAG chain for:") {
		t.Errorf("Summary = %q, want 'IterDRAG chain for:' prefix", out.Summary)
	}
	if !strings.Contains(out.Summary, "synthesis-4") {
		t.Errorf("Summary missing last answer; got %q", out.Summary)
	}
}

func TestIterDragBudgetClamp(t *testing.T) {
	// MaxAdapterCalls=3 → iterations = 1 (root only, no follow-ups).
	s := IterDrag{}
	memSink := sink.New()
	llm := &iterdragFakeLLM{}
	deps := searchcore.Deps{LLM: llm, Adapters: iterdragFakeAdapters{}, Sink: memSink}
	in := searchcore.Input{
		RunID:      uuid.New(),
		QuestionID: uuid.New(),
		Question:   "single-iteration smoke test",
		Mode:       searchcore.ModeFresh,
		Budget:     searchcore.Budget{MaxAdapterCalls: 3},
	}
	if _, err := s.Run(context.Background(), in, deps); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got, want := len(memSink.Claims), 1; got != want {
		t.Errorf("Claims = %d, want %d", got, want)
	}
	// 1 root claim → no derives_from edges (need at least 2 claims for an edge).
	if got, want := len(memSink.Edges), 0; got != want {
		t.Errorf("Edges = %d, want %d", got, want)
	}
}
