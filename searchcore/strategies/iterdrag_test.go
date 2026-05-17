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
// iterative_refinement test fixture. Has reports only searxng so the
// r2g composition branch stays inert.
type iterdragFakeAdapters struct{}

func (iterdragFakeAdapters) Has(id string) bool { return id == "searxng" }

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

// iterdragCitingLLM is an LLM fixture that lets the test fully control
// citation output per answer call. answerCites[N] is the citation suffix
// appended to the N-th *answer* call (1-indexed). Next-question calls
// always produce a deterministic follow-up.
type iterdragCitingLLM struct {
	calls        int
	answerCites  map[int]string // 1-indexed by answer-call ordinal
	seenPrompts  []string       // every User prompt the LLM has seen
	answerCount  int            // counts answer calls only
}

func (f *iterdragCitingLLM) Complete(_ context.Context, req llmclient.ChatRequest) (llmclient.ChatResponse, error) {
	f.calls++
	f.seenPrompts = append(f.seenPrompts, req.User)
	// IterDRAG control flow: call 1 = answer; calls 2,4,6,... = next-q; calls 3,5,7,... = answer.
	isAnswer := f.calls == 1 || f.calls%2 == 1
	if !isAnswer {
		qi := f.calls/2 + 1
		return llmclient.ChatResponse{Text: "sub-question " + itoa(qi) + " follow-up?", TraceID: uuid.Nil}, nil
	}
	f.answerCount++
	cites := f.answerCites[f.answerCount]
	return llmclient.ChatResponse{
		Text:    "synthesis-" + itoa(f.answerCount) + " " + cites,
		TraceID: uuid.Nil,
	}, nil
}

// fiveHitAdaptersIterDrag returns 5 hits per Search so iterdrag orphan
// tests have room to vary which indices are cited. Uses query in the URL
// so multi-iter resurrection assertions can pin the right hit. Has
// reports only searxng — r2g composition has its own fixture.
type fiveHitAdaptersIterDrag struct{}

func (fiveHitAdaptersIterDrag) Has(id string) bool { return id == "searxng" }

func (fiveHitAdaptersIterDrag) Search(_ context.Context, _, query string, _ int) ([]searchcore.AdapterHit, error) {
	out := make([]searchcore.AdapterHit, 5)
	for i := 0; i < 5; i++ {
		out[i] = searchcore.AdapterHit{
			URL:     "https://example.com/" + itoa(i+1) + "/" + query,
			Title:   "hit-" + itoa(i+1),
			Snippet: "snippet-" + itoa(i+1) + " for " + query,
			Trust:   0.5,
		}
	}
	return out, nil
}

func (fiveHitAdaptersIterDrag) Fetch(_ context.Context, _, _ string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{}, nil
}

// TestIterDrag_OrphansCaptured: iter 0's root answer cites only [1] and
// [3] out of 5 fresh hits. Hits 2, 4, 5 should be captured as orphans
// tagged with strategy_id="iterdrag", captured_in_iter=0.
func TestIterDrag_OrphansCaptured(t *testing.T) {
	memSink := sink.New()
	llm := &iterdragCitingLLM{answerCites: map[int]string{1: "[1] [3]"}}
	deps := searchcore.Deps{LLM: llm, Adapters: fiveHitAdaptersIterDrag{}, Sink: memSink}
	in := searchcore.Input{
		RunID: uuid.New(), QuestionID: uuid.New(),
		Question: "q", Mode: searchcore.ModeFresh,
		Budget: searchcore.Budget{MaxAdapterCalls: 3}, // → iterations = 1 (root only)
	}

	if _, err := (IterDrag{}).Run(context.Background(), in, deps); err != nil {
		t.Fatalf("Run err: %v", err)
	}
	if got := len(memSink.Orphans); got != 3 {
		t.Fatalf("orphans = %d, want 3", got)
	}
	for _, o := range memSink.Orphans {
		if o.StrategyID != "iterdrag" {
			t.Errorf("orphan strategy_id = %q, want iterdrag", o.StrategyID)
		}
		if o.CapturedInIter != 0 {
			t.Errorf("orphan captured_in_iter = %d, want 0", o.CapturedInIter)
		}
	}
}

// TestIterDrag_OrphanResurrectionAcrossSubQuestions: iter 0 cites only
// [1]; carry the rest forward as orphans. Iter 1 (a different
// sub-question) cites [O1] — resurrecting one of iter 0's orphans
// despite the sub-question changing. This is the multi-hop case the
// paper specifically targets.
func TestIterDrag_OrphanResurrectionAcrossSubQuestions(t *testing.T) {
	memSink := sink.New()
	llm := &iterdragCitingLLM{answerCites: map[int]string{
		1: "[1]",
		2: "[O1] [2]",
	}}
	deps := searchcore.Deps{LLM: llm, Adapters: fiveHitAdaptersIterDrag{}, Sink: memSink}
	in := searchcore.Input{
		RunID: uuid.New(), QuestionID: uuid.New(),
		Question: "q", Mode: searchcore.ModeFresh,
		Budget: searchcore.Budget{MaxAdapterCalls: 6}, // → iterations = 2
	}

	if _, err := (IterDrag{}).Run(context.Background(), in, deps); err != nil {
		t.Fatalf("Run err: %v", err)
	}
	// Iter 0 (root, query="q") captures hits 2,3,4,5 → 4 orphans.
	// Iter 1 (sub-question 2, query is the follow-up text) captures hits
	// 1,3,4,5 (since "[2]" cites fresh hit 2) → 4 more orphans. Total 8.
	if got := len(memSink.Orphans); got != 8 {
		t.Fatalf("total orphans = %d, want 8", got)
	}
	var resurrected []searchcore.OrphanRow
	for _, o := range memSink.Orphans {
		if o.ResurrectedInIter != nil {
			resurrected = append(resurrected, o)
		}
	}
	if got := len(resurrected); got != 1 {
		t.Fatalf("resurrected count = %d, want 1", got)
	}
	if r := *resurrected[0].ResurrectedInIter; r != 1 {
		t.Errorf("resurrected_in_iter = %d, want 1", r)
	}
	// Resurrected orphan was captured in iter 0 from the root query "q".
	// orphanCarry order is the fresh-hits order minus the cited [1]:
	// positions 1..4 are hits 2,3,4,5. [O1] means the first carry, hit 2.
	if got := resurrected[0].Hit.URL; !strings.HasSuffix(got, "/2/q") {
		t.Errorf("resurrected hit URL = %q, want suffix /2/q", got)
	}
	if got := resurrected[0].CapturedInIter; got != 0 {
		t.Errorf("resurrected captured_in_iter = %d, want 0", got)
	}
}

// TestIterDrag_OrphanPromptInjection: iter 1's answer prompt must show
// the labelled orphan section with [O*] markers from iter 0's uncited
// hits, and the iter 0 prompt must NOT have the section (no priors).
func TestIterDrag_OrphanPromptInjection(t *testing.T) {
	memSink := sink.New()
	llm := &iterdragCitingLLM{answerCites: map[int]string{
		1: "[1]", // 4 orphans carry from iter 0
		2: "[1]",
	}}
	deps := searchcore.Deps{LLM: llm, Adapters: fiveHitAdaptersIterDrag{}, Sink: memSink}
	in := searchcore.Input{
		RunID: uuid.New(), QuestionID: uuid.New(),
		Question: "q", Mode: searchcore.ModeFresh,
		Budget: searchcore.Budget{MaxAdapterCalls: 6}, // → iterations = 2
	}

	if _, err := (IterDrag{}).Run(context.Background(), in, deps); err != nil {
		t.Fatalf("Run err: %v", err)
	}
	// Prompts seen (in order): answer-0, next-q-1, answer-1.
	if got := len(llm.seenPrompts); got != 3 {
		t.Fatalf("seenPrompts = %d, want 3", got)
	}
	iter0Answer := llm.seenPrompts[0]
	iter1Answer := llm.seenPrompts[2]

	if strings.Contains(iter0Answer, "Previously considered but unused") {
		t.Errorf("iter-0 answer prompt unexpectedly contains orphan section")
	}
	if !strings.Contains(iter1Answer, "Previously considered but unused") {
		t.Errorf("iter-1 answer prompt missing orphan section header")
	}
	for i := 1; i <= 4; i++ {
		if !strings.Contains(iter1Answer, "[O"+itoa(i)+"]") {
			t.Errorf("iter-1 answer prompt missing [O%d]", i)
		}
	}
}
