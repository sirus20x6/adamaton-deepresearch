package strategies

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/sink"
)

// dualFakeLLM returns a deterministic sequence keyed on call count.
// Calls 1,2 (candidate 0 passes A,B): identical text → aligned (Jaccard=1).
// Calls 3,4 (candidate 1 passes A,B): disjoint vocabulary → divergent.
type dualFakeLLM struct{ calls int }

func (f *dualFakeLLM) Complete(_ context.Context, _ llmclient.ChatRequest) (llmclient.ChatResponse, error) {
	f.calls++
	switch f.calls {
	case 1, 2:
		return llmclient.ChatResponse{Text: "the airspeed of an unladen swallow is approximately eleven meters per second"}, nil
	case 3:
		return llmclient.ChatResponse{Text: "european swallows fly at roughly eleven meters per second"}, nil
	case 4:
		return llmclient.ChatResponse{Text: "no reliable measurement exists; the question is a Monty Python joke"}, nil
	}
	return llmclient.ChatResponse{Text: "unused"}, nil
}

// dualFakeAdapters returns 6 hits per Search so two candidate 3-hit windows
// fit (cand 0: hits[0:3], cand 1: hits[3:6]).
type dualFakeAdapters struct{}

func (dualFakeAdapters) Has(_ string) bool { return true }

func (dualFakeAdapters) Search(_ context.Context, _, query string, _ int) ([]searchcore.AdapterHit, error) {
	hits := make([]searchcore.AdapterHit, 0, 6)
	for i := 0; i < 6; i++ {
		hits = append(hits, searchcore.AdapterHit{
			URL: "https://example.com/" + itoa(i), Title: "hit-" + itoa(i),
			Snippet: "snippet-" + itoa(i) + " for " + query, Trust: 0.5,
		})
	}
	return hits, nil
}

func (dualFakeAdapters) Fetch(_ context.Context, _, _ string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{}, nil
}

func TestDualConfidence(t *testing.T) {
	s := DualConfidence{}
	if s.ID() != "dual_confidence_with_rejection" {
		t.Fatalf("ID() = %q", s.ID())
	}
	if len(s.QuestionClass()) == 0 {
		t.Errorf("QuestionClass() empty")
	}

	memSink := sink.New()
	llm := &dualFakeLLM{}
	deps := searchcore.Deps{LLM: llm, Adapters: dualFakeAdapters{}, Sink: memSink}
	in := searchcore.Input{
		RunID:      uuid.New(),
		QuestionID: uuid.New(),
		Question:   "what is the airspeed of an unladen swallow?",
		Mode:       searchcore.ModeFresh,
		Budget:     searchcore.Budget{MaxAdapterCalls: 6}, // → candidates = 2
	}
	out, err := s.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	// 2 candidates × 2 passes = 4 LLM calls.
	if llm.calls != 4 {
		t.Errorf("LLM calls = %d, want 4", llm.calls)
	}
	// Aligned pair (passes identical → no sibling claim) = 1 claim;
	// divergent pair = 2 claims; total = 3.
	if got := len(memSink.Claims); got != 3 {
		t.Errorf("Claims = %d, want 3", got)
	}
	// Aligned candidate: 3 evidence on 1 claim. Divergent: 3 per claim × 2
	// claims = 6. Total = 9.
	if got := len(memSink.Evidence); got != 9 {
		t.Errorf("Evidence = %d, want 9", got)
	}
	// Exactly one contradicts edge from the divergent candidate.
	if got := len(memSink.Edges); got != 1 {
		t.Fatalf("Edges = %d, want 1", got)
	}
	if k := memSink.Edges[0].Kind; k != searchcore.EdgeContradicts {
		t.Errorf("Edges[0].Kind = %q, want %q", k, searchcore.EdgeContradicts)
	}
	if memSink.Flushes != 1 {
		t.Errorf("Flushes = %d, want 1", memSink.Flushes)
	}
	if out.Summary == "" {
		t.Errorf("Summary empty")
	}
	if out.StoppedReason != "candidates_complete" {
		t.Errorf("StoppedReason = %q", out.StoppedReason)
	}
	if len(out.ClaimIDs) != 3 {
		t.Errorf("ClaimIDs = %d, want 3", len(out.ClaimIDs))
	}
	if len(out.SourcesUsed) != 1 {
		t.Errorf("SourcesUsed = %d, want 1", len(out.SourcesUsed))
	}

	// Strategy ID, run/question linkage, n_sources on every claim.
	for i, c := range memSink.Claims {
		if c.StrategyID != "dual_confidence_with_rejection" {
			t.Errorf("Claims[%d].StrategyID = %q", i, c.StrategyID)
		}
		if c.RunID != in.RunID || c.QuestionID != in.QuestionID {
			t.Errorf("Claims[%d] run/question mismatch", i)
		}
		if c.NSources != 3 {
			t.Errorf("Claims[%d].NSources = %d, want 3", i, c.NSources)
		}
	}
	// Aligned claim keeps input Mode; divergent claims forced to ModeFresh.
	// In this fixture all three modes are ModeFresh because input.Mode is
	// already ModeFresh — the spec-mandated invariant is just that the two
	// divergent claims are ModeFresh regardless of input.Mode (covered by
	// the explicit cast in resolveCandidate).
	for i, c := range memSink.Claims {
		if c.Mode != searchcore.ModeFresh {
			t.Errorf("Claims[%d].Mode = %v, want ModeFresh", i, c.Mode)
		}
	}
}

func TestJaccardAligned(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"the cat sat on the mat", "the cat sat on the mat", true},
		{"The Cat, sat on the MAT.", "the cat sat on the mat", true},
		{"alpha beta gamma", "delta epsilon zeta", false},
		{"", "anything", false},
	}
	for _, tc := range cases {
		if got := jaccardAligned(tc.a, tc.b, 0.6); got != tc.want {
			t.Errorf("jaccardAligned(%q,%q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
}
