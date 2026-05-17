package strategies

import (
	"context"
	"testing"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/sink"
)

// pcFakeLLM deterministic sequence:
//
//	1. decompose          → "Q1\nQ2\nQ3"
//	2. sub-answer Q1      → "ans-1"
//	3. sub-answer Q2      → "ans-2"
//	4. sub-answer Q3      → "ans-3"
//	5. combined synthesis → "combined-synth"
type pcFakeLLM struct{ calls int }

func (f *pcFakeLLM) Complete(_ context.Context, _ llmclient.ChatRequest) (llmclient.ChatResponse, error) {
	f.calls++
	switch f.calls {
	case 1:
		return llmclient.ChatResponse{Text: "Q1 alpha beta\nQ2 gamma delta\nQ3 epsilon zeta"}, nil
	case 2:
		return llmclient.ChatResponse{Text: "ans-1"}, nil
	case 3:
		return llmclient.ChatResponse{Text: "ans-2"}, nil
	case 4:
		return llmclient.ChatResponse{Text: "ans-3"}, nil
	case 5:
		return llmclient.ChatResponse{Text: "combined-synth"}, nil
	}
	return llmclient.ChatResponse{Text: "unused"}, nil
}

// pcFakeAdapters returns 2 hits per Search.
type pcFakeAdapters struct{}

func (pcFakeAdapters) Has(_ string) bool { return true }
func (pcFakeAdapters) Search(_ context.Context, _, query string, _ int) ([]searchcore.AdapterHit, error) {
	return []searchcore.AdapterHit{
		{URL: "https://example.com/" + query + "/a", Title: "hit-a", Snippet: "snippet-a for " + query, Trust: 0.5},
		{URL: "https://example.com/" + query + "/b", Title: "hit-b", Snippet: "snippet-b for " + query, Trust: 0.6},
	}, nil
}
func (pcFakeAdapters) Fetch(_ context.Context, _, _ string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{}, nil
}

func TestParallelConstrained(t *testing.T) {
	s := ParallelConstrained{}
	if s.ID() != "parallel_constrained" {
		t.Fatalf("ID() = %q", s.ID())
	}
	if len(s.QuestionClass()) == 0 {
		t.Errorf("QuestionClass() empty")
	}

	memSink := sink.New()
	llm := &pcFakeLLM{}
	deps := searchcore.Deps{LLM: llm, Adapters: pcFakeAdapters{}, Sink: memSink}
	in := searchcore.Input{
		RunID:      uuid.New(),
		QuestionID: uuid.New(),
		Question:   "what is the airspeed of an unladen swallow?",
		Mode:       searchcore.ModeFresh,
		Budget:     searchcore.Budget{MaxAdapterCalls: 9},
	}
	out, err := s.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run: %v", err)
	}

	// 1 decompose + 3 sub-answers + 1 combined = 5 LLM calls.
	if llm.calls != 5 {
		t.Errorf("LLM calls = %d, want 5", llm.calls)
	}
	// 3 sub-question claims + 1 combined = 4.
	if got := len(memSink.Claims); got != 4 {
		t.Fatalf("Claims = %d, want 4", got)
	}
	// Bidirectional edges: 3 elaborates (combined→child) + 3 derives_from (child→combined) = 6.
	if got := len(memSink.Edges); got != 6 {
		t.Fatalf("Edges = %d, want 6", got)
	}
	// 3 sub-Qs × 2 hits = 6 evidence rows; combined claim has no direct evidence.
	if got := len(memSink.Evidence); got != 6 {
		t.Errorf("Evidence = %d, want 6", got)
	}
	if memSink.Flushes != 1 {
		t.Errorf("Flushes = %d, want 1", memSink.Flushes)
	}
	if out.Summary != "combined-synth" {
		t.Errorf("Summary = %q, want combined-synth", out.Summary)
	}
	if out.StoppedReason != "constraints_complete" {
		t.Errorf("StoppedReason = %q", out.StoppedReason)
	}
	if got := len(out.ClaimIDs); got != 4 {
		t.Errorf("ClaimIDs = %d, want 4", got)
	}
	if got := len(out.SourcesUsed); got != 3 {
		t.Errorf("SourcesUsed = %d, want 3", got)
	}

	// First 3 claims are sub-question answers (in fixed order); 4th is combined.
	for i, want := range []string{"ans-1", "ans-2", "ans-3"} {
		if memSink.Claims[i].Text != want {
			t.Errorf("Claims[%d].Text = %q, want %q", i, memSink.Claims[i].Text, want)
		}
		if memSink.Claims[i].NSources != 2 {
			t.Errorf("Claims[%d].NSources = %d, want 2", i, memSink.Claims[i].NSources)
		}
	}
	combined := memSink.Claims[3]
	if combined.Text != "combined-synth" {
		t.Errorf("combined.Text = %q", combined.Text)
	}
	// Combined NSources = sum of sub-Q hits (3×2 = 6).
	if combined.NSources != 6 {
		t.Errorf("combined.NSources = %d, want 6", combined.NSources)
	}
	for i, c := range memSink.Claims {
		if c.StrategyID != "parallel_constrained" {
			t.Errorf("Claims[%d].StrategyID = %q", i, c.StrategyID)
		}
		if c.RunID != in.RunID || c.QuestionID != in.QuestionID {
			t.Errorf("Claims[%d] run/question mismatch", i)
		}
		if c.Mode != searchcore.ModeFresh {
			t.Errorf("Claims[%d].Mode = %v, want ModeFresh", i, c.Mode)
		}
	}

	// Edge structure: elaborates (combined→child) and derives_from (child→combined).
	combinedID := combined.ID
	childIDSet := map[uuid.UUID]struct{}{
		memSink.Claims[0].ID: {}, memSink.Claims[1].ID: {}, memSink.Claims[2].ID: {},
	}
	elaborates, derivesFrom := 0, 0
	elabDsts, derivSrcs := map[uuid.UUID]struct{}{}, map[uuid.UUID]struct{}{}
	for i, e := range memSink.Edges {
		switch e.Kind {
		case searchcore.EdgeElaborates:
			elaborates++
			if e.SrcClaimID != combinedID {
				t.Errorf("Edges[%d] elaborates Src != combined", i)
			}
			if _, ok := childIDSet[e.DstClaimID]; !ok {
				t.Errorf("Edges[%d] elaborates Dst not in child set", i)
			}
			elabDsts[e.DstClaimID] = struct{}{}
		case searchcore.EdgeDerivesFrom:
			derivesFrom++
			if e.DstClaimID != combinedID {
				t.Errorf("Edges[%d] derives_from Dst != combined", i)
			}
			if _, ok := childIDSet[e.SrcClaimID]; !ok {
				t.Errorf("Edges[%d] derives_from Src not in child set", i)
			}
			derivSrcs[e.SrcClaimID] = struct{}{}
		default:
			t.Errorf("Edges[%d].Kind = %q", i, e.Kind)
		}
	}
	if elaborates != 3 || derivesFrom != 3 {
		t.Errorf("edge counts: elaborates=%d derives_from=%d, want 3,3", elaborates, derivesFrom)
	}
	if len(elabDsts) != 3 || len(derivSrcs) != 3 {
		t.Errorf("edges did not cover all 3 children: elabDsts=%d derivSrcs=%d", len(elabDsts), len(derivSrcs))
	}

	// Every evidence row binds to a sub-question claim (not the combined).
	for i, e := range memSink.Evidence {
		if _, ok := childIDSet[e.ClaimID]; !ok {
			t.Errorf("Evidence[%d].ClaimID not in child set", i)
		}
		if e.SourceID != "searxng" {
			t.Errorf("Evidence[%d].SourceID = %q", i, e.SourceID)
		}
	}
}
