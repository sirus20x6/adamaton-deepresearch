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

// fakeLLM returns a canned SYNTHESIS:/NEXT_QUERY: response on every Complete.
// Per-iteration we vary the synthesis text by call count so the test can
// assert the running summary reflects the LAST iteration's synthesis.
type fakeLLM struct {
	calls int
}

func (f *fakeLLM) Complete(_ context.Context, _ llmclient.ChatRequest) (llmclient.ChatResponse, error) {
	f.calls++
	// Deterministic per-call text — assertions in the test are exact.
	text := "SYNTHESIS:\nsynthesis-" + itoa(f.calls) + "\n\nNEXT_QUERY:\nnext-query-" + itoa(f.calls) + "\n"
	return llmclient.ChatResponse{Text: text, TraceID: uuid.Nil}, nil
}

// fakeAdapters returns 2 hits per Search regardless of adapter/query. Fetch
// isn't exercised by iterative_refinement so it returns an empty Content.
type fakeAdapters struct{}

func (fakeAdapters) Has(_ string) bool { return true }

func (fakeAdapters) Search(_ context.Context, adapterID, query string, n int) ([]searchcore.AdapterHit, error) {
	return []searchcore.AdapterHit{
		{URL: "https://example.com/a", Title: "hit-a", Snippet: "snippet-a for " + query, Trust: 0.5},
		{URL: "https://example.com/b", Title: "hit-b", Snippet: "snippet-b for " + query, Trust: 0.6},
	}, nil
}

func (fakeAdapters) Fetch(_ context.Context, _ string, _ string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{}, nil
}

// itoa is a tiny std-free int-to-decimal-string helper. Avoids strconv import
// noise in the fixture.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

func TestIterativeRefinement(t *testing.T) {
	s := IterativeRefinement{}

	if s.ID() != "iterative_refinement" {
		t.Fatalf("ID() = %q, want %q", s.ID(), "iterative_refinement")
	}

	memSink := sink.New()
	llm := &fakeLLM{}
	deps := searchcore.Deps{
		LLM:      llm,
		Adapters: fakeAdapters{},
		Sink:     memSink,
	}

	in := searchcore.Input{
		RunID:      uuid.New(),
		QuestionID: uuid.New(),
		Question:   "what is the airspeed of an unladen swallow?",
		Mode:       searchcore.ModeFresh,
		Budget:     searchcore.Budget{MaxAdapterCalls: 6}, // → iterations = 2
	}

	out, err := s.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	// Iteration count assertion via LLM call count.
	if llm.calls != 2 {
		t.Errorf("expected 2 LLM calls (iterations=2), got %d", llm.calls)
	}

	// Sink contents — the pattern other 4 strategy ports will mirror.
	if got, want := len(memSink.Claims), 2; got != want {
		t.Errorf("len(Claims) = %d, want %d", got, want)
	}
	if got, want := len(memSink.Evidence), 4; got != want {
		t.Errorf("len(Evidence) = %d, want %d", got, want)
	}
	if got, want := memSink.Flushes, 1; got != want {
		t.Errorf("Flushes = %d, want %d", got, want)
	}

	// Output shape.
	if out.Summary != "synthesis-2" {
		t.Errorf("Summary = %q, want %q", out.Summary, "synthesis-2")
	}
	if out.StoppedReason != "iterations_complete" {
		t.Errorf("StoppedReason = %q, want %q", out.StoppedReason, "iterations_complete")
	}
	if got, want := len(out.ClaimIDs), 2; got != want {
		t.Errorf("len(ClaimIDs) = %d, want %d", got, want)
	}
	if got, want := len(out.SourcesUsed), 2; got != want {
		t.Errorf("len(SourcesUsed) = %d, want %d", got, want)
	}

	// Per-claim fields the next 4 ports will copy: strategy id, n_sources,
	// run/question linkage, mode propagation.
	for i, c := range memSink.Claims {
		if c.StrategyID != "iterative_refinement" {
			t.Errorf("Claims[%d].StrategyID = %q, want %q", i, c.StrategyID, "iterative_refinement")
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

	// Evidence rows point at a claim and carry the searxng source id.
	for i, e := range memSink.Evidence {
		if e.SourceID != "searxng" {
			t.Errorf("Evidence[%d].SourceID = %q, want %q", i, e.SourceID, "searxng")
		}
		if e.ClaimID == uuid.Nil {
			t.Errorf("Evidence[%d].ClaimID is uuid.Nil", i)
		}
	}
}
