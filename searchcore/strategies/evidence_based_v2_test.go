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

// ebv2FakeLLM cycles through a deterministic stance sequence so each hit's
// judgement is reproducible:
//
//	1. support  claim-A
//	2. contradict claim-A   ← drives the (contradicts) snippet prefix
//	3. support  claim-B
//	4. support  claim-A
//	5. support  claim-B
//
// Five calls produce five non-irrelevant judgements, mapping 1:1 onto the
// fixture's 5 hits (3 searxng + 2 arxiv). The cycle deliberately avoids
// "irrelevant" so the test can assert Evidence count == #hits == 5 (the
// strategy drops irrelevant hits; a separate sub-test exercises that path).
type ebv2FakeLLM struct{ calls int }

func (f *ebv2FakeLLM) Complete(_ context.Context, _ llmclient.ChatRequest) (llmclient.ChatResponse, error) {
	f.calls++
	switch f.calls {
	case 1:
		return llmclient.ChatResponse{Text: "STANCE: support\nCLAIM: claim-A", TraceID: uuid.Nil}, nil
	case 2:
		return llmclient.ChatResponse{Text: "STANCE: contradict\nCLAIM: claim-A", TraceID: uuid.Nil}, nil
	case 3:
		return llmclient.ChatResponse{Text: "STANCE: support\nCLAIM: claim-B", TraceID: uuid.Nil}, nil
	case 4:
		return llmclient.ChatResponse{Text: "STANCE: support\nCLAIM: claim-A", TraceID: uuid.Nil}, nil
	case 5:
		return llmclient.ChatResponse{Text: "STANCE: support\nCLAIM: claim-B", TraceID: uuid.Nil}, nil
	}
	// Defensive — the strategy only iterates len(allHits) so this branch
	// should never fire under the fixture.
	return llmclient.ChatResponse{Text: "STANCE: irrelevant\nCLAIM:", TraceID: uuid.Nil}, nil
}

// ebv2FakeAdapters returns 3 hits for "searxng" and 2 hits for "arxiv".
// URLs are adapter-prefixed so dedupe-by-URL leaves all 5 hits in the pool.
type ebv2FakeAdapters struct{}

func (ebv2FakeAdapters) Has(_ string) bool { return true }

func (ebv2FakeAdapters) Search(_ context.Context, adapterID, query string, n int) ([]searchcore.AdapterHit, error) {
	switch adapterID {
	case "searxng":
		return []searchcore.AdapterHit{
			{URL: "https://searxng.example.com/a", Title: "sx-a", Snippet: "sx-snippet-a for " + query, Trust: 0.4},
			{URL: "https://searxng.example.com/b", Title: "sx-b", Snippet: "sx-snippet-b for " + query, Trust: 0.5},
			{URL: "https://searxng.example.com/c", Title: "sx-c", Snippet: "sx-snippet-c for " + query, Trust: 0.6},
		}, nil
	case "arxiv":
		return []searchcore.AdapterHit{
			{URL: "https://arxiv.org/abs/1", Title: "ax-1", Snippet: "ax-snippet-1 for " + query, Trust: 0.7},
			{URL: "https://arxiv.org/abs/2", Title: "ax-2", Snippet: "ax-snippet-2 for " + query, Trust: 0.8},
		}, nil
	}
	return nil, nil
}

func (ebv2FakeAdapters) Fetch(_ context.Context, _ string, _ string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{}, nil
}

func TestEvidenceBasedV2(t *testing.T) {
	s := EvidenceBasedV2{}

	if s.ID() != "evidence_based_v2" {
		t.Fatalf("ID() = %q, want %q", s.ID(), "evidence_based_v2")
	}
	if got := s.QuestionClass(); len(got) == 0 {
		t.Errorf("QuestionClass() empty")
	}

	memSink := sink.New()
	llm := &ebv2FakeLLM{}
	deps := searchcore.Deps{
		LLM:      llm,
		Adapters: ebv2FakeAdapters{},
		Sink:     memSink,
	}

	in := searchcore.Input{
		RunID:      uuid.New(),
		QuestionID: uuid.New(),
		Question:   "what is the airspeed of an unladen swallow?",
		Mode:       searchcore.ModeFresh,
		Budget:     searchcore.Budget{MaxAdapterCalls: 10},
	}

	out, err := s.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	// 5 hits → 5 LLM calls; 2 canonical claims (A: judg 1,2,4 / B: judg 3,5);
	// 5 evidence rows total; one Flush at end.
	if llm.calls != 5 {
		t.Errorf("LLM calls = %d, want 5", llm.calls)
	}
	if got, want := len(memSink.Claims), 2; got != want {
		t.Fatalf("len(Claims) = %d, want %d", got, want)
	}
	if got, want := len(memSink.Evidence), 5; got != want {
		t.Errorf("len(Evidence) = %d, want %d", got, want)
	}
	if memSink.Flushes != 1 {
		t.Errorf("Flushes = %d, want 1", memSink.Flushes)
	}

	// Claims emit in group-first-seen order: claim-A (judg 1) then claim-B (judg 3).
	if memSink.Claims[0].Text != "claim-A" || memSink.Claims[1].Text != "claim-B" {
		t.Errorf("claim ordering = %q,%q want claim-A,claim-B", memSink.Claims[0].Text, memSink.Claims[1].Text)
	}
	if memSink.Claims[0].NSources != 3 || memSink.Claims[1].NSources != 2 {
		t.Errorf("NSources = %d,%d want 3,2", memSink.Claims[0].NSources, memSink.Claims[1].NSources)
	}

	// "(contradicts) " prefix marks the one CONTRADICT-stance evidence row
	// (Phase B Evidence has no stance column, so polarity is preserved in-band).
	contradictPrefixed := 0
	for _, e := range memSink.Evidence {
		if strings.HasPrefix(e.Snippet, "(contradicts) ") {
			contradictPrefixed++
		}
	}
	if contradictPrefixed != 1 {
		t.Errorf("contradict-prefixed evidence rows = %d, want 1", contradictPrefixed)
	}

	if got, want := len(out.SourcesUsed), 2; got != want {
		t.Fatalf("len(SourcesUsed) = %d, want %d", got, want)
	}
	wantNHits := map[string]int{"searxng": 3, "arxiv": 2}
	for _, su := range out.SourcesUsed {
		if want, ok := wantNHits[su.SourceID]; !ok || su.NHits != want {
			t.Errorf("SourcesUsed[%s].NHits = %d, want %d", su.SourceID, su.NHits, want)
		}
		delete(wantNHits, su.SourceID)
	}
	if len(wantNHits) != 0 {
		t.Errorf("SourcesUsed missing: %v", wantNHits)
	}

	if out.StoppedReason != "scan_complete" {
		t.Errorf("StoppedReason = %q, want scan_complete", out.StoppedReason)
	}
	if got, want := len(out.ClaimIDs), 2; got != want {
		t.Errorf("len(ClaimIDs) = %d, want %d", got, want)
	}
	if !strings.Contains(out.Summary, "Top claims") {
		t.Errorf("Summary = %q, want 'Top claims' prefix", out.Summary)
	}

	// Run/question/mode/strategy propagation on every claim.
	for i, c := range memSink.Claims {
		if c.StrategyID != "evidence_based_v2" || c.RunID != in.RunID ||
			c.QuestionID != in.QuestionID || c.Mode != searchcore.ModeFresh {
			t.Errorf("Claims[%d] propagation mismatch: %+v", i, c)
		}
	}

	// Every evidence row binds to an emitted claim and a known source.
	claimIDSet := map[uuid.UUID]struct{}{}
	for _, c := range memSink.Claims {
		claimIDSet[c.ID] = struct{}{}
	}
	for i, e := range memSink.Evidence {
		if _, ok := claimIDSet[e.ClaimID]; !ok {
			t.Errorf("Evidence[%d].ClaimID not in claim set", i)
		}
		if e.SourceID != "searxng" && e.SourceID != "arxiv" {
			t.Errorf("Evidence[%d].SourceID = %q, want searxng|arxiv", i, e.SourceID)
		}
	}
}

func TestEBV2ParseResponse(t *testing.T) {
	cases := []struct {
		name             string
		in               string
		wantStance       string
		wantClaim        string
	}{
		{"clean_support", "STANCE: support\nCLAIM: alpha beta", "support", "alpha beta"},
		{"clean_contradict", "STANCE: contradict\nCLAIM: x", "contradict", "x"},
		{"irrelevant_drops_claim", "STANCE: irrelevant\nCLAIM: anything", "irrelevant", ""},
		{"case_insensitive", "STANCE: SUPPORT\nCLAIM: hello", "support", "hello"},
		{"trailing_noise", "STANCE: support | strong\nCLAIM: hello", "support", "hello"},
		{"claim_on_next_line", "STANCE: support\nCLAIM:\nthe real claim", "support", "the real claim"},
		{"unparseable", "I am a confused language model", "irrelevant", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stance, claim := parseEBV2Response(tc.in)
			if stance != tc.wantStance || claim != tc.wantClaim {
				t.Errorf("got (%q,%q), want (%q,%q)", stance, claim, tc.wantStance, tc.wantClaim)
			}
		})
	}
}
