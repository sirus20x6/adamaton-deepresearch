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
// Has reports only searxng so the r2g composition branch in Run() stays
// inert in tests that don't explicitly opt into it.
type fakeAdapters struct{}

func (fakeAdapters) Has(id string) bool { return id == "searxng" }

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

	// Orphan-bridging baseline: with no citations in the canned LLM
	// response, every hit becomes an orphan. 2 hits × 2 iters = 4 rows;
	// none should be marked resurrected (no [O*] citations ever appear).
	if got, want := len(memSink.Orphans), 4; got != want {
		t.Errorf("len(Orphans) = %d, want %d", got, want)
	}
	for i, o := range memSink.Orphans {
		if o.ResurrectedInIter != nil {
			t.Errorf("Orphans[%d].ResurrectedInIter = %d, want nil", i, *o.ResurrectedInIter)
		}
		if o.StrategyID != "iterative_refinement" {
			t.Errorf("Orphans[%d].StrategyID = %q, want %q", i, o.StrategyID, "iterative_refinement")
		}
		if o.RunID != in.RunID {
			t.Errorf("Orphans[%d].RunID mismatch", i)
		}
	}
}

// citingLLM emits SYNTHESIS with [N] citations chosen by a per-call rule.
// Used to exercise orphan capture, carry-forward, and resurrection.
type citingLLM struct {
	calls int
	// citePerCall[N] is the bracketed citation slug used in call N (1-indexed).
	// "[1] [3]" cites fresh hits 1 and 3; "[O1]" cites carried orphan 1.
	citePerCall map[int]string
	// seenPrompts records every User prompt the LLM saw, for prompt regression
	// assertions.
	seenPrompts []string
}

func (f *citingLLM) Complete(_ context.Context, req llmclient.ChatRequest) (llmclient.ChatResponse, error) {
	f.calls++
	f.seenPrompts = append(f.seenPrompts, req.User)
	cites := f.citePerCall[f.calls]
	text := "SYNTHESIS:\nsynthesis-" + itoa(f.calls) + " " + cites + "\n\nNEXT_QUERY:\nnext-" + itoa(f.calls) + "\n"
	return llmclient.ChatResponse{Text: text, TraceID: uuid.Nil}, nil
}

// fiveHitAdapters returns 5 hits per Search so the test can vary which
// indices the LLM cites. Has reports only searxng — the r2g composition
// path is exercised by its own dedicated fixture.
type fiveHitAdapters struct{}

func (fiveHitAdapters) Has(id string) bool { return id == "searxng" }

func (fiveHitAdapters) Search(_ context.Context, _ string, query string, _ int) ([]searchcore.AdapterHit, error) {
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

func (fiveHitAdapters) Fetch(_ context.Context, _ string, _ string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{}, nil
}

// TestIterativeRefinement_OrphansCaptured: iter 1 cites only [1] and [3]
// out of 5 fresh hits. Hits 2, 4, 5 should become orphans tagged
// captured_in_iter=0.
func TestIterativeRefinement_OrphansCaptured(t *testing.T) {
	memSink := sink.New()
	llm := &citingLLM{citePerCall: map[int]string{1: "[1] [3]"}}
	deps := searchcore.Deps{LLM: llm, Adapters: fiveHitAdapters{}, Sink: memSink}
	in := searchcore.Input{
		RunID: uuid.New(), QuestionID: uuid.New(),
		Question: "q", Mode: searchcore.ModeFresh,
		Budget: searchcore.Budget{MaxAdapterCalls: 3}, // → iterations = 1
	}

	_, err := IterativeRefinement{}.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run err: %v", err)
	}

	if got := len(memSink.Orphans); got != 3 {
		t.Fatalf("orphans = %d, want 3 (hits 2,4,5)", got)
	}
	gotURLs := map[string]bool{}
	for _, o := range memSink.Orphans {
		if o.CapturedInIter != 0 {
			t.Errorf("orphan captured_in_iter = %d, want 0", o.CapturedInIter)
		}
		gotURLs[o.Hit.URL] = true
	}
	for _, wantTail := range []string{"/2/q", "/4/q", "/5/q"} {
		found := false
		for u := range gotURLs {
			if strings.HasSuffix(u, wantTail) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("missing orphan with URL suffix %q; got %v", wantTail, gotURLs)
		}
	}
}

// TestIterativeRefinement_OrphanResurrection: iter 1 cites only [1], so
// hits 2..5 carry forward. Iter 2 cites [O1] (resurrecting the first
// carried orphan) and [3] (a new fresh hit). MarkResurrected must stamp
// the iter-1 orphan whose hit corresponds to carry position 1.
func TestIterativeRefinement_OrphanResurrection(t *testing.T) {
	memSink := sink.New()
	llm := &citingLLM{citePerCall: map[int]string{
		1: "[1]",     // cite hit 1; carry [2,3,4,5] forward as orphans
		2: "[O1] [3]", // resurrect orphan 1 (URL ending /2/q) + cite fresh hit 3
	}}
	deps := searchcore.Deps{LLM: llm, Adapters: fiveHitAdapters{}, Sink: memSink}
	in := searchcore.Input{
		RunID: uuid.New(), QuestionID: uuid.New(),
		Question: "q", Mode: searchcore.ModeFresh,
		Budget: searchcore.Budget{MaxAdapterCalls: 6}, // → iterations = 2
	}

	_, err := IterativeRefinement{}.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run err: %v", err)
	}

	// Iter 1 captured 4 orphans (hits 2,3,4,5). Iter 2 captures 4 more
	// (hits 1,2,4,5 — fresh hit 3 was cited). Total 8.
	if got := len(memSink.Orphans); got != 8 {
		t.Fatalf("total orphans = %d, want 8", got)
	}

	// The iter-1 orphan whose URL suffix is /2/q (carry position 1, the
	// hit at index 2 in iter 1's fresh hits) should be resurrected with
	// stamp = 1 (iter index of the resurrecting call, 0-based).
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
	if got := resurrected[0].Hit.URL; !strings.HasSuffix(got, "/2/q") {
		t.Errorf("resurrected hit URL = %q, want suffix /2/q", got)
	}
	if r := resurrected[0].CapturedInIter; r != 0 {
		t.Errorf("resurrected captured_in_iter = %d, want 0", r)
	}
}

// TestIterativeRefinement_OrphanPromptInjection: iter 2's prompt must
// contain the labelled orphan section with [O1]..[Ok] entries derived
// from iter 1's uncited hits.
func TestIterativeRefinement_OrphanPromptInjection(t *testing.T) {
	memSink := sink.New()
	llm := &citingLLM{citePerCall: map[int]string{
		1: "[1]", // 4 orphans carry forward
		2: "[1]", // doesn't matter; we're checking iter-2's prompt
	}}
	deps := searchcore.Deps{LLM: llm, Adapters: fiveHitAdapters{}, Sink: memSink}
	in := searchcore.Input{
		RunID: uuid.New(), QuestionID: uuid.New(),
		Question: "q", Mode: searchcore.ModeFresh,
		Budget: searchcore.Budget{MaxAdapterCalls: 6}, // → iterations = 2
	}

	_, err := IterativeRefinement{}.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run err: %v", err)
	}

	if got := len(llm.seenPrompts); got != 2 {
		t.Fatalf("seenPrompts = %d, want 2", got)
	}
	iter2Prompt := llm.seenPrompts[1]
	if !strings.Contains(iter2Prompt, "Previously considered but unused") {
		t.Errorf("iter-2 prompt missing orphan section header; got: %s", iter2Prompt)
	}
	// Expect [O1], [O2], [O3], [O4] from iter 1's 4 uncited hits.
	for i := 1; i <= 4; i++ {
		marker := "[O" + itoa(i) + "]"
		if !strings.Contains(iter2Prompt, marker) {
			t.Errorf("iter-2 prompt missing %s", marker)
		}
	}
	// Iter-1 prompt MUST NOT contain the orphan section (no priors yet).
	if strings.Contains(llm.seenPrompts[0], "Previously considered but unused") {
		t.Errorf("iter-1 prompt unexpectedly contains orphan section")
	}
}

// TestParseCitedIndices covers the citation regex's tolerated forms.
func TestParseCitedIndices(t *testing.T) {
	cases := []struct {
		in   string
		want []string // sorted-ish set membership
	}{
		{"none here", nil},
		{"text [1] more [2]", []string{"1", "2"}},
		{"[1, 3]", []string{"1", "3"}},
		{"[1,3] and [O2]", []string{"1", "3", "O2"}},
		{"lowercase [o2]", []string{"O2"}},
		{"junk [abc] valid [4]", []string{"4"}},
		{"multi-digit [12] [O34]", []string{"12", "O34"}},
		{"[1] [1] dedupe", []string{"1"}},
	}
	for _, c := range cases {
		got := parseCitedIndices(c.in)
		if len(got) != len(c.want) {
			t.Errorf("%q: got %d entries (%v), want %d (%v)", c.in, len(got), got, len(c.want), c.want)
			continue
		}
		for _, w := range c.want {
			if _, ok := got[w]; !ok {
				t.Errorf("%q: missing %q in %v", c.in, w, got)
			}
		}
	}
}

// dualSourceAdapters reports both searxng and r2g as available. Search
// returns 2 hits with adapter-tagged URLs so the test can pin which
// source each AdapterHit came from.
type dualSourceAdapters struct{}

func (dualSourceAdapters) Has(id string) bool { return id == "searxng" || id == "r2g" }

func (dualSourceAdapters) Search(_ context.Context, adapterID, query string, _ int) ([]searchcore.AdapterHit, error) {
	prefix := adapterID
	return []searchcore.AdapterHit{
		{URL: "https://" + prefix + ".example/1?q=" + query, Title: prefix + "-hit-1", Snippet: prefix + " snippet 1 for " + query, Trust: 0.5},
		{URL: "https://" + prefix + ".example/2?q=" + query, Title: prefix + "-hit-2", Snippet: prefix + " snippet 2 for " + query, Trust: 0.5},
	}, nil
}

func (dualSourceAdapters) Fetch(_ context.Context, _, _ string) (searchcore.AdapterContent, error) {
	return searchcore.AdapterContent{}, nil
}

// TestIterativeRefinement_R2GComposition: when r2g is available, hits
// from BOTH adapters reach the LLM prompt with r2g prepended (so r2g
// chunks take the [1..K] indices). Orphan/resurrection tracking treats
// the two sources identically — TGS-RAG Channel 1 (inside r2g) and
// Channel 2 (this strategy) compose without special-casing the source.
func TestIterativeRefinement_R2GComposition(t *testing.T) {
	memSink := sink.New()
	llm := &citingLLM{citePerCall: map[int]string{
		1: "[1]", // cite the first hit (which will be an r2g hit after prepending)
	}}
	deps := searchcore.Deps{LLM: llm, Adapters: dualSourceAdapters{}, Sink: memSink}
	in := searchcore.Input{
		RunID: uuid.New(), QuestionID: uuid.New(),
		Question: "q", Mode: searchcore.ModeFresh,
		Budget: searchcore.Budget{MaxAdapterCalls: 3}, // → iterations = 1
	}

	out, err := IterativeRefinement{}.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run err: %v", err)
	}

	// SourcesUsed should record both adapters this iter.
	if got := len(out.SourcesUsed); got != 2 {
		t.Fatalf("len(SourcesUsed) = %d, want 2 (searxng + r2g)", got)
	}
	sourceIDs := map[string]bool{}
	for _, s := range out.SourcesUsed {
		sourceIDs[s.SourceID] = true
	}
	if !sourceIDs["searxng"] || !sourceIDs["r2g"] {
		t.Errorf("SourcesUsed missing searxng or r2g: %v", sourceIDs)
	}

	// 4 hits total this iter (2 searxng + 2 r2g). LLM cited [1] only.
	// r2g hits are prepended → [1] = first r2g hit. So orphans should be
	// hits 2, 3, 4 — the second r2g hit and both searxng hits.
	if got := len(memSink.Orphans); got != 3 {
		t.Fatalf("orphans = %d, want 3", got)
	}
	// The single iter's claim should have NSources = 4 (both sources).
	if got := memSink.Claims[0].NSources; got != 4 {
		t.Errorf("Claim.NSources = %d, want 4", got)
	}

	// Iter 1's prompt must show r2g hits at [1] [2] and searxng at [3] [4].
	prompt := llm.seenPrompts[0]
	r2g1Idx := strings.Index(prompt, "[1] r2g-hit-1")
	searxng1Idx := strings.Index(prompt, "[3] searxng-hit-1")
	if r2g1Idx < 0 {
		t.Errorf("prompt missing '[1] r2g-hit-1'")
	}
	if searxng1Idx < 0 {
		t.Errorf("prompt missing '[3] searxng-hit-1'")
	}
	if r2g1Idx >= 0 && searxng1Idx >= 0 && r2g1Idx > searxng1Idx {
		t.Errorf("r2g hits should come before searxng hits (r2g at %d, searxng at %d)", r2g1Idx, searxng1Idx)
	}
}

// TestIterativeRefinement_OrphanCarryCap runs the default 4 iterations
// with zero citations and 5 hits per call. Per-iter carry growth: 0 → 5
// → 10 → 15 (capped to 12) → 17 (capped to 12). Iter 4's prompt should
// show exactly 12 orphan markers — the cap is honored, oldest dropped
// first. (Budget.MaxAdapterCalls only clamps iterations down, never up,
// so 4 is the natural maximum here.)
func TestIterativeRefinement_OrphanCarryCap(t *testing.T) {
	memSink := sink.New()
	llm := &citingLLM{citePerCall: map[int]string{}} // no citations ever
	deps := searchcore.Deps{LLM: llm, Adapters: fiveHitAdapters{}, Sink: memSink}
	in := searchcore.Input{
		RunID: uuid.New(), QuestionID: uuid.New(),
		Question: "q", Mode: searchcore.ModeFresh,
	}

	_, err := IterativeRefinement{}.Run(context.Background(), in, deps)
	if err != nil {
		t.Fatalf("Run err: %v", err)
	}

	// Per-iter capture is uncapped (every uncited hit gets persisted) —
	// 5 hits × 4 iters = 20 orphan rows total.
	if got := len(memSink.Orphans); got != 20 {
		t.Errorf("total orphans = %d, want 20", got)
	}

	// The carry cap only affects what gets injected into the next iter's
	// prompt. Iter 4's prompt should show exactly 12 [O*] markers.
	if got := len(llm.seenPrompts); got != 4 {
		t.Fatalf("seenPrompts = %d, want 4", got)
	}
	finalPrompt := llm.seenPrompts[3]
	orphanMarkers := 0
	for i := 1; i <= 30; i++ {
		if strings.Contains(finalPrompt, "[O"+itoa(i)+"]") {
			orphanMarkers++
		}
	}
	if orphanMarkers != 12 {
		t.Errorf("orphan markers in final prompt = %d, want 12 (cap)", orphanMarkers)
	}
}
