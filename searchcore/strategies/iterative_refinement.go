// Package strategies contains the registered Strategy implementations.
// Each strategy is invoked from a sibling per-strategy workflow in
// searchcore/workflows/. Strategies are pure Go orchestrators: zero
// Temporal imports, no concurrency primitives beyond the standard library,
// fully deterministic (no time/rand/map-iteration without sorted keys).
package strategies

import (
	"context"
	"fmt"
	"strings"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// IterativeRefinement is the LDR strategy of the same name: ask the LLM to
// refine the query, search, summarize, repeat until the budget runs out or
// the LLM signals "done." See
//
//	/thearray/git/evo/deepresearch/src/local_deep_research/advanced_search_system/strategies/iterative_refinement_strategy.py
//
// for the upstream reference.
//
// Phase B implementation is intentionally minimal — the goal is to set the
// pattern for the other 4 ports, not to win the bench yet. Iteration count
// honors Input.Budget; default 4 iterations like LDR.
type IterativeRefinement struct{}

func (IterativeRefinement) ID() string { return "iterative_refinement" }

func (IterativeRefinement) QuestionClass() []string {
	return []string{"factual", "explanatory"}
}

func (s IterativeRefinement) Run(ctx context.Context, in searchcore.Input, deps searchcore.Deps) (searchcore.Output, error) {
	iterations := 4
	if in.Budget.MaxAdapterCalls > 0 && in.Budget.MaxAdapterCalls/3 < iterations {
		iterations = in.Budget.MaxAdapterCalls / 3
		if iterations < 1 {
			iterations = 1
		}
	}
	var (
		runningSummary string
		claimIDs       []searchcore.ClaimRef // not used for output here, but kept for parity with the Phase B Output shape
		sourcesUsed    []searchcore.SourceUsage
	)

	currentQuery := in.Question

	for iter := 0; iter < iterations; iter++ {
		if err := ctx.Err(); err != nil {
			return searchcore.Output{Summary: runningSummary, StoppedReason: "ctx_done"}, err
		}

		// 1. Search via the primary adapter (searxng).
		hits, err := deps.Adapters.Search(ctx, "searxng", currentQuery, 8)
		if err != nil {
			if deps.Logger != nil {
				deps.Logger.WithField("iter", iter).Warn("searxng error, continuing", "err", err.Error())
			}
			hits = nil
		}
		sourcesUsed = append(sourcesUsed, searchcore.SourceUsage{
			SourceID: "searxng", AdapterID: "searxng",
			NHits: len(hits), AvgTrust: 0.4,
		})

		// 2. Build a summarization prompt with the running summary + new hits.
		var b strings.Builder
		b.WriteString("Original question: ")
		b.WriteString(in.Question)
		b.WriteString("\n\nRunning synthesis so far:\n")
		if runningSummary == "" {
			b.WriteString("(none yet)\n")
		} else {
			b.WriteString(runningSummary)
			b.WriteString("\n")
		}
		b.WriteString("\nNew search results:\n")
		for i, h := range hits {
			fmt.Fprintf(&b, "[%d] %s — %s\n%s\n\n", i+1, h.Title, h.URL, h.Snippet)
		}
		b.WriteString("\nProduce: (a) one paragraph that updates the running synthesis using these results, (b) one follow-up search query that would close the largest remaining gap. Format:\n\nSYNTHESIS:\n<text>\n\nNEXT_QUERY:\n<query>\n")

		// 3. Ask the LLM.
		resp, err := deps.LLM.Complete(ctx, llmclient.ChatRequest{
			System: "You are a careful research assistant. Update the running synthesis using new evidence; cite sources by bracketed number; if a claim is contradicted, note it.",
			User:   b.String(),
		})
		if err != nil {
			return searchcore.Output{Summary: runningSummary, StoppedReason: "llm_error"}, fmt.Errorf("iter %d: %w", iter, err)
		}

		// 4. Parse the LLM response into running summary + next query.
		synth, nextQ := parseIterativeRefinementResponse(resp.Text)
		if synth != "" {
			runningSummary = synth
		}
		if nextQ != "" {
			currentQuery = nextQ
		}

		// 5. Emit one claim per iteration capturing the synthesis state.
		traceID := resp.TraceID
		claim := searchcore.Claim{
			RunID: in.RunID, QuestionID: in.QuestionID,
			StrategyID: "iterative_refinement", Mode: in.Mode,
			Text:     synth,
			NSources: len(hits),
			TraceID:  &traceID,
		}
		if claim.Text == "" {
			// skip empty
			continue
		}
		cid, err := deps.Sink.EmitClaim(ctx, claim)
		if err != nil {
			return searchcore.Output{Summary: runningSummary, StoppedReason: "sink_error"}, fmt.Errorf("emit claim iter %d: %w", iter, err)
		}
		claimIDs = append(claimIDs, searchcore.ClaimRef{ID: cid, QuestionID: in.QuestionID, Text: synth, NSources: len(hits)})

		// 6. Emit evidence per hit.
		for _, h := range hits {
			_, _ = deps.Sink.EmitEvidence(ctx, searchcore.Evidence{
				ClaimID: cid, SourceID: "searxng", SourceTrust: h.Trust,
				URL: h.URL, Snippet: h.Snippet,
			})
		}
	}

	if err := deps.Sink.Flush(ctx); err != nil && deps.Logger != nil {
		deps.Logger.Warn("sink flush at strategy end failed", "err", err.Error())
	}

	out := searchcore.Output{
		Summary:       runningSummary,
		SourcesUsed:   sourcesUsed,
		StoppedReason: "iterations_complete",
	}
	for _, c := range claimIDs {
		out.ClaimIDs = append(out.ClaimIDs, c.ID)
	}
	return out, nil
}

// parseIterativeRefinementResponse splits the LLM response into synthesis and
// next-query halves on the SYNTHESIS:/NEXT_QUERY: markers. Tolerant of
// missing sections (returns empty for whichever isn't present).
func parseIterativeRefinementResponse(s string) (synth, nextQ string) {
	synth = sectionAfter(s, "SYNTHESIS:")
	nextQ = sectionAfter(s, "NEXT_QUERY:")
	// Sections terminate at the next ALLCAPS_TAG: line or end of string.
	synth = strings.TrimSpace(synth)
	nextQ = strings.TrimSpace(nextQ)
	if i := strings.Index(synth, "\nNEXT_QUERY:"); i >= 0 {
		synth = strings.TrimSpace(synth[:i])
	}
	return synth, nextQ
}

func sectionAfter(s, tag string) string {
	i := strings.Index(s, tag)
	if i < 0 {
		return ""
	}
	return s[i+len(tag):]
}

func init() {
	searchcore.Register(IterativeRefinement{})
}
