// Package strategies contains the registered Strategy implementations.
// Each strategy is invoked from a sibling per-strategy workflow in
// searchcore/workflows/. Strategies are pure Go orchestrators: zero
// Temporal imports, no concurrency primitives beyond the standard library,
// fully deterministic (no time/rand/map-iteration without sorted keys).
package strategies

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// defaultOrphanCarryCap is the fallback cap when the caller does not set
// Budget.OrphanCarryCap. Without a cap, a 4-iter run with 8 hits each
// and zero citations would dump 32 entries into iter 4's prompt.
// 12 is roughly one extra adapter call's worth of context — keeps the
// prompt readable without dropping recent orphans on the floor.
const defaultOrphanCarryCap = 12

// citationRE matches the [N] / [O*] / [N, O2] citation forms the
// iterative_refinement prompt asks the LLM to emit.
var citationRE = regexp.MustCompile(`\[([^\]]+)\]`)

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
	// Resolve tuning constants: prefer values from Budget (wired from config),
	// fall back to the built-in defaults so behaviour is unchanged when unset.
	orphanCap := in.Budget.OrphanCarryCap
	if orphanCap <= 0 {
		orphanCap = defaultOrphanCarryCap
	}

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

	// orphanCarry holds hits the LLM didn't cite in prior iters; they get
	// re-injected into the next iter's prompt under [O*] labels. TGS-RAG
	// Channel 2 "Memory-based Orphan Bridging" (arxiv 2605.05643).
	var orphanCarry []searchcore.AdapterHit

	currentQuery := in.Question

	for iter := 0; iter < iterations; iter++ {
		if err := ctx.Err(); err != nil {
			return searchcore.Output{Summary: runningSummary, StoppedReason: "ctx_done"}, err
		}

		// 1. Search via the primary adapter (searxng), plus r2g if it's
		// registered. r2g hits are prepended so they index as [1..K] —
		// curated corpus chunks deserve LLM-attention priority over web
		// snippets. This is where TGS-RAG Channel 1 (r2g's vote-aware
		// retrieval) composes with Channel 2 (this strategy's orphan
		// bridging): r2g hits and searxng hits are treated identically
		// by the orphan/citation pipeline below.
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
		if deps.Adapters.Has("r2g") {
			r2gHits, err := deps.Adapters.Search(ctx, "r2g", currentQuery, 5)
			if err != nil {
				if deps.Logger != nil {
					deps.Logger.WithField("iter", iter).Warn("r2g error, continuing", "err", err.Error())
				}
			} else if len(r2gHits) > 0 {
				hits = append(r2gHits, hits...)
				sourcesUsed = append(sourcesUsed, searchcore.SourceUsage{
					SourceID: "r2g", AdapterID: "r2g",
					NHits: len(r2gHits), AvgTrust: 0.7,
				})
			}
		}

		// 2. Build a summarization prompt with the running summary + new hits,
		// optionally prefixed with carried-forward orphans from prior iters.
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
		if len(orphanCarry) > 0 {
			b.WriteString("\nPreviously considered but unused — reconsider only if relevant to NEW evidence:\n")
			for i, h := range orphanCarry {
				fmt.Fprintf(&b, "[O%d] %s — %s\n%s\n\n", i+1, h.Title, h.URL, h.Snippet)
			}
		}
		b.WriteString("\nFresh evidence from this iteration:\n")
		for i, h := range hits {
			fmt.Fprintf(&b, "[%d] %s — %s\n%s\n\n", i+1, h.Title, h.URL, h.Snippet)
		}
		b.WriteString("\nProduce:\n(a) one paragraph that updates the running synthesis using these results,\n(b) one follow-up search query that would close the largest remaining gap.\n\nEvery claim in SYNTHESIS and NEXT_QUERY MUST cite the hit(s) it draws on, using [N] for fresh hits or [O*] for previously-considered orphans. Uncited fresh hits will be carried forward as orphans for later iterations to reconsider.\n\nFormat:\n\nSYNTHESIS:\n<text>\n\nNEXT_QUERY:\n<query>\n")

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

		// 4b. Compute orphans + resurrections for this iter from the
		// citations the LLM emitted in synth + nextQ. Hits not cited get
		// captured as orphans; orphans the LLM resurrected get stamped.
		cited := parseCitedIndices(synth + "\n" + nextQ)
		var newOrphans []searchcore.OrphanRow
		for i, h := range hits {
			if _, ok := cited[fmt.Sprintf("%d", i+1)]; ok {
				continue
			}
			newOrphans = append(newOrphans, searchcore.OrphanRow{
				RunID:          in.RunID,
				QuestionID:     in.QuestionID,
				StrategyID:     "iterative_refinement",
				CapturedInIter: iter,
				Hit:            h,
			})
		}
		var resurrectedURLs []string
		for i, h := range orphanCarry {
			if _, ok := cited[fmt.Sprintf("O%d", i+1)]; ok {
				resurrectedURLs = append(resurrectedURLs, h.URL)
			}
		}
		if len(newOrphans) > 0 {
			if err := deps.Sink.PersistOrphans(ctx, newOrphans); err != nil && deps.Logger != nil {
				deps.Logger.WithField("iter", iter).Warn("persist orphans failed", "err", err.Error())
			}
		}
		if len(resurrectedURLs) > 0 {
			if err := deps.Sink.MarkResurrected(ctx, in.RunID, in.QuestionID, resurrectedURLs, iter); err != nil && deps.Logger != nil {
				deps.Logger.WithField("iter", iter).Warn("mark resurrected failed", "err", err.Error())
			}
		}
		// Update orphanCarry for the next iter: drop resurrected orphans,
		// append the new ones, then cap at orphanCarryCap (oldest first).
		var nextCarry []searchcore.AdapterHit
		for i, h := range orphanCarry {
			if _, ok := cited[fmt.Sprintf("O%d", i+1)]; ok {
				continue
			}
			nextCarry = append(nextCarry, h)
		}
		for _, o := range newOrphans {
			nextCarry = append(nextCarry, o.Hit)
		}
		if len(nextCarry) > orphanCap {
			nextCarry = nextCarry[len(nextCarry)-orphanCap:]
		}
		orphanCarry = nextCarry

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

// parseCitedIndices extracts the set of [N] / [O*] citation tokens from
// an LLM response. Returns a set keyed by the normalized index string
// — "1", "12", "O3" — so callers can probe with the same string they'd
// emit during prompt construction.
//
// Tolerant of comma-separated multi-citations ("[1, 3]"), case ("[o2]"),
// and stray whitespace. Tokens that aren't \d+ or O\d+ are dropped.
func parseCitedIndices(s string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, m := range citationRE.FindAllStringSubmatch(s, -1) {
		for _, raw := range strings.Split(m[1], ",") {
			raw = strings.TrimSpace(raw)
			if raw == "" {
				continue
			}
			digits := raw
			isOrphan := false
			if c := raw[0]; c == 'O' || c == 'o' {
				digits = raw[1:]
				isOrphan = true
			}
			if digits == "" {
				continue
			}
			allDigits := true
			for _, c := range digits {
				if c < '0' || c > '9' {
					allDigits = false
					break
				}
			}
			if !allDigits {
				continue
			}
			if isOrphan {
				out["O"+digits] = struct{}{}
			} else {
				out[digits] = struct{}{}
			}
		}
	}
	return out
}

func init() {
	searchcore.Register(IterativeRefinement{})
}
