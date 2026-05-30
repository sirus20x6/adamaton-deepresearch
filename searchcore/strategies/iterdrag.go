package strategies

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// IterDrag is the Phase-B port of LDR's IterDRAG strategy:
//
//	/thearray/git/evo/deepresearch/src/local_deep_research/advanced_search_system/strategies/iterdrag_strategy.py
//
// Unlike IterativeRefinement (which emits a flat list of running-synthesis
// claims), IterDRAG walks a depth-first question chain: at each step the LLM
// picks the next sub-question that would most reduce uncertainty given the
// running synthesis, executes a fresh search on it, and emits a Claim for the
// answer plus an EdgeDerivesFrom edge linking it to the previous claim. The
// chain of derives_from edges IS the question tree — Phase C's planner will
// mine these edges to refactor IterDrag into a planner-callable leaf.
//
// Per-iteration cost: 1 adapter search + 2 LLM calls (next-question + answer).
// The root iteration is cheaper: 1 adapter search + 1 LLM call (initial
// answer). So with MaxAdapterCalls=12 the chain bottoms out at ~4 claims.
type IterDrag struct{}

func (IterDrag) ID() string { return "iterdrag" }

func (IterDrag) QuestionClass() []string {
	return []string{"explanatory", "factual"}
}

// iterdragDefaultIterations matches LDR's max_iterations=3 plus the root, so
// the chain length default is 4 (1 root + 3 follow-ups). Budget can scale this
// down via MaxAdapterCalls/3.
const iterdragDefaultIterations = 4

func (s IterDrag) Run(ctx context.Context, in searchcore.Input, deps searchcore.Deps) (searchcore.Output, error) {
	// Resolve tuning constants: prefer values from Budget (wired from config),
	// fall back to the built-in defaults so behaviour is unchanged when unset.
	orphanCap := in.Budget.OrphanCarryCap
	if orphanCap <= 0 {
		orphanCap = defaultOrphanCarryCap
	}

	iterations := iterdragDefaultIterations
	if in.Budget.MaxAdapterCalls > 0 {
		if c := in.Budget.MaxAdapterCalls / 3; c < iterations {
			iterations = c
		}
		if iterations < 1 {
			iterations = 1
		}
	}

	var (
		claimIDs     []uuid.UUID
		sourcesUsed  []searchcore.SourceUsage
		runningSynth string
		chainQA      []qaStep // (question, answer) pairs for the final synthesis
		prevClaimID  uuid.UUID
		havePrev     bool
		hitsCount    int
		// orphanCarry holds hits the LLM didn't cite in prior sub-question
		// answers; they get re-injected into the next sub-question's prompt
		// under [O*] labels. TGS-RAG Channel 2 (arxiv 2605.05643). Orphans
		// can resurrect across sub-questions — multi-hop reasoning's whole
		// point is that evidence from question A may matter for question B.
		orphanCarry []searchcore.AdapterHit
	)

	// Iter 0: root question → search → LLM answer → emit root claim.
	currentQuestion := in.Question
	for iter := 0; iter < iterations; iter++ {
		if err := ctx.Err(); err != nil {
			return searchcore.Output{Summary: runningSynth, StoppedReason: "ctx_done"}, err
		}

		// If this is a follow-up iteration, ask the LLM for the next sub-question.
		if iter > 0 {
			nextQ, err := s.nextSubQuestion(ctx, deps, in.Question, runningSynth)
			if err != nil {
				return searchcore.Output{Summary: runningSynth, StoppedReason: "llm_error"}, fmt.Errorf("iter %d next-question: %w", iter, err)
			}
			if nextQ == "" {
				// LLM signalled it can't generate a useful follow-up; stop the chain.
				break
			}
			currentQuestion = nextQ
		}

		// Search the adapter set. iterdrag uses searxng for breadth; arxiv is
		// available for research-leaning sub-questions but the simple port
		// always uses searxng — the planner in Phase C can override. When
		// r2g is registered it's queried alongside searxng — the curated
		// chunks are prepended so they take the [1..K] citation slots and
		// TGS-RAG Channel 1's voting (inside r2g) composes naturally with
		// Channel 2's orphan bridging (in this loop).
		hits, err := deps.Adapters.Search(ctx, "searxng", currentQuestion, 5)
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
			r2gHits, err := deps.Adapters.Search(ctx, "r2g", currentQuestion, 5)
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
		hitsCount += len(hits)

		// Ask the LLM to answer the current sub-question grounded in the hits,
		// the running synthesis, and any carried orphans from prior iters.
		answer, cited, traceID, err := s.answerSubQuestion(ctx, deps, in.Question, currentQuestion, runningSynth, hits, orphanCarry)
		if err != nil {
			return searchcore.Output{Summary: runningSynth, StoppedReason: "llm_error"}, fmt.Errorf("iter %d answer: %w", iter, err)
		}
		if strings.TrimSpace(answer) == "" {
			// Empty answer is a dead-end; don't emit but keep going so a later
			// iteration can try a different sub-question.
			continue
		}

		// Orphan bridging: hits not cited become this iter's orphan capture;
		// carried orphans cited via [O*] get stamped resurrected_in_iter.
		var newOrphans []searchcore.OrphanRow
		for i, h := range hits {
			if _, ok := cited[fmt.Sprintf("%d", i+1)]; ok {
				continue
			}
			newOrphans = append(newOrphans, searchcore.OrphanRow{
				RunID:          in.RunID,
				QuestionID:     in.QuestionID,
				StrategyID:     "iterdrag",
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
		// Update orphanCarry for the next sub-question: drop resurrected,
		// append new, cap at orphanCap (oldest first).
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

		// Emit the Claim for this step. Mode propagates from input — root is
		// typically ModeFresh; planner-driven leaves arrive as ModeLeaf.
		traceRef := traceID
		claim := searchcore.Claim{
			RunID: in.RunID, QuestionID: in.QuestionID,
			StrategyID: "iterdrag", Mode: in.Mode,
			Text:     answer,
			NSources: len(hits),
			TraceID:  &traceRef,
		}
		cid, err := deps.Sink.EmitClaim(ctx, claim)
		if err != nil {
			return searchcore.Output{Summary: runningSynth, StoppedReason: "sink_error"}, fmt.Errorf("emit claim iter %d: %w", iter, err)
		}
		claimIDs = append(claimIDs, cid)

		// Evidence for the new claim — one row per hit.
		for _, h := range hits {
			_, _ = deps.Sink.EmitEvidence(ctx, searchcore.Evidence{
				ClaimID: cid, SourceID: "searxng", SourceTrust: h.Trust,
				URL: h.URL, Snippet: h.Snippet,
			})
		}

		// Chain edge: derives_from from the new claim to its parent. The
		// chain is what makes iterdrag structurally distinct from
		// iterative_refinement's flat list.
		if havePrev {
			if err := deps.Sink.EmitEdge(ctx, searchcore.ClaimEdge{
				SrcClaimID: cid, DstClaimID: prevClaimID,
				Kind: searchcore.EdgeDerivesFrom, Weight: 1.0,
			}); err != nil && deps.Logger != nil {
				deps.Logger.Warn("emit derives_from edge failed", "err", err.Error())
			}
		}
		prevClaimID = cid
		havePrev = true

		// Append this Q/A to the running synthesis the next iteration sees.
		chainQA = append(chainQA, qaStep{question: currentQuestion, answer: answer})
		runningSynth = renderRunningSynth(in.Question, chainQA)
	}

	// Final synthesis: a top-down summary of the chain.
	finalSummary := s.finalize(in.Question, chainQA)

	if err := deps.Sink.Flush(ctx); err != nil && deps.Logger != nil {
		deps.Logger.Warn("sink flush at strategy end failed", "err", err.Error())
	}

	_ = hitsCount // reserved for future logging; not in Output
	return searchcore.Output{
		Summary:       finalSummary,
		ClaimIDs:      claimIDs,
		SourcesUsed:   sourcesUsed,
		StoppedReason: "chain_complete",
	}, nil
}

// qaStep is one (sub-question, answer) pair in the chain.
type qaStep struct {
	question string
	answer   string
}

// nextSubQuestion asks the LLM to pick the next-best sub-question given the
// running synthesis. Returns the trimmed first non-empty line, or "" when the
// LLM signals "no useful follow-up" (e.g., empty output or a "DONE" sentinel).
func (s IterDrag) nextSubQuestion(ctx context.Context, deps searchcore.Deps, originalQ, runningSynth string) (string, error) {
	var b strings.Builder
	b.WriteString("Original question: ")
	b.WriteString(originalQ)
	b.WriteString("\n\nRunning synthesis so far:\n")
	if runningSynth == "" {
		b.WriteString("(none yet)\n")
	} else {
		b.WriteString(runningSynth)
		b.WriteString("\n")
	}
	b.WriteString("\nWhat single sub-question — answerable by a web search — would most reduce uncertainty about the original question right now? Output ONE short interrogative sentence. If no further sub-question would help, output exactly: DONE\n")

	resp, err := deps.LLM.Complete(ctx, llmclient.ChatRequest{
		System: "You are a careful research planner. Generate the single most-informative next sub-question. Avoid restating what is already known; aim at the largest remaining gap.",
		User:   b.String(),
	})
	if err != nil {
		return "", err
	}
	q := strings.TrimSpace(resp.Text)
	// Tolerate multi-line responses — take the first non-empty line.
	if i := strings.IndexByte(q, '\n'); i >= 0 {
		q = strings.TrimSpace(q[:i])
	}
	if q == "" || strings.EqualFold(q, "DONE") {
		return "", nil
	}
	return q, nil
}

// answerSubQuestion asks the LLM to answer the current sub-question grounded
// in (a) the running synthesis, (b) the new search hits, and (c) carried
// orphans from prior iters. Returns the answer text, the set of cited [N] /
// [O*] indices the LLM emitted, and the trace ID for claim attribution.
func (s IterDrag) answerSubQuestion(
	ctx context.Context, deps searchcore.Deps,
	originalQ, subQ, runningSynth string,
	hits []searchcore.AdapterHit,
	orphanCarry []searchcore.AdapterHit,
) (string, map[string]struct{}, uuid.UUID, error) {
	var b strings.Builder
	b.WriteString("Original question: ")
	b.WriteString(originalQ)
	b.WriteString("\n\nCurrent sub-question: ")
	b.WriteString(subQ)
	b.WriteString("\n\nRunning synthesis so far:\n")
	if runningSynth == "" {
		b.WriteString("(none yet)\n")
	} else {
		b.WriteString(runningSynth)
		b.WriteString("\n")
	}
	if len(orphanCarry) > 0 {
		b.WriteString("\nPreviously considered but unused — reconsider only if relevant to the current sub-question:\n")
		for i, h := range orphanCarry {
			fmt.Fprintf(&b, "[O%d] %s — %s\n%s\n\n", i+1, h.Title, h.URL, h.Snippet)
		}
	}
	b.WriteString("\nFresh evidence from this iteration:\n")
	for i, h := range hits {
		fmt.Fprintf(&b, "[%d] %s — %s\n%s\n\n", i+1, h.Title, h.URL, h.Snippet)
	}
	b.WriteString("\nAnswer the current sub-question in ONE paragraph, grounded strictly in the running synthesis and the new search results. Cite sources via [N] for fresh hits or [O*] for previously-considered orphans. Uncited fresh hits will be carried forward for later sub-questions. Do not restate the question.\n")

	resp, err := deps.LLM.Complete(ctx, llmclient.ChatRequest{
		System: "You are a careful research assistant. Answer the current sub-question concisely; build on the running synthesis without contradicting it unless the new evidence requires it.",
		User:   b.String(),
	})
	if err != nil {
		return "", nil, uuid.Nil, err
	}
	text := strings.TrimSpace(resp.Text)
	cited := parseCitedIndices(text)
	return text, cited, resp.TraceID, nil
}

// renderRunningSynth re-renders the chain into a compact transcript the next
// iteration's prompts can consume. Format is stable so the LLM sees a
// predictable shape across iterations.
func renderRunningSynth(originalQ string, chain []qaStep) string {
	var b strings.Builder
	for i, step := range chain {
		fmt.Fprintf(&b, "Step %d. Q: %s\n   A: %s\n", i+1, step.question, step.answer)
	}
	return strings.TrimRight(b.String(), "\n")
}

// finalize produces the top-down summary returned in Output.Summary. The
// chain is the answer to the original question; the summary is a one-shot
// render of the chain for human consumption.
func (s IterDrag) finalize(originalQ string, chain []qaStep) string {
	if len(chain) == 0 {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "IterDRAG chain for: %s\n", originalQ)
	for i, step := range chain {
		fmt.Fprintf(&b, "%d. %s\n   → %s\n", i+1, step.question, step.answer)
	}
	return strings.TrimRight(b.String(), "\n")
}

func init() {
	searchcore.Register(IterDrag{})
}
