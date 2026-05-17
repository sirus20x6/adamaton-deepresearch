package strategies

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// ParallelConstrained is the Phase-B port of LDR's parallel_constrained:
//
//	/thearray/git/evo/deepresearch/src/local_deep_research/advanced_search_system/strategies/parallel_constrained_strategy.py
//
// Decompose Q into K independent sub-questions, search+synthesize per sub-Q,
// then combine. Phase B's closest thing to a planner tree: a synthetic
// combined claim ties K sub-question claims via elaborates (combined→child)
// AND derives_from (child→combined) edges — bidirectional so graph traversal
// works from either direction.
//
// Determinism: although named "parallel," the implementation is SEQUENTIAL.
// Temporal workflows require deterministic Go for replay; goroutine
// scheduling is out. True parallel fan-out lands at the WORKFLOW level
// (B.6 / Phase C planner).
type ParallelConstrained struct{}

func (ParallelConstrained) ID() string { return "parallel_constrained" }
func (ParallelConstrained) QuestionClass() []string {
	return []string{"factual", "explanatory", "contested"}
}

// pcMaxConstraints caps sub-question fan-out. LDR's empirical finding:
// >5 sub-questions dilutes evidence-per-sub-question without improving recall.
const (
	pcMaxConstraints  = 5
	pcHitsPerSubQuery = 2
)

func (s ParallelConstrained) Run(ctx context.Context, in searchcore.Input, deps searchcore.Deps) (searchcore.Output, error) {
	// Phase 1: decompose into K sub-questions. LLM returns one per line.
	decomposeResp, err := deps.LLM.Complete(ctx, llmclient.ChatRequest{
		System: "You are a careful research-question decomposer. Produce independent sub-questions, one per line, nothing else.",
		User: fmt.Sprintf(
			"Question: %s\n\nList 3-%d independent sub-questions whose answers together would fully answer the question above. "+
				"Each sub-question must be answerable on its own without referring to the others. "+
				"Output one sub-question per line. No numbering, no prose, no preamble.",
			in.Question, pcMaxConstraints,
		),
	})
	if err != nil {
		return searchcore.Output{StoppedReason: "llm_error"}, fmt.Errorf("decompose: %w", err)
	}
	subQs := parseSubQuestions(decomposeResp.Text)
	if len(subQs) == 0 {
		return searchcore.Output{StoppedReason: "no_sub_questions"}, nil
	}

	// Phase 2: per-sub-question, search → synthesize one-paragraph answer.
	// SEQUENTIAL — see doc comment.
	var (
		sourcesUsed []searchcore.SourceUsage
		childIDs    []uuid.UUID
		childAns    []string
	)
	for i, subQ := range subQs {
		if err := ctx.Err(); err != nil {
			return searchcore.Output{StoppedReason: "ctx_done"}, err
		}
		hits, err := deps.Adapters.Search(ctx, "searxng", subQ, pcHitsPerSubQuery)
		if err != nil {
			if deps.Logger != nil {
				deps.Logger.WithField("sub_q_idx", i).Warn("searxng error, continuing", "err", err.Error())
			}
			hits = nil
		}
		sourcesUsed = append(sourcesUsed, searchcore.SourceUsage{
			SourceID: "searxng", AdapterID: "searxng",
			NHits: len(hits), AvgTrust: 0.4,
		})

		answer, traceID, err := s.synthesizeSub(ctx, deps, in.Question, subQ, hits)
		if err != nil {
			return searchcore.Output{StoppedReason: "llm_error"}, fmt.Errorf("sub-question %d: %w", i, err)
		}
		if strings.TrimSpace(answer) == "" {
			continue
		}
		cid, err := deps.Sink.EmitClaim(ctx, searchcore.Claim{
			RunID: in.RunID, QuestionID: in.QuestionID,
			StrategyID: s.ID(), Mode: in.Mode,
			Text: answer, NSources: len(hits), TraceID: traceID,
		})
		if err != nil {
			return searchcore.Output{StoppedReason: "sink_error"}, fmt.Errorf("emit sub-claim %d: %w", i, err)
		}
		childIDs = append(childIDs, cid)
		childAns = append(childAns, answer)
		for _, h := range hits {
			_, _ = deps.Sink.EmitEvidence(ctx, searchcore.Evidence{
				ClaimID: cid, SourceID: "searxng", SourceTrust: h.Trust,
				URL: h.URL, Snippet: h.Snippet,
			})
		}
	}

	if len(childIDs) == 0 {
		if err := deps.Sink.Flush(ctx); err != nil && deps.Logger != nil {
			deps.Logger.Warn("sink flush failed", "err", err.Error())
		}
		return searchcore.Output{
			SourcesUsed:   sourcesUsed,
			StoppedReason: "no_sub_answers",
		}, nil
	}

	// Phase 3: combined synthesis. Emit combined Claim + bidirectional edges:
	//   elaborates    : combined → child   (combined elaborates each child)
	//   derives_from  : child → combined   (each child derives_from the root)
	combinedText, combinedTrace, err := s.synthesizeCombined(ctx, deps, in.Question, subQs, childAns)
	if err != nil {
		return searchcore.Output{StoppedReason: "llm_error"}, fmt.Errorf("combined: %w", err)
	}
	if strings.TrimSpace(combinedText) == "" {
		combinedText = childAns[len(childAns)-1]
	}
	combinedID, err := deps.Sink.EmitClaim(ctx, searchcore.Claim{
		RunID: in.RunID, QuestionID: in.QuestionID,
		StrategyID: s.ID(), Mode: in.Mode,
		Text: combinedText, NSources: sumHits(sourcesUsed), TraceID: combinedTrace,
	})
	if err != nil {
		return searchcore.Output{StoppedReason: "sink_error"}, fmt.Errorf("emit combined: %w", err)
	}
	for _, cid := range childIDs {
		if err := deps.Sink.EmitEdge(ctx, searchcore.ClaimEdge{
			SrcClaimID: combinedID, DstClaimID: cid,
			Kind: searchcore.EdgeElaborates, Weight: 1.0,
		}); err != nil && deps.Logger != nil {
			deps.Logger.Warn("emit elaborates edge failed", "err", err.Error())
		}
		if err := deps.Sink.EmitEdge(ctx, searchcore.ClaimEdge{
			SrcClaimID: cid, DstClaimID: combinedID,
			Kind: searchcore.EdgeDerivesFrom, Weight: 1.0,
		}); err != nil && deps.Logger != nil {
			deps.Logger.Warn("emit derives_from edge failed", "err", err.Error())
		}
	}

	if err := deps.Sink.Flush(ctx); err != nil && deps.Logger != nil {
		deps.Logger.Warn("sink flush failed", "err", err.Error())
	}
	out := searchcore.Output{
		Summary:       combinedText,
		SourcesUsed:   sourcesUsed,
		StoppedReason: "constraints_complete",
	}
	out.ClaimIDs = append(out.ClaimIDs, childIDs...)
	out.ClaimIDs = append(out.ClaimIDs, combinedID)
	if combinedTrace != nil {
		out.LastTraceID = combinedTrace
	}
	return out, nil
}

// synthesizeSub asks the LLM for a one-paragraph answer to one sub-question,
// grounded in per-sub-question hits.
func (ParallelConstrained) synthesizeSub(ctx context.Context, deps searchcore.Deps, mainQ, subQ string, hits []searchcore.AdapterHit) (string, *uuid.UUID, error) {
	var b strings.Builder
	b.WriteString("Top-level question: ")
	b.WriteString(mainQ)
	b.WriteString("\n\nSub-question: ")
	b.WriteString(subQ)
	b.WriteString("\n\nEvidence:\n")
	for i, h := range hits {
		fmt.Fprintf(&b, "[%d] %s — %s\n%s\n\n", i+1, h.Title, h.URL, h.Snippet)
	}
	b.WriteString("Answer the sub-question in ONE paragraph, grounded strictly in the evidence. Cite sources by bracketed number. No preamble.")
	resp, err := deps.LLM.Complete(ctx, llmclient.ChatRequest{
		System: "You are a careful research assistant. Answer with one paragraph grounded strictly in the supplied evidence; cite by bracketed number; no hedging filler.",
		User:   b.String(),
	})
	if err != nil {
		return "", nil, err
	}
	tid := resp.TraceID
	return strings.TrimSpace(resp.Text), &tid, nil
}

// synthesizeCombined combines K sub-answers into a single paragraph
// answering the original question.
func (ParallelConstrained) synthesizeCombined(ctx context.Context, deps searchcore.Deps, mainQ string, subQs, subAns []string) (string, *uuid.UUID, error) {
	var b strings.Builder
	b.WriteString("Original question: ")
	b.WriteString(mainQ)
	b.WriteString("\n\nSub-question answers:\n")
	for i := 0; i < len(subQs) && i < len(subAns); i++ {
		fmt.Fprintf(&b, "Q%d: %s\nA%d: %s\n\n", i+1, subQs[i], i+1, subAns[i])
	}
	b.WriteString("Combine the sub-answers above into ONE paragraph that fully answers the original question. Do not invent facts not present in the sub-answers. No preamble.")
	resp, err := deps.LLM.Complete(ctx, llmclient.ChatRequest{
		System: "You are a careful research assistant. Synthesize one paragraph combining the sub-answers into a coherent response.",
		User:   b.String(),
	})
	if err != nil {
		return "", nil, err
	}
	tid := resp.TraceID
	return strings.TrimSpace(resp.Text), &tid, nil
}

// parseSubQuestions splits the decompose response into a deduped, capped
// slice of sub-questions. Strips numeric/bullet list markers, drops single-
// word and blank lines, dedupes via the package-level tokenize() (canonKey).
func parseSubQuestions(text string) []string {
	var out []string
	seen := map[string]struct{}{}
	for _, raw := range strings.Split(text, "\n") {
		line := stripListPrefix(strings.TrimSpace(raw))
		if line == "" || !hasAtLeastNWords(line, 2) {
			continue
		}
		key := canonKey(line)
		if key == "" {
			continue
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, line)
		if len(out) >= pcMaxConstraints {
			break
		}
	}
	return out
}

// stripListPrefix removes "1. ", "1) ", "- ", "* " — one pass, conservative.
func stripListPrefix(s string) string {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	if i > 0 && i < len(s) && (s[i] == '.' || s[i] == ')') {
		i++
		for i < len(s) && s[i] == ' ' {
			i++
		}
		return s[i:]
	}
	if len(s) >= 2 && (s[0] == '-' || s[0] == '*') && s[1] == ' ' {
		return s[2:]
	}
	return s
}

func hasAtLeastNWords(s string, n int) bool {
	count, inWord := 0, false
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' || s[i] == '\t' {
			if inWord {
				count++
				if count >= n {
					return true
				}
			}
			inWord = false
		} else {
			inWord = true
		}
	}
	if inWord {
		count++
	}
	return count >= n
}

// canonKey returns a stable dedupe key via tokenize() (dual_confidence.go) —
// same lowercased-alphanumeric token set → same key, regardless of casing /
// punctuation / word order.
func canonKey(s string) string {
	toks := tokenize(s)
	if len(toks) == 0 {
		return ""
	}
	keys := make([]string, 0, len(toks))
	for k := range toks {
		keys = append(keys, k)
	}
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j-1] > keys[j]; j-- {
			keys[j-1], keys[j] = keys[j], keys[j-1]
		}
	}
	return strings.Join(keys, " ")
}

// sumHits totals NHits across SourceUsage — used as NSources on combined claim.
func sumHits(su []searchcore.SourceUsage) int {
	total := 0
	for _, s := range su {
		total += s.NHits
	}
	return total
}

func init() {
	searchcore.Register(ParallelConstrained{})
}
