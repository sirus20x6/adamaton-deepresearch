package strategies

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// DualConfidence is the Phase-B port of LDR's dual_confidence_with_rejection.
// For each candidate evidence window the LLM is asked twice with different
// prompt wordings (Pass A: declarative; Pass B: most defensible position).
// If the two answers agree by lexical Jaccard the strategy emits a single
// claim plus a supports edge; if they disagree it emits BOTH claims plus a
// contradicts edge so the C.6 adversarial pass and C.8 committee have
// structured disagreement to chase.
//
// Upstream reference:
//
//	/thearray/git/evo/deepresearch/src/local_deep_research/advanced_search_system/strategies/dual_confidence_with_rejection.py
//
// LDR's Python implementation entangles dual confidence with a per-constraint
// evidence-checker (DualConfidenceChecker) that scores candidate ANSWERS
// against a ranked constraint list. This port keeps only the "two passes +
// agree-or-reject" core; constraint scoring lands in C.6/C.8.
type DualConfidence struct{}

func (DualConfidence) ID() string              { return "dual_confidence_with_rejection" }
func (DualConfidence) QuestionClass() []string { return []string{"factual", "contested"} }

// defaultJaccardAlignThreshold is the fallback Jaccard floor when the caller
// does not set Budget.JaccardAlignThreshold. 0.6 is lenient — a false-positive
// alignment is cheaper than a false-positive disagreement, which spawns two
// extra claims plus an edge.
const defaultJaccardAlignThreshold = 0.6

func (s DualConfidence) Run(ctx context.Context, in searchcore.Input, deps searchcore.Deps) (searchcore.Output, error) {
	// Resolve tuning constants: prefer values from Budget (wired from config),
	// fall back to the built-in defaults so behaviour is unchanged when unset.
	jaccardThreshold := in.Budget.JaccardAlignThreshold
	if jaccardThreshold <= 0 {
		jaccardThreshold = defaultJaccardAlignThreshold
	}

	candidates := 3
	if in.Budget.MaxAdapterCalls > 0 {
		if c := in.Budget.MaxAdapterCalls / 3; c < candidates {
			candidates = c
		}
		if candidates < 1 {
			candidates = 1
		}
	}

	var (
		claimIDs    []uuid.UUID
		sourcesUsed []searchcore.SourceUsage
		lastSynth   string
	)

	// One search up front; carve 3-hit windows per candidate. LDR's
	// dual_confidence likewise operates on a candidate set rather than
	// re-querying per iteration.
	hits, err := deps.Adapters.Search(ctx, "searxng", in.Question, 3*candidates+2)
	if err != nil {
		if deps.Logger != nil {
			deps.Logger.Warn("searxng error, continuing", "err", err.Error())
		}
		hits = nil
	}
	sourcesUsed = append(sourcesUsed, searchcore.SourceUsage{
		SourceID: "searxng", AdapterID: "searxng",
		NHits: len(hits), AvgTrust: 0.4,
	})

	for cand := 0; cand < candidates; cand++ {
		if err := ctx.Err(); err != nil {
			return searchcore.Output{Summary: lastSynth, StoppedReason: "ctx_done"}, err
		}
		start := cand * 3
		if start >= len(hits) {
			break
		}
		end := start + 3
		if end > len(hits) {
			end = len(hits)
		}
		window := hits[start:end]

		passA, err := s.askPass(ctx, deps, in.Question, window, passADeclarative)
		if err != nil {
			return searchcore.Output{Summary: lastSynth, StoppedReason: "llm_error"}, fmt.Errorf("candidate %d pass A: %w", cand, err)
		}
		passB, err := s.askPass(ctx, deps, in.Question, window, passBDefensible)
		if err != nil {
			return searchcore.Output{Summary: lastSynth, StoppedReason: "llm_error"}, fmt.Errorf("candidate %d pass B: %w", cand, err)
		}

		ids, synth, err := s.resolveCandidate(ctx, deps, in, window, passA, passB, jaccardThreshold)
		if err != nil {
			return searchcore.Output{Summary: lastSynth, StoppedReason: "sink_error"}, fmt.Errorf("candidate %d: %w", cand, err)
		}
		claimIDs = append(claimIDs, ids...)
		if synth != "" {
			lastSynth = synth
		}
	}

	if err := deps.Sink.Flush(ctx); err != nil && deps.Logger != nil {
		deps.Logger.Warn("sink flush at strategy end failed", "err", err.Error())
	}
	return searchcore.Output{
		Summary:       lastSynth,
		ClaimIDs:      claimIDs,
		SourcesUsed:   sourcesUsed,
		StoppedReason: "candidates_complete",
	}, nil
}

// resolveCandidate emits the claims, edges, and evidence for one candidate
// after both LLM passes have returned. Aligned passes → one canonical claim
// (and a sibling+supports edge if the two phrasings differ); divergent passes
// → two claims + a contradicts edge, both forced to ModeFresh.
func (s DualConfidence) resolveCandidate(
	ctx context.Context, deps searchcore.Deps, in searchcore.Input,
	window []searchcore.AdapterHit, passA, passB llmPass, jaccardThreshold float64,
) ([]uuid.UUID, string, error) {
	aligned := jaccardAligned(passA.text, passB.text, jaccardThreshold)
	switch {
	case aligned && passA.text != "":
		cid, err := deps.Sink.EmitClaim(ctx, searchcore.Claim{
			RunID: in.RunID, QuestionID: in.QuestionID,
			StrategyID: s.ID(), Mode: in.Mode,
			Text: passA.text, NSources: len(window), TraceID: passA.traceID,
		})
		if err != nil {
			return nil, "", fmt.Errorf("emit aligned claim: %w", err)
		}
		ids := []uuid.UUID{cid}
		if passB.text != "" && passB.text != passA.text {
			bid, err := deps.Sink.EmitClaim(ctx, searchcore.Claim{
				RunID: in.RunID, QuestionID: in.QuestionID,
				StrategyID: s.ID(), Mode: in.Mode,
				Text: passB.text, NSources: len(window), TraceID: passB.traceID,
			})
			if err == nil {
				_ = deps.Sink.EmitEdge(ctx, searchcore.ClaimEdge{
					SrcClaimID: cid, DstClaimID: bid,
					Kind: searchcore.EdgeSupports, Weight: 1.0,
				})
				ids = append(ids, bid)
			}
		}
		s.emitEvidence(ctx, deps, cid, window)
		return ids, passA.text, nil

	case !aligned && passA.text != "" && passB.text != "":
		aid, err := deps.Sink.EmitClaim(ctx, searchcore.Claim{
			RunID: in.RunID, QuestionID: in.QuestionID,
			StrategyID: s.ID(), Mode: searchcore.ModeFresh,
			Text: passA.text, NSources: len(window), TraceID: passA.traceID,
		})
		if err != nil {
			return nil, "", fmt.Errorf("emit divergent claim A: %w", err)
		}
		bid, err := deps.Sink.EmitClaim(ctx, searchcore.Claim{
			RunID: in.RunID, QuestionID: in.QuestionID,
			StrategyID: s.ID(), Mode: searchcore.ModeFresh,
			Text: passB.text, NSources: len(window), TraceID: passB.traceID,
		})
		if err != nil {
			return nil, "", fmt.Errorf("emit divergent claim B: %w", err)
		}
		if err := deps.Sink.EmitEdge(ctx, searchcore.ClaimEdge{
			SrcClaimID: aid, DstClaimID: bid,
			Kind: searchcore.EdgeContradicts, Weight: 1.0,
		}); err != nil && deps.Logger != nil {
			deps.Logger.Warn("emit contradicts edge failed", "err", err.Error())
		}
		s.emitEvidence(ctx, deps, aid, window)
		s.emitEvidence(ctx, deps, bid, window)
		return []uuid.UUID{aid, bid}, passA.text, nil
	}
	// Either pass returned empty text — skip silently. LDR's reject-on-empty
	// path lives in the constraint-checker layer that this port omits.
	return nil, "", nil
}

type passKind int

const (
	passADeclarative passKind = iota
	passBDefensible
)

type llmPass struct {
	text    string
	traceID *uuid.UUID
}

func (s DualConfidence) askPass(ctx context.Context, deps searchcore.Deps, question string, hits []searchcore.AdapterHit, kind passKind) (llmPass, error) {
	var b strings.Builder
	b.WriteString("Question: ")
	b.WriteString(question)
	b.WriteString("\n\nEvidence:\n")
	for i, h := range hits {
		fmt.Fprintf(&b, "[%d] %s — %s\n%s\n\n", i+1, h.Title, h.URL, h.Snippet)
	}
	var system, instruction string
	switch kind {
	case passADeclarative:
		system = "You are a careful research assistant. Given the evidence, answer with one short declarative sentence — no hedging, no qualifications, no preamble."
		instruction = "Answer the question with a single declarative claim about the subject, grounded strictly in the evidence above."
	case passBDefensible:
		system = "You are a careful research assistant. Given the evidence, state the most defensible position on the question. Prefer caution; if the evidence supports only a narrow claim, state that narrow claim."
		instruction = "State the most defensible position on the question, grounded strictly in the evidence above. One short sentence."
	}
	b.WriteString(instruction)

	resp, err := deps.LLM.Complete(ctx, llmclient.ChatRequest{System: system, User: b.String()})
	if err != nil {
		return llmPass{}, err
	}
	traceID := resp.TraceID
	return llmPass{text: strings.TrimSpace(resp.Text), traceID: &traceID}, nil
}

func (s DualConfidence) emitEvidence(ctx context.Context, deps searchcore.Deps, claimID uuid.UUID, hits []searchcore.AdapterHit) {
	for _, h := range hits {
		_, _ = deps.Sink.EmitEvidence(ctx, searchcore.Evidence{
			ClaimID: claimID, SourceID: "searxng", SourceTrust: h.Trust,
			URL: h.URL, Snippet: h.Snippet,
		})
	}
}

// jaccardAligned reports whether two strings agree at or above threshold by
// token-set Jaccard similarity. tokenize() is package-shared with
// evidence_based_v2.go's jaccardTokens helper.
func jaccardAligned(a, b string, threshold float64) bool {
	at := tokenize(a)
	bt := tokenize(b)
	if len(at) == 0 || len(bt) == 0 {
		return false
	}
	inter := 0
	for tok := range at {
		if _, ok := bt[tok]; ok {
			inter++
		}
	}
	union := len(at) + len(bt) - inter
	if union == 0 {
		return false
	}
	return float64(inter)/float64(union) >= threshold
}

// tokenize lowercases, strips non-alphanumeric, and whitespace-splits s into
// a set of token strings. Package-level so evidence_based_v2's jaccardTokens
// can share the same normalization.
func tokenize(s string) map[string]struct{} {
	out := map[string]struct{}{}
	var cur strings.Builder
	flush := func() {
		if cur.Len() == 0 {
			return
		}
		out[cur.String()] = struct{}{}
		cur.Reset()
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z':
			cur.WriteByte(c + ('a' - 'A'))
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
			cur.WriteByte(c)
		default:
			flush()
		}
	}
	flush()
	return out
}

func init() {
	searchcore.Register(DualConfidence{})
}
