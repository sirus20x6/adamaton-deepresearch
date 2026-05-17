package strategies

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamaton-core/llmclient"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// EvidenceBasedV2 is the Phase-B port of LDR's evidence_based_strategy_v2:
//
//	/thearray/git/evo/deepresearch/src/local_deep_research/advanced_search_system/strategies/evidence_based_strategy_v2.py
//
// Three v2 properties the port preserves:
//  1. Explicit evidence-to-claim binding (every claim has ≥1 evidence row).
//  2. Per-evidence stance: SUPPORT / CONTRADICT / IRRELEVANT (irrelevant dropped).
//  3. Synthesis ranks canonical claims by len(evidence) × avg(trust).
//
// Phase B schema gap: Evidence has no `stance` column (Phase C adds one).
// Until then, contradicting evidence keeps its polarity in-band via a
// "(contradicts) " prefix on the Snippet. Edges (Kind=contradicts) are
// emitted only between two DIFFERENT canonical claims that disagreed.
type EvidenceBasedV2 struct{}

func (EvidenceBasedV2) ID() string { return "evidence_based_v2" }

func (EvidenceBasedV2) QuestionClass() []string {
	return []string{"factual", "explanatory", "contested"}
}

// Tunables — not yet promoted to Input.Budget knobs.
const (
	ebv2JaccardThreshold = 0.7
	ebv2HitsPerAdapter   = 5
	ebv2TopClaimsInSum   = 5
)

// ebv2Adapters: breadth (searxng) + depth (arxiv). Stable order so tests
// and SourcesUsed are deterministic.
var ebv2Adapters = []struct {
	id       string
	avgTrust float64
}{
	{"searxng", 0.4},
	{"arxiv", 0.7},
}

// ebv2Judgement is one parsed LLM call (one per (adapter, hit)).
type ebv2Judgement struct {
	stance  string // "support" | "contradict" | "irrelevant"
	claim   string
	hit     searchcore.AdapterHit
	source  string // adapter id
	traceID uuid.UUID
}

// Run: (1) search searxng+arxiv, dedupe by URL; (2) per-hit LLM stance call;
// (3) group judgements by token-Jaccard on the stated claim text; (4) emit
// Claim+Evidence per group, plus contradicts-edges between distinct groups;
// (5) synthesis ranks groups by len(evidence) × avg(trust).
func (s EvidenceBasedV2) Run(ctx context.Context, in searchcore.Input, deps searchcore.Deps) (searchcore.Output, error) {
	// Phase 1: search both adapters; dedupe by URL.
	var (
		allHits     []searchcore.AdapterHit
		hitSource   = map[string]string{} // url → adapter id
		sourcesUsed []searchcore.SourceUsage
		seen        = map[string]struct{}{}
		callsLeft   = in.Budget.MaxAdapterCalls
	)
	for _, a := range ebv2Adapters {
		if err := ctx.Err(); err != nil {
			return searchcore.Output{StoppedReason: "ctx_done"}, err
		}
		if in.Budget.MaxAdapterCalls > 0 && callsLeft <= 0 {
			break
		}
		if !deps.Adapters.Has(a.id) {
			continue
		}
		hits, err := deps.Adapters.Search(ctx, a.id, in.Question, ebv2HitsPerAdapter)
		if err != nil {
			if deps.Logger != nil {
				deps.Logger.WithField("adapter", a.id).Warn("adapter search failed", "err", err.Error())
			}
			hits = nil
		}
		callsLeft--
		sourcesUsed = append(sourcesUsed, searchcore.SourceUsage{
			SourceID: a.id, AdapterID: a.id, NHits: len(hits), AvgTrust: a.avgTrust,
		})
		for _, h := range hits {
			if _, dup := seen[h.URL]; dup {
				continue
			}
			seen[h.URL] = struct{}{}
			allHits = append(allHits, h)
			hitSource[h.URL] = a.id
		}
	}

	if len(allHits) == 0 {
		return searchcore.Output{
			Summary:       "",
			SourcesUsed:   sourcesUsed,
			StoppedReason: "no_hits",
		}, nil
	}

	// Phase 2: per-hit LLM stance + claim extraction.
	var (
		judgements []ebv2Judgement
	)
	for _, h := range allHits {
		if err := ctx.Err(); err != nil {
			return searchcore.Output{StoppedReason: "ctx_done"}, err
		}
		prompt := buildEBV2Prompt(in.Question, h)
		resp, err := deps.LLM.Complete(ctx, llmclient.ChatRequest{
			System: "You are a careful evidence-stance judge. For each snippet, answer with STANCE: support|contradict|irrelevant and, when not irrelevant, CLAIM: <one-sentence canonical claim>. Be terse — single line per field.",
			User:   prompt,
		})
		if err != nil {
			// One flaky LLM call: drop this hit, don't abort the run.
			if deps.Logger != nil {
				deps.Logger.Warn("llm judgement failed", "err", err.Error(), "url", h.URL)
			}
			continue
		}
		stance, claim := parseEBV2Response(resp.Text)
		if stance == "" || stance == "irrelevant" || claim == "" {
			// Irrelevant or unparseable — drop.
			continue
		}
		judgements = append(judgements, ebv2Judgement{
			stance:  stance,
			claim:   claim,
			hit:     h,
			source:  hitSource[h.URL],
			traceID: resp.TraceID,
		})
	}

	if len(judgements) == 0 {
		return searchcore.Output{
			Summary:       "",
			SourcesUsed:   sourcesUsed,
			StoppedReason: "no_relevant_evidence",
		}, nil
	}

	// Phase 3: group judgements into canonical claims by token-Jaccard.
	// canonText[i] = first judgement's claim text in group i (deterministic
	// because judgements iterate in allHits order = search-result order).
	var (
		groups    [][]int
		canonText []string
	)
	for ji, j := range judgements {
		assigned := false
		for gi, g := range groups {
			if jaccardTokens(canonText[gi], j.claim) >= ebv2JaccardThreshold {
				groups[gi] = append(g, ji)
				assigned = true
				break
			}
		}
		if !assigned {
			groups = append(groups, []int{ji})
			canonText = append(canonText, j.claim)
		}
	}

	// Phase 4: emit Claim + Evidence per group. Track group claim IDs for
	// edge emission below.
	var (
		claimIDs      []uuid.UUID
		canonClaimID  = make([]uuid.UUID, len(groups))
		canonEvCount  = make([]int, len(groups))
		canonTrustSum = make([]float64, len(groups))
	)
	for gi, members := range groups {
		if strings.TrimSpace(canonText[gi]) == "" {
			continue
		}
		var traceRef *uuid.UUID
		if len(members) > 0 {
			t := judgements[members[0]].traceID
			traceRef = &t
		}
		claim := searchcore.Claim{
			RunID:      in.RunID,
			QuestionID: in.QuestionID,
			StrategyID: "evidence_based_v2",
			Mode:       in.Mode,
			Text:       canonText[gi],
			NSources:   len(members),
			TraceID:    traceRef,
		}
		cid, err := deps.Sink.EmitClaim(ctx, claim)
		if err != nil {
			return searchcore.Output{StoppedReason: "sink_error"}, fmt.Errorf("emit claim group %d: %w", gi, err)
		}
		canonClaimID[gi] = cid
		claimIDs = append(claimIDs, cid)

		for _, ji := range members {
			j := judgements[ji]
			snippet := j.hit.Snippet
			if j.stance == "contradict" {
				// Polarity flag (Phase B has no Evidence.stance column).
				snippet = "(contradicts) " + snippet
			}
			ev := searchcore.Evidence{
				ClaimID:     cid,
				SourceID:    j.source,
				SourceTrust: j.hit.Trust,
				URL:         j.hit.URL,
				Snippet:     snippet,
			}
			if _, err := deps.Sink.EmitEvidence(ctx, ev); err != nil {
				return searchcore.Output{StoppedReason: "sink_error"}, fmt.Errorf("emit evidence group %d: %w", gi, err)
			}
			canonEvCount[gi]++
			canonTrustSum[gi] += j.hit.Trust
		}
	}

	// Phase 4b: contradicts edges between distinct canonical claims.
	// Self-edges suppressed; (src,dst) pairs deduped.
	type edgeKey struct{ src, dst uuid.UUID }
	emittedEdges := map[edgeKey]struct{}{}
	for gi, members := range groups {
		if canonClaimID[gi] == uuid.Nil {
			continue
		}
		for _, ji := range members {
			j := judgements[ji]
			if j.stance != "contradict" {
				continue
			}
			bestGI := -1
			bestScore := ebv2JaccardThreshold
			for kgi := range groups {
				if canonClaimID[kgi] == uuid.Nil {
					continue
				}
				if sc := jaccardTokens(canonText[kgi], j.claim); sc > bestScore {
					bestScore = sc
					bestGI = kgi
				}
			}
			if bestGI < 0 || bestGI == gi {
				continue
			}
			key := edgeKey{src: canonClaimID[gi], dst: canonClaimID[bestGI]}
			if _, dup := emittedEdges[key]; dup {
				continue
			}
			emittedEdges[key] = struct{}{}
			if err := deps.Sink.EmitEdge(ctx, searchcore.ClaimEdge{
				SrcClaimID: key.src, DstClaimID: key.dst,
				Kind: searchcore.EdgeContradicts, Weight: 1.0,
			}); err != nil {
				return searchcore.Output{StoppedReason: "sink_error"}, fmt.Errorf("emit edge: %w", err)
			}
		}
	}

	// Phase 5: synthesis ranks by len(evidence) × avg(trust); ties by text.
	type ranked struct {
		text  string
		score float64
		nEv   int
	}
	var ranks []ranked
	for gi := range groups {
		if canonClaimID[gi] == uuid.Nil || canonEvCount[gi] == 0 {
			continue
		}
		avg := canonTrustSum[gi] / float64(canonEvCount[gi])
		ranks = append(ranks, ranked{
			text: canonText[gi], score: float64(canonEvCount[gi]) * avg, nEv: canonEvCount[gi],
		})
	}
	sort.Slice(ranks, func(i, j int) bool {
		if ranks[i].score != ranks[j].score {
			return ranks[i].score > ranks[j].score
		}
		return ranks[i].text < ranks[j].text
	})
	var sb strings.Builder
	sb.WriteString("Top claims by evidence weight:\n")
	for i, r := range ranks {
		if i >= ebv2TopClaimsInSum {
			break
		}
		fmt.Fprintf(&sb, "%d. %s (n=%d, score=%.2f)\n", i+1, r.text, r.nEv, r.score)
	}

	if err := deps.Sink.Flush(ctx); err != nil && deps.Logger != nil {
		deps.Logger.Warn("sink flush at strategy end failed", "err", err.Error())
	}

	return searchcore.Output{
		Summary:       strings.TrimSpace(sb.String()),
		ClaimIDs:      claimIDs,
		SourcesUsed:   sourcesUsed,
		StoppedReason: "scan_complete",
	}, nil
}

// buildEBV2Prompt: terse two-line stance prompt the parser splits on.
func buildEBV2Prompt(question string, h searchcore.AdapterHit) string {
	return fmt.Sprintf(
		"Question: %s\n\nEvidence snippet (from %s):\n%s\n\n"+
			"Does this snippet SUPPORT, CONTRADICT, or is IRRELEVANT to the question?"+
			" If support/contradict, restate the specific claim it supports/contradicts as ONE sentence."+
			" Output exactly two lines:\nSTANCE: support|contradict|irrelevant\nCLAIM: <text or empty for irrelevant>\n",
		question, h.URL, h.Snippet,
	)
}

// parseEBV2Response splits "STANCE: x\nCLAIM: y" into (stance, claim).
// Tolerant of case, blank lines between markers, and pipe-separated noise
// after STANCE (LLMs sometimes echo prompt alternatives verbatim).
// Returns ("irrelevant", "") when the stance can't be parsed.
func parseEBV2Response(text string) (stance, claim string) {
	lines := strings.Split(text, "\n")
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if strings.HasPrefix(line, "STANCE:") {
			stance = strings.ToLower(strings.TrimSpace(strings.TrimPrefix(line, "STANCE:")))
			if idx := strings.IndexAny(stance, " |\t,"); idx >= 0 {
				stance = stance[:idx]
			}
		} else if strings.HasPrefix(line, "CLAIM:") {
			rest := strings.TrimSpace(strings.TrimPrefix(line, "CLAIM:"))
			if rest != "" {
				claim = rest
			} else {
				for j := i + 1; j < len(lines); j++ {
					next := strings.TrimSpace(lines[j])
					if next == "" {
						continue
					}
					if strings.HasPrefix(next, "STANCE:") {
						break
					}
					claim = next
					break
				}
			}
		}
	}
	switch stance {
	case "support", "contradict", "irrelevant":
	default:
		stance = "irrelevant"
		claim = ""
	}
	if stance == "irrelevant" {
		claim = ""
	}
	return stance, claim
}

// jaccardTokens returns the token-set Jaccard similarity of a and b using
// the package-level tokenize() (defined in dual_confidence.go — same
// lowercased-alphanumeric normalization, reused so both strategies share
// "are these two claims about the same thing?"). 0 for either-side-empty.
func jaccardTokens(a, b string) float64 {
	at := tokenize(a)
	bt := tokenize(b)
	if len(at) == 0 || len(bt) == 0 {
		return 0
	}
	inter := 0
	for tok := range at {
		if _, ok := bt[tok]; ok {
			inter++
		}
	}
	union := len(at) + len(bt) - inter
	if union == 0 {
		return 0
	}
	return float64(inter) / float64(union)
}

func init() {
	searchcore.Register(EvidenceBasedV2{})
}
