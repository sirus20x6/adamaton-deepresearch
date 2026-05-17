// Package searchcore is the Go-native retrieval core for deep research.
// It replaces the upstream Python LDR (LearningCircuit/local-deep-research)
// with a Temporal-orchestrated implementation that emits a claim/evidence
// graph (evo.research_claims / research_evidence / claim_edges) instead of
// free-text findings.
//
// Strategies are pure Go orchestrators (Strategy interface in types.go);
// each registered strategy is invoked from a Temporal child workflow
// (workflows/) which calls leaf activities (activities/) for adapter
// fetches, LLM calls, and graph batch writes. Source adapters (sources/)
// abstract retrieval over searxng/arxiv/github/govstats.
//
// The package is composed into nano-research's DEEP_SEARCH stage via
// StrategyDispatchWorkflow. See deepresearch/searchcore/README.md (Phase B.1)
// for the layered design and the umbrella plan at
// ~/.claude/plans/frolicking-churning-bubble.md for the full roadmap.
//
// Phase B ships minimal Strategy + 5 ports. Phase C adds confidence,
// adversarial replay, deep-read, multi-pass synthesis. Don't bake C
// assumptions into B's interface — but do leave clean hooks (Mode flag,
// ClaimSink interception).
package searchcore
