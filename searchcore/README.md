# searchcore

Go-native retrieval core for deep research. Replaces upstream Python LDR
(LearningCircuit/local-deep-research) with a Temporal-orchestrated
implementation that emits a claim/evidence graph instead of free-text
findings.

## Layout

- `doc.go` — package overview.
- `types.go` — `Strategy` interface (lands in B.2).
- `deps.go` — `Deps` struct passed into every strategy (lands in B.2).
- `registry.go` — strategy registration + lookup (lands in B.2).
- `sink/` — `ClaimSink` implementations (Postgres + in-memory). Strategies
  never touch the DB directly; they write through a sink so tests can
  intercept (B.3).
- `sources/` — `Adapter` interface and concrete source adapters
  (searxng, arxiv, github, govstats). One adapter per upstream (B.4).
- `strategies/` — concrete `Strategy` orchestrators (focused-iteration,
  source-based, etc.). Pure Go, no Temporal API surface — they're driven
  by `workflows/` (B.5).
- `workflows/` — Temporal child workflows (e.g. `StrategyDispatchWorkflow`)
  that invoke a registered strategy and wire activities. (B.5 / B.6).
- `activities/` — leaf Temporal activities: adapter fetch, LLM call,
  graph batch write (B.5).

## Phasing

- **Phase B (in progress, B.1–B.6):** minimal `Strategy` + 5 source ports,
  graph writes via `ClaimSink`, swapped into nano-research's `DEEP_SEARCH`
  stage.
- **Phase C (TODO, not yet scaffolded):** confidence scoring, adversarial
  replay, deep-read pass, multi-pass synthesis. The B-phase interface
  leaves hooks for these (`Mode` flag, sink interception) but doesn't
  implement them.

See the umbrella plan at `~/.claude/plans/frolicking-churning-bubble.md`
for the full roadmap.
