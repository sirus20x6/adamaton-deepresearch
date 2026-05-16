package workflows

// Phase L additions to the workflow type/constant surface. Kept in a
// separate file from types.go per the Phase L integration note
// (INTEGRATION_L.md at repo root): the canonical types.go is off-limits
// to that ticket; this file is the staging ground until the constants
// land there as part of a later cleanup pass.
//
// Mirrors the Phase K pattern (types_phase_k.go) — same staging
// convention, same fold-in instructions in INTEGRATION_L.md.
const (
	// ActPreflight registers the post-CODING syntax-check activity
	// (activities.PreflightDeps.Preflight).
	ActPreflight = "Preflight"

	// ActDebugCode registers the LLM-driven repair activity used by both
	// CODING and EXECUTION debug loops (activities.DebugDeps.DebugCode).
	ActDebugCode = "DebugCode"
)
