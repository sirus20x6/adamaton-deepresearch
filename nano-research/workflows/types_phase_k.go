package workflows

// Phase K additions to the workflow type/constant surface. Kept in a
// separate file from types.go per the Phase K integration note
// (INTEGRATION_K.md at repo root): the canonical types.go is
// off-limits to that ticket; this file is the staging ground until
// the constants land there as part of a later cleanup pass.
const (
	// ActDispatchBlackwell registers the EXECUTION-stage real-GPU
	// dispatch activity (activities.DispatchBlackwellDeps.DispatchToBlackwell).
	ActDispatchBlackwell = "DispatchBlackwell"
)
