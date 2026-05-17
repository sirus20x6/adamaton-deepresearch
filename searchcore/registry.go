package searchcore

import "fmt"

// Registry maps Strategy.ID() to a Strategy instance. Strategies register
// themselves via init() in their own package (see strategies/*.go in B.5).
// The dispatcher resolves by ID at workflow start.
//
// Not concurrent-safe at registration time — registration happens during
// process startup before workflows execute. Lookups after that point are
// safe (map is read-only).
var registry = map[string]Strategy{}

// Register adds a strategy to the package-global registry. Call from init().
// Panics on duplicate ID — strategies are stable identifiers and a clash
// indicates a build-time mistake.
func Register(s Strategy) {
	id := s.ID()
	if id == "" {
		panic("searchcore: Strategy with empty ID() registered")
	}
	if _, exists := registry[id]; exists {
		panic(fmt.Sprintf("searchcore: duplicate Strategy ID %q", id))
	}
	registry[id] = s
}

// Lookup returns the strategy registered for id, or false if none.
func Lookup(id string) (Strategy, bool) {
	s, ok := registry[id]
	return s, ok
}

// IDs returns all registered strategy IDs in alphabetical order.
// Used by the dispatch workflow's validation and by deepsearch-bench's
// --arm flag completion.
func IDs() []string {
	out := make([]string, 0, len(registry))
	for id := range registry {
		out = append(out, id)
	}
	sortStrings(out)
	return out
}

// sortStrings is a deliberately tiny dependency: stdlib sort would be fine
// but keeps the import set minimal. Replace with sort.Strings() any time.
func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}
