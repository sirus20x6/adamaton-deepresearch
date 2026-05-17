// Package sources holds source adapters: pluggable retrieval backends
// (web, arxiv, github, gov-stats, ...). Each adapter is registered with
// a unique ID and a base trust prior; strategies select adapters via
// AdapterSet (defined in searchcore/deps.go).
//
// The Adapter interface is decoupled from Temporal: a plain Go method
// set so adapters can be unit-tested without a Temporal worker. The
// AdapterFetch Temporal activity (activities/adapter_fetch.go) is a
// thin wrapper that exists only to give strategies safe retries and
// timeouts; adapters themselves are pure I/O.
package sources

import (
	"context"
	"errors"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// Adapter is the contract source adapters implement.
// Trust is the BASE prior; per-result trust can be modulated by the strategy
// (e.g. downweight a result whose author overlaps with an already-cited
// source). Phase C source-trust LEARNING will live in evo.source_trust
// and is not this task's concern.
type Adapter interface {
	ID() string
	Trust() float64
	Search(ctx context.Context, query string, n int) ([]searchcore.AdapterHit, error)
	Fetch(ctx context.Context, hitURL string) (searchcore.AdapterContent, error)
}

// ErrNotApplicable is returned by adapters whose ID doesn't match a
// requested operation. Useful when AdapterSet.Search(adapterID, ...)
// resolves to a stub adapter (e.g. govstats in Phase B).
var ErrNotApplicable = errors.New("sources: adapter not applicable / not yet implemented")

// SetImpl is the production AdapterSet — a static map of registered adapters.
// Constructed once at worker startup; methods are safe for concurrent reads.
type SetImpl struct {
	adapters map[string]Adapter
}

func NewSet(adapters ...Adapter) *SetImpl {
	m := make(map[string]Adapter, len(adapters))
	for _, a := range adapters {
		m[a.ID()] = a
	}
	return &SetImpl{adapters: m}
}

func (s *SetImpl) Has(id string) bool {
	_, ok := s.adapters[id]
	return ok
}

func (s *SetImpl) Search(ctx context.Context, adapterID, query string, n int) ([]searchcore.AdapterHit, error) {
	a, ok := s.adapters[adapterID]
	if !ok {
		return nil, errors.New("sources: unknown adapter ID: " + adapterID)
	}
	return a.Search(ctx, query, n)
}

func (s *SetImpl) Fetch(ctx context.Context, adapterID, hitURL string) (searchcore.AdapterContent, error) {
	a, ok := s.adapters[adapterID]
	if !ok {
		return searchcore.AdapterContent{}, errors.New("sources: unknown adapter ID: " + adapterID)
	}
	return a.Fetch(ctx, hitURL)
}

// Compile-time assertion that SetImpl satisfies the strategy-facing interface.
var _ searchcore.AdapterSet = (*SetImpl)(nil)
