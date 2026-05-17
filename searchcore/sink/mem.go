// Package sink provides ClaimSink implementations for production (postgres.go)
// and tests (mem.go). Strategies inject the appropriate sink via searchcore.Deps.
package sink

import (
	"context"
	"sync"

	"github.com/google/uuid"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// MemSink is an in-memory ClaimSink that accumulates emitted rows for
// inspection in tests. Safe for sequential use; not safe for concurrent
// calls (matches the production contract).
//
// Phase C's critique strategy will also use this sink to inspect what
// a child strategy WOULD have written before approving the writes.
type MemSink struct {
	mu       sync.Mutex
	Claims   []searchcore.Claim
	Evidence []searchcore.Evidence
	Edges    []searchcore.ClaimEdge
	Flushes  int
}

func New() *MemSink { return &MemSink{} }

func (s *MemSink) EmitClaim(_ context.Context, c searchcore.Claim) (uuid.UUID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.ID == uuid.Nil {
		c.ID = uuid.New()
	}
	s.Claims = append(s.Claims, c)
	return c.ID, nil
}

func (s *MemSink) EmitEvidence(_ context.Context, e searchcore.Evidence) (uuid.UUID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.ID == uuid.Nil {
		e.ID = uuid.New()
	}
	s.Evidence = append(s.Evidence, e)
	return e.ID, nil
}

func (s *MemSink) EmitEdge(_ context.Context, e searchcore.ClaimEdge) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.ID == uuid.Nil {
		e.ID = uuid.New()
	}
	s.Edges = append(s.Edges, e)
	return nil
}

func (s *MemSink) Flush(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Flushes++
	return nil
}

var _ searchcore.ClaimSink = (*MemSink)(nil)
