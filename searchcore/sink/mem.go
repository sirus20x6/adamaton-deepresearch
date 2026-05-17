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
	Orphans  []searchcore.OrphanRow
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

func (s *MemSink) PersistOrphans(_ context.Context, rows []searchcore.OrphanRow) error {
	if len(rows) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range rows {
		if r.ID == uuid.Nil {
			r.ID = uuid.New()
		}
		s.Orphans = append(s.Orphans, r)
	}
	return nil
}

func (s *MemSink) MarkResurrected(_ context.Context, runID, questionID uuid.UUID, hitURLs []string, iter int) error {
	if len(hitURLs) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(hitURLs))
	for _, u := range hitURLs {
		set[u] = struct{}{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.Orphans {
		o := &s.Orphans[i]
		if o.RunID != runID || o.QuestionID != questionID {
			continue
		}
		if o.ResurrectedInIter != nil {
			continue
		}
		if _, hit := set[o.Hit.URL]; !hit {
			continue
		}
		v := iter
		o.ResurrectedInIter = &v
	}
	return nil
}

func (s *MemSink) Flush(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Flushes++
	return nil
}

var _ searchcore.ClaimSink = (*MemSink)(nil)
