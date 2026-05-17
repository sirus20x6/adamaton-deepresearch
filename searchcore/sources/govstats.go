package sources

import (
	"context"
	"log"
	"sync"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// GovStats is a placeholder for government/statistics data sources
// (data.gov, census.gov, BLS, etc.). Trust = 0.9 — primary government
// data is treated as highly authoritative — but Phase B does not yet
// resolve any concrete endpoints. Search returns an empty result set
// and Fetch returns ErrNotApplicable. Phase C revisits.
//
// We register it now so strategies that name "govstats" as an adapter
// hint don't fail open during AdapterSet.Has() checks.
type GovStats struct{}

func NewGovStats() *GovStats { return &GovStats{} }

func (g *GovStats) ID() string     { return "govstats" }
func (g *GovStats) Trust() float64 { return 0.9 }

var govstatsLogOnce sync.Once

func (g *GovStats) logUnimplemented() {
	govstatsLogOnce.Do(func() {
		log.Println("govstats: not yet implemented")
	})
}

func (g *GovStats) Search(ctx context.Context, query string, n int) ([]searchcore.AdapterHit, error) {
	g.logUnimplemented()
	return []searchcore.AdapterHit{}, nil
}

func (g *GovStats) Fetch(ctx context.Context, hitURL string) (searchcore.AdapterContent, error) {
	g.logUnimplemented()
	return searchcore.AdapterContent{URL: hitURL}, ErrNotApplicable
}
