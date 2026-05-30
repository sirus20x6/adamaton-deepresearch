// Package activities contains the Temporal activity wrappers that
// strategies invoke for I/O. The Adapter activities here are thin
// shims over searchcore/sources so adapters themselves stay free of
// Temporal imports and can be unit-tested as pure Go.
package activities

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/activity"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
	"github.com/sirus20x6/adamaton-deepresearch/searchcore/sources"
)

// Activity name constants. Strategies reference these via
// workflow.ExecuteActivity; keeping them as exported consts avoids
// stringly-typed bugs in B.5 / B.6.
const (
	ActAdapterSearch = "AdapterSearch"
	ActAdapterFetch  = "AdapterFetch"
)

// AdapterDeps holds the production AdapterSet for the worker. Bind once
// at worker startup, then register the methods as Temporal activities.
type AdapterDeps struct {
	Set *sources.SetImpl
}

type AdapterSearchInput struct {
	AdapterID string
	Query     string
	N         int
}

type AdapterSearchOutput struct {
	Hits []searchcore.AdapterHit
}

func (d *AdapterDeps) AdapterSearch(ctx context.Context, in AdapterSearchInput) (AdapterSearchOutput, error) {
	hits, err := d.Set.Search(ctx, in.AdapterID, in.Query, in.N)
	if err != nil {
		activity.GetLogger(ctx).Error("AdapterSearch failed",
			"adapter_id", in.AdapterID,
			"query", in.Query,
			"n", in.N,
			"error", err.Error(),
		)
		return AdapterSearchOutput{}, fmt.Errorf("AdapterSearch %s: %w", in.AdapterID, err)
	}
	return AdapterSearchOutput{Hits: hits}, nil
}

type AdapterFetchInput struct {
	AdapterID string
	URL       string
}

type AdapterFetchOutput struct {
	Content searchcore.AdapterContent
}

func (d *AdapterDeps) AdapterFetch(ctx context.Context, in AdapterFetchInput) (AdapterFetchOutput, error) {
	c, err := d.Set.Fetch(ctx, in.AdapterID, in.URL)
	if err != nil {
		activity.GetLogger(ctx).Error("AdapterFetch failed",
			"adapter_id", in.AdapterID,
			"url", in.URL,
			"error", err.Error(),
		)
		return AdapterFetchOutput{}, fmt.Errorf("AdapterFetch %s %s: %w", in.AdapterID, in.URL, err)
	}
	return AdapterFetchOutput{Content: c}, nil
}
