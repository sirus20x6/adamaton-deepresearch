package sink

import (
	"context"

	"go.temporal.io/sdk/workflow"
)

// NewFlusherForWorkflow returns a Flusher that executes WriteClaimBatch
// via the given workflow.Context. Use this when constructing the PgSink
// from inside a strategy workflow (B.5):
//
//	pgSink := sink.NewPg(sink.NewFlusherForWorkflow(ctx))
//	deps.Sink = pgSink
//
// The activity is registered with the searchcore activities namespace
// (see deepresearch/searchcore/activities/write_claim_batch.go). The
// activity name string is ActWriteClaimBatchName, duplicated in this
// package to avoid an import cycle (sink → activities → sink).
//
// The Flusher signature takes a context.Context, but inside a workflow
// the workflow.Context (`wfCtx`) is the one Temporal cares about — the
// stdlib context is ignored. The Flusher is only ever called from
// strategy workflow code that already holds `wfCtx`.
func NewFlusherForWorkflow(wfCtx workflow.Context) Flusher {
	return func(_ context.Context, b Batch) error {
		var out struct {
			InsertedClaims   int
			InsertedEvidence int
			InsertedEdges    int
		}
		return workflow.ExecuteActivity(wfCtx, ActWriteClaimBatchName, b).Get(wfCtx, &out)
	}
}
