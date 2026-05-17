package sink

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/sirus20x6/adamaton-deepresearch/searchcore"
)

// ActWriteClaimBatchName is the registered Temporal activity name string
// for the WriteClaimBatch activity. Duplicated here (rather than imported
// from searchcore/activities) so this package doesn't pull pgx into test
// contexts that only need the sink. The canonical declaration is in
// searchcore/activities/write_claim_batch.go; keep the two in sync.
const ActWriteClaimBatchName = "WriteClaimBatch"

// Flusher is the function PgSink calls when its in-memory buffer crosses
// MaxRowsPerBatch / MaxAge or when Flush is invoked explicitly.
//
// In production it's the workflow-context flusher returned by
// NewFlusherForWorkflow (in postgres_workflow.go), which executes the
// WriteClaimBatch Temporal activity. In tests it can be any function —
// e.g. one that copies the batch into a slice for inspection.
type Flusher func(ctx context.Context, b Batch) error

// Batch is the activity payload — value types only, no infra refs.
// Size is capped by Pg.MaxRowsPerBatch (default 200) so a serialized
// batch stays well under Temporal's 2 MB activity payload cap.
type Batch struct {
	Claims        []searchcore.Claim
	Evidence      []searchcore.Evidence
	Edges         []searchcore.ClaimEdge
	Orphans       []searchcore.OrphanRow
	Resurrections []ResurrectionUpdate
}

// ResurrectionUpdate is one MarkResurrected call buffered for the flush.
// Applied as an UPDATE in the same txn as the orphan/claim/evidence
// INSERTs. Only stamps rows where resurrected_in_iter IS NULL so a
// Temporal retry won't double-stamp.
type ResurrectionUpdate struct {
	RunID      uuid.UUID
	QuestionID uuid.UUID
	HitURLs    []string
	Iter       int
}

// rowCount is the total number of rows currently buffered. Drives the
// MaxRowsPerBatch flush trigger. Resurrections count as one row each
// since each one is a single UPDATE statement in the flush txn.
func (b Batch) rowCount() int {
	return len(b.Claims) + len(b.Evidence) + len(b.Edges) + len(b.Orphans) + len(b.Resurrections)
}

// PgSink is the production ClaimSink. It buffers Claim/Evidence/Edge rows
// in memory and flushes batches via the supplied Flusher (in production:
// the WriteClaimBatch Temporal activity). At runtime it's owned by a
// single strategy workflow.
//
// Thread-safety: a single strategy run is sequential, but Flush may be
// called from a defer alongside an in-flight Emit*, so the mutex stays.
type PgSink struct {
	mu        sync.Mutex
	buf       Batch
	flush     Flusher
	lastFlush time.Time

	// MaxRowsPerBatch is the row count above which maybeFlush triggers.
	// Defaults to 200; tune down in tests for easier coverage of the
	// flush path. Capped well below Temporal's 2 MB activity payload limit.
	MaxRowsPerBatch int
	// MaxAge is the wall-clock age of the oldest buffered row above which
	// maybeFlush triggers. Defaults to 5 seconds.
	MaxAge time.Duration
}

// NewPg constructs a PgSink that flushes via the given Flusher.
// MaxRowsPerBatch defaults to 200; MaxAge defaults to 5 seconds.
//
// flush may be nil if the sink is only used to buffer rows that the
// caller will inspect manually — but Flush/EmitX will then return an
// error rather than silently dropping data.
func NewPg(flush Flusher) *PgSink {
	return &PgSink{
		flush:           flush,
		MaxRowsPerBatch: 200,
		MaxAge:          5 * time.Second,
		lastFlush:       time.Now(),
	}
}

// EmitClaim buffers a claim. If c.ID is uuid.Nil a fresh UUID is minted
// and stored back on the row. The minted ID is also returned so callers
// can chain Evidence.ClaimID and ClaimEdge.Src/Dst references without
// waiting for a round-trip to Postgres.
func (s *PgSink) EmitClaim(ctx context.Context, c searchcore.Claim) (uuid.UUID, error) {
	s.mu.Lock()
	if c.ID == uuid.Nil {
		c.ID = uuid.New()
	}
	s.buf.Claims = append(s.buf.Claims, c)
	id := c.ID
	s.mu.Unlock()
	if err := s.maybeFlush(ctx); err != nil {
		return uuid.Nil, err
	}
	return id, nil
}

// EmitEvidence buffers an evidence row. See EmitClaim for the ID contract.
func (s *PgSink) EmitEvidence(ctx context.Context, e searchcore.Evidence) (uuid.UUID, error) {
	s.mu.Lock()
	if e.ID == uuid.Nil {
		e.ID = uuid.New()
	}
	s.buf.Evidence = append(s.buf.Evidence, e)
	id := e.ID
	s.mu.Unlock()
	if err := s.maybeFlush(ctx); err != nil {
		return uuid.Nil, err
	}
	return id, nil
}

// EmitEdge buffers a claim-edge row. See EmitClaim for the ID contract.
func (s *PgSink) EmitEdge(ctx context.Context, e searchcore.ClaimEdge) error {
	s.mu.Lock()
	if e.ID == uuid.Nil {
		e.ID = uuid.New()
	}
	s.buf.Edges = append(s.buf.Edges, e)
	s.mu.Unlock()
	return s.maybeFlush(ctx)
}

// PersistOrphans buffers orphan rows for batched insertion. Mints IDs
// for any rows that arrive with uuid.Nil so the call site doesn't need
// to wait for a round-trip before linking.
func (s *PgSink) PersistOrphans(ctx context.Context, rows []searchcore.OrphanRow) error {
	if len(rows) == 0 {
		return nil
	}
	s.mu.Lock()
	for _, r := range rows {
		if r.ID == uuid.Nil {
			r.ID = uuid.New()
		}
		s.buf.Orphans = append(s.buf.Orphans, r)
	}
	s.mu.Unlock()
	return s.maybeFlush(ctx)
}

// MarkResurrected buffers an UPDATE to stamp resurrected_in_iter on the
// matching orphan rows. The activity's UPDATE clause includes
// `resurrected_in_iter IS NULL` so a Temporal retry can't double-stamp.
func (s *PgSink) MarkResurrected(ctx context.Context, runID, questionID uuid.UUID, hitURLs []string, iter int) error {
	if len(hitURLs) == 0 {
		return nil
	}
	s.mu.Lock()
	s.buf.Resurrections = append(s.buf.Resurrections, ResurrectionUpdate{
		RunID:      runID,
		QuestionID: questionID,
		HitURLs:    hitURLs,
		Iter:       iter,
	})
	s.mu.Unlock()
	return s.maybeFlush(ctx)
}

// Flush unconditionally drains whatever is currently buffered. Strategies
// MUST call Flush in a defer at the end of their run; the workflow
// shouldn't end with rows stuck in memory.
func (s *PgSink) Flush(ctx context.Context) error {
	return s.doFlush(ctx)
}

// maybeFlush triggers a flush if the buffer crosses MaxRowsPerBatch or
// MaxAge. Called from every Emit*; no-op if neither threshold is met.
func (s *PgSink) maybeFlush(ctx context.Context) error {
	s.mu.Lock()
	rows := s.buf.rowCount()
	age := time.Since(s.lastFlush)
	s.mu.Unlock()
	if rows >= s.MaxRowsPerBatch || age >= s.MaxAge {
		return s.doFlush(ctx)
	}
	return nil
}

// doFlush snapshots the buffer, clears it, releases the lock, then calls
// the flusher. The snapshot-then-release pattern keeps the critical section
// short so concurrent Emit* calls don't block on a slow activity.
//
// On flush error the buffer is NOT restored — the caller is expected to
// fail the workflow run and let Temporal retry the strategy from the last
// continue-as-new boundary. (PgSink is per-run, so there's nothing to
// preserve across retries.)
func (s *PgSink) doFlush(ctx context.Context) error {
	s.mu.Lock()
	if s.buf.rowCount() == 0 {
		s.lastFlush = time.Now()
		s.mu.Unlock()
		return nil
	}
	b := s.buf
	s.buf = Batch{}
	s.lastFlush = time.Now()
	flush := s.flush
	s.mu.Unlock()

	if flush == nil {
		return errFlusherNotConfigured
	}
	return flush(ctx, b)
}

// errFlusherNotConfigured is returned when EmitX would have to flush but
// no Flusher was provided to NewPg. Sentinel value so callers can errors.Is
// it; deliberately not exported because callers should never construct a
// PgSink without a flusher in production.
var errFlusherNotConfigured = pgSinkError("sink.PgSink: nil Flusher (call NewPg with a real flusher or use sink.MemSink in tests)")

type pgSinkError string

func (e pgSinkError) Error() string { return string(e) }

var _ searchcore.ClaimSink = (*PgSink)(nil)
