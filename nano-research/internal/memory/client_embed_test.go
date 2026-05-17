package memory

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestEncodePgvector exercises the []float32 -> pgvector text encoder.
// Runs unconditionally — no database required.
func TestEncodePgvector(t *testing.T) {
	cases := []struct {
		name string
		in   []float32
		want string
	}{
		{"empty", []float32{}, "[]"},
		{"nil", nil, "[]"},
		{"single", []float32{1}, "[1]"},
		{"triple ints", []float32{1, 2, 3}, "[1,2,3]"},
		{"negative", []float32{-1, 0, 1}, "[-1,0,1]"},
		{"fraction", []float32{0.5, 0.25}, "[0.5,0.25]"},
		// strconv.AppendFloat with -1 precision picks the shortest
		// round-trippable representation; for 1024 the float32 value
		// is exact and round-trips as "1024".
		{"large", []float32{1024}, "[1024]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := encodePgvector(tc.in)
			if got != tc.want {
				t.Errorf("encodePgvector(%v) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestEncodePgvectorLargeDim sanity-checks that 1024-dim vectors (the
// production embedding size) encode without panic and produce a single
// bracketed CSV with the right number of commas.
func TestEncodePgvectorLargeDim(t *testing.T) {
	v := make([]float32, 1024)
	for i := range v {
		v[i] = float32(i) / 1024.0
	}
	got := encodePgvector(v)
	if got[0] != '[' || got[len(got)-1] != ']' {
		t.Fatalf("encodePgvector did not bracket output: head=%q tail=%q", got[:1], got[len(got)-1:])
	}
	commas := 0
	for i := 1; i < len(got)-1; i++ {
		if got[i] == ',' {
			commas++
		}
	}
	if commas != 1023 {
		t.Errorf("encodePgvector produced %d commas for 1024-dim vec, want 1023", commas)
	}
}

// TestQueryByEmbeddingRoundTrip exercises Client.QueryByEmbedding against a
// real Postgres + pgvector database. Skipped unless NANO_TEST_DSN points at
// a Postgres instance with the evolve migrations already applied (the
// evo.insights table with the vector(1024) embedding column must exist).
//
// Inserts two rows: one with an embedding "near" the query vector and one
// with an embedding "far" from it (cosine-wise). Asserts the near row comes
// back first.
func TestQueryByEmbeddingRoundTrip(t *testing.T) {
	dsn := os.Getenv("NANO_TEST_DSN")
	if dsn == "" {
		t.Skip("set NANO_TEST_DSN to run")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	c := &Client{Pool: pool}

	// Build two embeddings in the 1024-dim space:
	//   nearVec — first coordinate dominant
	//   farVec  — last coordinate dominant
	// queryVec matches nearVec so cosine distance is ~0 for near, ~1 for far.
	dim := 1024
	queryVec := make([]float32, dim)
	queryVec[0] = 1
	nearVec := make([]float32, dim)
	nearVec[0] = 1
	farVec := make([]float32, dim)
	farVec[dim-1] = 1

	domain := "research/test-embed-" + time.Now().UTC().Format("20060102-150405.000000000")

	// Insert near + far rows directly so we control the embedding column
	// (Client.Insert leaves embedding NULL by design).
	var nearID, farID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO evo.insights (domain, title, body, tags, embedding)
		VALUES ($1, $2, $3, $4, $5::vector)
		RETURNING id`,
		domain, "near", "near body", []string{"embed-test"}, encodePgvector(nearVec),
	).Scan(&nearID); err != nil {
		t.Fatalf("insert near: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO evo.insights (domain, title, body, tags, embedding)
		VALUES ($1, $2, $3, $4, $5::vector)
		RETURNING id`,
		domain, "far", "far body", []string{"embed-test"}, encodePgvector(farVec),
	).Scan(&farID); err != nil {
		t.Fatalf("insert far: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM evo.insights WHERE id = ANY($1)`, []int64{nearID, farID})
	})

	// Query top-50 to avoid being lost in unrelated rows from other tests,
	// then filter to our two IDs and assert ordering.
	snippets, err := c.QueryByEmbedding(ctx, queryVec, 50)
	if err != nil {
		t.Fatalf("QueryByEmbedding: %v", err)
	}
	var nearPos, farPos = -1, -1
	for i, s := range snippets {
		if s.ID == nearID {
			nearPos = i
		}
		if s.ID == farID {
			farPos = i
		}
	}
	if nearPos < 0 {
		t.Fatalf("near row (id=%d) not in top-50 results", nearID)
	}
	if farPos < 0 {
		t.Fatalf("far row (id=%d) not in top-50 results", farID)
	}
	if nearPos >= farPos {
		t.Errorf("expected near (pos %d) to outrank far (pos %d)", nearPos, farPos)
	}
}

// TestQueryByEmbeddingValidates makes sure the empty-embedding guard fires
// before we touch the database, so it runs without NANO_TEST_DSN.
func TestQueryByEmbeddingValidates(t *testing.T) {
	c := &Client{Pool: nil} // never reached
	ctx := context.Background()
	if _, err := c.QueryByEmbedding(ctx, nil, 5); err == nil {
		t.Fatalf("expected validation error for nil embedding, got nil")
	}
	if _, err := c.QueryByEmbedding(ctx, []float32{}, 5); err == nil {
		t.Fatalf("expected validation error for empty embedding, got nil")
	}
}
