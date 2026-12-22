package pgtest_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oneclick-llc/go-spectest"
	"github.com/oneclick-llc/go-spectest/pgtest"
)

func TestSchemaLockIDDeterministicAndPositive(t *testing.T) {
	id1 := pgtest.SchemaLockID("specs_abc123")
	id2 := pgtest.SchemaLockID("specs_abc123")
	id3 := pgtest.SchemaLockID("specs_def456")

	if id1 != id2 {
		t.Fatalf("SchemaLockID not deterministic: %d != %d", id1, id2)
	}
	if id1 <= 0 || id3 <= 0 {
		t.Fatalf("SchemaLockID must be positive: %d, %d", id1, id3)
	}
	if id1 == id3 {
		t.Fatalf("expected distinct lock IDs for different schemas, got %d", id1)
	}
}

func TestQueryCounterConcurrent(t *testing.T) {
	counter := pgtest.NewQueryCounter()
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				counter.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{})
			}
		}()
	}
	wg.Wait()
	if got := counter.Count(); got != 1000 {
		t.Fatalf("Count() = %d, want 1000", got)
	}
	// Batch, CopyFrom, failed Acquire, and early SendBatch failure (no TraceBatchQuery) increment without double-counting.
	bctx1 := counter.TraceBatchStart(context.Background(), nil, pgx.TraceBatchStartData{})
	counter.TraceBatchQuery(bctx1, nil, pgx.TraceBatchQueryData{})
	counter.TraceBatchEnd(bctx1, nil, pgx.TraceBatchEndData{Err: errors.New("late batch err")}) // must not double-count
	bctx2 := counter.TraceBatchStart(context.Background(), nil, pgx.TraceBatchStartData{})
	counter.TraceBatchEnd(bctx2, nil, pgx.TraceBatchEndData{Err: errors.New("early describe err")}) // must count once
	counter.TraceCopyFromStart(context.Background(), nil, pgx.TraceCopyFromStartData{})
	counter.TraceAcquireStart(context.Background(), nil, pgxpool.TraceAcquireStartData{})
	counter.TraceAcquireEnd(context.Background(), nil, pgxpool.TraceAcquireEndData{Err: nil})
	counter.TraceAcquireEnd(context.Background(), nil, pgxpool.TraceAcquireEndData{Err: syscall.ECONNREFUSED})
	if got := counter.Count(); got != 1004 {
		t.Fatalf("Count() = %d, want 1004", got)
	}
	if ptr := counter.CountPtr(); ptr == nil || *ptr != 1004 {
		t.Fatalf("CountPtr() = %v, want 1004", ptr)
	}
	counter.Reset()
	if got := counter.Count(); got != 0 {
		t.Fatalf("Count() after Reset = %d, want 0", got)
	}
}

func TestOpenRequiresDatabaseURLAndValidPrefix(t *testing.T) {
	t.Setenv("TEST_DATABASE_URL", "")
	if _, err := pgtest.Open(context.Background(), "unit", nil); err == nil {
		t.Fatal("expected error when TEST_DATABASE_URL is unset")
	}

	// Prefix validation rejects injection and over-long prefixes before connecting.
	for _, bad := range []string{"bad,public", `bad"quote`, "bad space", strings.Repeat("x", 40)} {
		if _, err := pgtest.Open(context.Background(), bad, nil, pgtest.WithBaseURL("postgres://localhost:5432/db")); err == nil {
			t.Errorf("expected prefix error for %q", bad)
		}
	}

	// Non-positive MaxConns fails fast before connecting.
	for _, bad := range []int32{0, -1} {
		_, err := pgtest.Open(context.Background(), "unit", nil,
			pgtest.WithBaseURL("postgres://localhost:5432/db"),
			pgtest.WithMaxConns(bad),
		)
		if err == nil || !strings.Contains(err.Error(), "invalid maxConns") {
			t.Errorf("WithMaxConns(%d) err = %v, want invalid maxConns error", bad, err)
		}
	}
}

func TestTruncateRejectsForeignSchema(t *testing.T) {
	s := &pgtest.Schema{Name: "specs_isolated"}
	if err := s.Truncate(context.Background(), "public.items"); err == nil || !strings.Contains(err.Error(), "outside isolated schema") {
		t.Fatalf("expected foreign schema rejection, got %v", err)
	}
	if err := s.Truncate(context.Background(), "a.b.c"); err == nil {
		t.Fatal("expected error for 3-part table identifier")
	}
	if err := s.Truncate(context.Background(), ""); err == nil {
		t.Fatal("expected error for empty table identifier")
	}
}

func TestIntegrationSchemaAndFaults(t *testing.T) {
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}

	migrate := func(ctx context.Context, dsn, _ string) error {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return err
		}
		defer pool.Close()
		_, err = pool.Exec(ctx, `CREATE TABLE items (id SERIAL PRIMARY KEY, code TEXT NOT NULL)`)
		return err
	}

	s := pgtest.ForTest(t, "pgtest", migrate, pgtest.WithMaxConns(8))
	ctx := t.Context()
	if got := s.Pool.Config().MaxConns; got != 8 {
		t.Fatalf("Schema.Pool.Config().MaxConns = %d, want 8", got)
	}

	if _, err := s.Pool.Exec(ctx, `INSERT INTO items (code) VALUES ('ok')`); err != nil {
		t.Fatalf("insert failed: %v", err)
	}

	// FaultPoolConfig with QueryCounter
	counter := pgtest.NewQueryCounter()
	countedCfg := pgtest.FaultPoolConfig(s.Pool, spectest.FailureNone, false, counter)
	countedPool, err := pgxpool.NewWithConfig(ctx, countedCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer countedPool.Close()

	var count int
	if err := countedPool.QueryRow(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
		t.Fatalf("select failed: %v", err)
	}
	if count != 1 || counter.Count() != 1 {
		t.Fatalf("expected count=1 queries=1, got count=%d queries=%d", count, counter.Count())
	}

	// Multi-query transaction + reused connection after Reset() counts every SQL query.
	counter.Reset()
	tx, err := countedPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if counter.Count() < 3 {
		t.Fatalf("expected multi-query tx to count >= 3 queries, got %d", counter.Count())
	}

	// FailureUnavailable returns ECONNREFUSED and still increments QueryCounter via TraceAcquireEnd.
	downCounter := pgtest.NewQueryCounter()
	downCfg := pgtest.FaultPoolConfig(s.Pool, spectest.FailureUnavailable, false, downCounter)
	downPool, err := pgxpool.NewWithConfig(ctx, downCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer downPool.Close()
	if err := downPool.Ping(ctx); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("expected ECONNREFUSED, got %v", err)
	}
	if downCounter.Count() < 1 {
		t.Fatalf("expected failed acquire to increment QueryCounter, got %d", downCounter.Count())
	}

	// queryError redirects search_path to pg_catalog (also verify early SendBatch failure increments QueryCounter)
	batchCounter := pgtest.NewQueryCounter()
	errCfg := pgtest.FaultPoolConfig(s.Pool, spectest.FailureNone, true, batchCounter)
	errPool, err := pgxpool.NewWithConfig(ctx, errCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer errPool.Close()
	if _, err := errPool.Exec(ctx, `SELECT count(*) FROM items`); err == nil {
		t.Fatal("expected query error when search_path is pg_catalog")
	}
	batchCounter.Reset()
	batch := &pgx.Batch{}
	batch.Queue(`SELECT count(*) FROM items`)
	br := errPool.SendBatch(ctx, batch)
	if _, err := br.Exec(); err == nil {
		_ = br.Close()
		t.Fatal("expected SendBatch query error when search_path is pg_catalog")
	}
	_ = br.Close()
	if batchCounter.Count() < 1 {
		t.Fatalf("expected failed SendBatch to increment QueryCounter, got %d", batchCounter.Count())
	}

	// LockTableTimeout blocks queries until deadline expires
	unlock, err := pgtest.LockTableTimeout(ctx, s.Pool, "items")
	if err != nil {
		t.Fatalf("LockTableTimeout failed: %v", err)
	}
	shortCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	_, lockErr := countedPool.Exec(shortCtx, `SELECT count(*) FROM items`)
	cancel()
	unlock()
	if !errors.Is(lockErr, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded under table lock, got %v", lockErr)
	}

	// AddRejectCheck rejects new matching writes while preserving existing rows
	if err := pgtest.AddRejectCheck(ctx, s.Pool, "items", "reject_bad", `code <> 'bad'`); err != nil {
		t.Fatalf("AddRejectCheck failed: %v", err)
	}
	if _, err := s.Pool.Exec(ctx, `INSERT INTO items (code) VALUES ('bad')`); err == nil {
		t.Fatal("expected CHECK constraint failure for rejected write")
	}
	if err := pgtest.DropConstraint(ctx, s.Pool, "items", "reject_bad"); err != nil {
		t.Fatalf("DropConstraint failed: %v", err)
	}

	// Truncate rejects foreign schema, empties table and resets identity.
	if err := s.Truncate(ctx, "public.items"); err == nil {
		t.Fatal("expected Truncate to reject public.items")
	}
	if err := s.Truncate(ctx, "items"); err != nil {
		t.Fatalf("Truncate failed: %v", err)
	}
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("expected 0 rows after Truncate, got count=%d err=%v", count, err)
	}

	// Panic inside migrateFn still drops the created schema cleanly.
	var panickedSchema string
	func() {
		defer func() { _ = recover() }()
		_, _ = pgtest.Open(ctx, "panic_cleanup", func(_ context.Context, _, schema string) error {
			panickedSchema = schema
			panic("migrate boom")
		})
	}()
	if panickedSchema == "" {
		t.Fatal("expected migrateFn to have received schema name before panic")
	}
	var exists bool
	if err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = $1)`, panickedSchema).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatalf("expected schema %q to be dropped after panic in migrateFn", panickedSchema)
	}
}
