package pgtest_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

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
				counter.TraceAcquireStart(context.Background(), nil, pgxpool.TraceAcquireStartData{})
			}
		}()
	}
	wg.Wait()
	if got := counter.Count(); got != 1000 {
		t.Fatalf("Count() = %d, want 1000", got)
	}
	if ptr := counter.CountPtr(); ptr == nil || *ptr != 1000 {
		t.Fatalf("CountPtr() = %v, want 1000", ptr)
	}
	counter.Reset()
	if got := counter.Count(); got != 0 {
		t.Fatalf("Count() after Reset = %d, want 0", got)
	}
}

func TestOpenRequiresDatabaseURL(t *testing.T) {
	t.Setenv("TEST_DATABASE_URL", "")
	if _, err := pgtest.Open(context.Background(), "unit", nil); err == nil {
		t.Fatal("expected error when TEST_DATABASE_URL is unset")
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

	s := pgtest.ForTest(t, "pgtest", migrate)
	ctx := t.Context()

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

	// FailureUnavailable returns ECONNREFUSED
	downCfg := pgtest.FaultPoolConfig(s.Pool, spectest.FailureUnavailable, false, nil)
	downPool, err := pgxpool.NewWithConfig(ctx, downCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer downPool.Close()
	if err := downPool.Ping(ctx); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("expected ECONNREFUSED, got %v", err)
	}

	// queryError redirects search_path to pg_catalog
	errCfg := pgtest.FaultPoolConfig(s.Pool, spectest.FailureNone, true, nil)
	errPool, err := pgxpool.NewWithConfig(ctx, errCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer errPool.Close()
	if _, err := errPool.Exec(ctx, `SELECT count(*) FROM items`); err == nil {
		t.Fatal("expected query error when search_path is pg_catalog")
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

	// Truncate empties table and resets identity
	if err := s.Truncate(ctx, "items"); err != nil {
		t.Fatalf("Truncate failed: %v", err)
	}
	if err := s.Pool.QueryRow(ctx, `SELECT count(*) FROM items`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("expected 0 rows after Truncate, got count=%d err=%v", count, err)
	}
}
