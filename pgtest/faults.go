package pgtest

import (
	"context"
	"fmt"
	"maps"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oneclick-llc/go-spectest"
)

// QueryCounter implements pgxpool.AcquireTracer and pgx.QueryTracer to count
// database operations (including failed connection attempts) thread-safely.
type QueryCounter struct {
	count atomic.Int64
}

// NewQueryCounter returns a zeroed QueryCounter.
func NewQueryCounter() *QueryCounter {
	return &QueryCounter{}
}

// Count returns the current number of observed database operations.
func (c *QueryCounter) Count() int {
	return int(c.count.Load())
}

// CountPtr returns a pointer to the current count (convenient for spectest.Config.DBQueryCountOf).
func (c *QueryCounter) CountPtr() *int {
	v := c.Count()
	return &v
}

// Reset zeroes the counter.
func (c *QueryCounter) Reset() {
	c.count.Store(0)
}

// TraceAcquireStart increments the counter once per pool Acquire attempt.
func (c *QueryCounter) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	c.count.Add(1)
	return ctx
}

// TraceAcquireEnd satisfies pgxpool.AcquireTracer.
func (*QueryCounter) TraceAcquireEnd(context.Context, *pgxpool.Pool, pgxpool.TraceAcquireEndData) {}

// TraceQueryStart satisfies pgx.QueryTracer.
func (*QueryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

// TraceQueryEnd satisfies pgx.QueryTracer.
func (*QueryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

var (
	_ pgxpool.AcquireTracer = (*QueryCounter)(nil)
	_ pgx.QueryTracer       = (*QueryCounter)(nil)
)

// FaultPoolConfig clones base's pool configuration and applies optional fault injection:
//   - failure == spectest.FailureUnavailable sets a dialer returning ECONNREFUSED
//   - queryError == true redirects search_path to pg_catalog so application queries fail
//   - tracer attaches a pgx.QueryTracer (and AcquireTracer if implemented on the pool config)
func FaultPoolConfig(base *pgxpool.Pool, failure spectest.DependencyFailure, queryError bool, tracer pgx.QueryTracer) *pgxpool.Config {
	cfg := base.Config().Copy()
	if tracer != nil {
		cfg.ConnConfig.Tracer = tracer
	}
	if queryError {
		if cfg.ConnConfig.RuntimeParams == nil {
			cfg.ConnConfig.RuntimeParams = make(map[string]string, 1)
		} else {
			cfg.ConnConfig.RuntimeParams = maps.Clone(cfg.ConnConfig.RuntimeParams)
		}
		cfg.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"
	}
	if failure == spectest.FailureUnavailable {
		cfg.ConnConfig.DialFunc = func(context.Context, string, string) (net.Conn, error) {
			return nil, syscall.ECONNREFUSED
		}
	}
	return cfg
}

// LockTableTimeout acquires an ACCESS EXCLUSIVE lock on table in a transaction on adminPool
// so queries on another pool block until their deadline expires. Call unlock to roll back
// the holding transaction and release the lock.
func LockTableTimeout(ctx context.Context, adminPool *pgxpool.Pool, table string) (unlock func(), err error) {
	tx, err := adminPool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin lock transaction: %w", err)
	}
	if _, err := tx.Exec(ctx, "LOCK TABLE "+sanitizeTable(table)+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		_ = tx.Rollback(ctx)
		return nil, fmt.Errorf("lock table %s: %w", table, err)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = tx.Rollback(rctx)
		})
	}, nil
}

// AddRejectCheck adds a NOT VALID CHECK constraint to table so subsequent matching writes
// fail mid-transaction while leaving pre-existing fixture rows intact.
func AddRejectCheck(ctx context.Context, pool *pgxpool.Pool, table, constraintName, checkSQL string) error {
	sql := fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT %s CHECK (%s) NOT VALID",
		sanitizeTable(table), pgx.Identifier{constraintName}.Sanitize(), checkSQL)
	_, err := pool.Exec(ctx, sql)
	return err
}

// DropConstraint drops a constraint from table if it exists.
func DropConstraint(ctx context.Context, pool *pgxpool.Pool, table, constraintName string) error {
	sql := fmt.Sprintf("ALTER TABLE %s DROP CONSTRAINT IF EXISTS %s",
		sanitizeTable(table), pgx.Identifier{constraintName}.Sanitize())
	_, err := pool.Exec(ctx, sql)
	return err
}
