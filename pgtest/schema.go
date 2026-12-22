// Package pgtest isolates PostgreSQL integration tests and contract specs in
// disposable per-run schemas and provides deterministic fault-injection helpers.
package pgtest

import (
	"context"
	"crypto/rand"
	"errors"
	"hash/fnv"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type openConfig struct {
	baseURL string
	tracer  pgx.QueryTracer
}

// Option customizes Schema creation in Open and ForTest.
type Option func(*openConfig)

// WithBaseURL overrides the TEST_DATABASE_URL environment variable.
func WithBaseURL(dsn string) Option {
	return func(c *openConfig) {
		c.baseURL = dsn
	}
}

// WithTracer attaches a pgx.QueryTracer to the opened Schema.Pool.
func WithTracer(tracer pgx.QueryTracer) Option {
	return func(c *openConfig) {
		c.tracer = tracer
	}
}

// Schema represents an isolated PostgreSQL schema and its connection pool.
type Schema struct {
	Name  string
	URL   string
	Pool  *pgxpool.Pool
	admin *pgx.Conn
}

// Open creates a fresh random PostgreSQL schema with search_path pinned to it,
// optionally runs migrateFn, and opens a pgxpool.Pool bound to that schema.
// If migrateFn or pool creation fails, the created schema is dropped before returning.
func Open(ctx context.Context, prefix string, migrateFn func(ctx context.Context, dsn, schema string) error, opts ...Option) (*Schema, error) {
	oc := openConfig{}
	for _, opt := range opts {
		opt(&oc)
	}
	base := oc.baseURL
	if base == "" {
		base = os.Getenv("TEST_DATABASE_URL")
	}
	if base == "" {
		return nil, errors.New("TEST_DATABASE_URL is not set")
	}

	u, err := url.Parse(base)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(prefix) == "" {
		prefix = "spectest"
	}
	name := prefix + "_" + strings.ToLower(rand.Text())
	params := u.Query()
	params.Set("search_path", name)
	u.RawQuery = params.Encode()

	cfg, err := pgxpool.ParseConfig(u.String())
	if err != nil {
		return nil, err
	}
	// Connect admin without pool options or query tracing.
	admin, err := pgx.ConnectConfig(ctx, cfg.ConnConfig.Copy())
	if err != nil {
		return nil, err
	}
	if _, err = admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{name}.Sanitize()); err != nil {
		_ = admin.Close(ctx)
		return nil, err
	}

	s := &Schema{Name: name, URL: u.String(), admin: admin}
	if migrateFn != nil {
		if err := migrateFn(ctx, s.URL, s.Name); err != nil {
			return nil, errors.Join(err, s.Close())
		}
	}

	if oc.tracer != nil {
		cfg.ConnConfig.Tracer = oc.tracer
	}
	s.Pool, err = pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

// ForTest opens an isolated Schema for a Go test and drops it via t.Cleanup.
// Skips the test if neither WithBaseURL nor TEST_DATABASE_URL is configured.
func ForTest(t *testing.T, prefix string, migrateFn func(ctx context.Context, dsn, schema string) error, opts ...Option) *Schema {
	t.Helper()
	oc := openConfig{}
	for _, opt := range opts {
		opt(&oc)
	}
	if oc.baseURL == "" && os.Getenv("TEST_DATABASE_URL") == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	s, err := Open(t.Context(), prefix, migrateFn, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

// Close closes Pool and drops the isolated schema with CASCADE. Safe to call repeatedly.
func (s *Schema) Close() error {
	if s.Pool != nil {
		s.Pool.Close()
		s.Pool = nil
	}
	if s.admin == nil {
		return nil
	}
	admin := s.admin
	s.admin = nil

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, dropErr := admin.Exec(ctx, "DROP SCHEMA IF EXISTS "+pgx.Identifier{s.Name}.Sanitize()+" CASCADE")
	return errors.Join(dropErr, admin.Close(ctx))
}

// Truncate truncates the given tables with RESTART IDENTITY CASCADE using sanitized identifiers.
func (s *Schema) Truncate(ctx context.Context, tables ...string) error {
	if len(tables) == 0 {
		return nil
	}
	quoted := make([]string, len(tables))
	for i, table := range tables {
		quoted[i] = sanitizeTable(table)
	}
	_, err := s.Pool.Exec(ctx, "TRUNCATE "+strings.Join(quoted, ", ")+" RESTART IDENTITY CASCADE")
	return err
}

// SchemaLockID computes a deterministic positive int64 advisory lock ID from schema
// using FNV-1a (suitable for parallel goose UpWithLockID runs on isolated schemas).
func SchemaLockID(schema string) int64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(schema))
	id := int64(h.Sum64() & 0x7fffffffffffffff)
	if id == 0 {
		return 1
	}
	return id
}

func sanitizeTable(table string) string {
	parts := strings.Split(table, ".")
	return pgx.Identifier(parts).Sanitize()
}
