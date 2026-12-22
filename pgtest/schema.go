// Package pgtest isolates PostgreSQL integration tests and contract specs in
// disposable per-run schemas and provides deterministic fault-injection helpers.
package pgtest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"hash/fnv"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const maxPGIdentifierBytes = 63

type openConfig struct {
	baseURL     string
	tracer      pgx.QueryTracer
	maxConns    int32
	hasMaxConns bool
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

// WithMaxConns sets pgxpool.Config.MaxConns on the opened Schema.Pool.
// Must be positive (> 0); non-positive values cause Open to return an error.
func WithMaxConns(n int32) Option {
	return func(c *openConfig) {
		c.maxConns = n
		c.hasMaxConns = true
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
	if oc.hasMaxConns && oc.maxConns <= 0 {
		return nil, fmt.Errorf("invalid maxConns %d: must be positive", oc.maxConns)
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
	name, err := buildSchemaName(prefix)
	if err != nil {
		return nil, err
	}
	params := u.Query()
	params.Set("search_path", pgx.Identifier{name}.Sanitize())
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
	committed := false
	defer func() {
		if !committed {
			_ = s.Close()
		}
	}()

	if migrateFn != nil {
		if err := migrateFn(ctx, s.URL, s.Name); err != nil {
			return nil, errors.Join(err, s.Close())
		}
	}

	if oc.tracer != nil {
		cfg.ConnConfig.Tracer = oc.tracer
	}
	if oc.hasMaxConns {
		cfg.MaxConns = oc.maxConns
	}
	s.Pool, err = pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	committed = true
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

// Truncate truncates the given tables inside s.Name with RESTART IDENTITY CASCADE.
// Schema-qualified names targeting another schema are rejected.
func (s *Schema) Truncate(ctx context.Context, tables ...string) error {
	if len(tables) == 0 {
		return nil
	}
	quoted := make([]string, len(tables))
	for i, table := range tables {
		q, err := s.qualifyTable(table)
		if err != nil {
			return err
		}
		quoted[i] = q
	}
	_, err := s.Pool.Exec(ctx, "TRUNCATE "+strings.Join(quoted, ", ")+" RESTART IDENTITY CASCADE")
	return err
}

func (s *Schema) qualifyTable(table string) (string, error) {
	if strings.TrimSpace(table) == "" {
		return "", errors.New("table name must not be empty")
	}
	parts := strings.Split(table, ".")
	switch len(parts) {
	case 1:
		return pgx.Identifier{s.Name, parts[0]}.Sanitize(), nil
	case 2:
		if parts[0] != s.Name {
			return "", fmt.Errorf("table %q targets schema %q, outside isolated schema %q", table, parts[0], s.Name)
		}
		if strings.TrimSpace(parts[1]) == "" {
			return "", fmt.Errorf("invalid table name %q", table)
		}
		return pgx.Identifier{s.Name, parts[1]}.Sanitize(), nil
	default:
		return "", fmt.Errorf("invalid table name %q", table)
	}
}

func buildSchemaName(prefix string) (string, error) {
	suffix := strings.ToLower(rand.Text())
	if prefix == "" {
		prefix = "spectest"
	} else {
		norm := strings.ToLower(prefix)
		for i := range len(norm) {
			c := norm[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_') {
				return "", fmt.Errorf("invalid schema prefix %q: must contain only ASCII letters, digits, or underscores", prefix)
			}
		}
		prefix = norm
	}
	name := prefix + "_" + suffix
	if len(name) > maxPGIdentifierBytes {
		maxPrefix := maxPGIdentifierBytes - 1 - len(suffix)
		return "", fmt.Errorf("schema prefix %q is too long (%d bytes; max %d for %d-byte PostgreSQL identifier limit)",
			prefix, len(prefix), maxPrefix, maxPGIdentifierBytes)
	}
	return name, nil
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

func sanitizeTable(table string) (string, error) {
	if strings.TrimSpace(table) == "" {
		return "", errors.New("table name must not be empty")
	}
	parts := strings.Split(table, ".")
	for _, part := range parts {
		if strings.TrimSpace(part) == "" {
			return "", fmt.Errorf("invalid table name %q", table)
		}
	}
	return pgx.Identifier(parts).Sanitize(), nil
}
