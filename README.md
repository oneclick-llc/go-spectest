# go-spectest

Lightweight, zero-dependency Go BDD contract-specification framework with numbered `behavior.md` requirement traceability, built-in boundary stubs, cross-service use-case JSON export, and an optional PostgreSQL schema isolation & fault-injection subpackage (`pgtest`).

## Packages

- `github.com/oneclick-llc/go-spectest` (`spectest`) — **Go standard library only** (zero third-party imports). Generic `Spec[Env]` DSL, built-in checks, lightweight stubs (`Clock`, `SessionStore`, `KafkaOut`, `HTTPStub`), requirement coverage reporting, JSON export, and CLI runner.
- `github.com/oneclick-llc/go-spectest/pgtest` — Disposable per-run PostgreSQL schema isolation, `QueryCounter`, and fault injection (`ECONNREFUSED`, `search_path=pg_catalog`, `ACCESS EXCLUSIVE` table locks, `NOT VALID` check constraints) using `github.com/jackc/pgx/v5`.

## Install

```bash
go get github.com/oneclick-llc/go-spectest
```

## Quick Example

Define numbered clauses in `docs/behavior.md`:

```markdown
## ORD-1. Orders
ORD-1.1. Creates an order and publishes an event.
```

Write scenarios and wire `cmd/specs/main.go`:

```go
package main

import (
	"context"
	"net/http"
	"time"

	"github.com/oneclick-llc/go-spectest"
)

type Env struct {
	Clock *spectest.Clock
	Kafka *spectest.KafkaOut
}

func orderSpecs() spectest.Feature[Env] {
	var s spectest.Specs[Env]

	s.Add("creates an order", func(b *spectest.B[Env]) {
		b.GivenTimeRFC3339("2026-06-01T12:00:00Z")
		b.When(spectest.Post[Env]("/v1/orders", map[string]any{"sku": "A1"})).
			Then("returns 201 and publishes an order_created event").
			Covers("ORD-1.1").
			Expect(
				spectest.Status[Env](http.StatusCreated),
				spectest.PartialJSON[Env](map[string]any{"sku": "A1"}),
				spectest.PublishedJSON[Env]("orders", map[string]any{
					"event": "order_created",
					"sku":   "A1",
				}, spectest.WithKey("A1")),
			)
	})

	return spectest.Feature[Env]{
		Name:  "Orders",
		File:  "./specs/orders.go",
		Specs: s,
	}
}

func main() {
	spectest.Main(spectest.Config[Env]{
		BehaviorPath: "docs/behavior.md",
		Features:     []spectest.Feature[Env]{orderSpecs()},
		NewEnv: func(context.Context) (*Env, func() error, error) {
			return &Env{
				Clock: spectest.NewClock(time.Time{}),
				Kafka: spectest.NewKafkaOut(),
			}, nil, nil
		},
		HTTPHandler: func(e *Env) http.Handler { return newHandler(e) },
		ClockOf:     func(e *Env) *spectest.Clock { return e.Clock },
		KafkaOutOf:  func(e *Env) *spectest.KafkaOut { return e.Kafka },
	})
}
```

## CLI Flags

```bash
go run ./cmd/specs                                   # run all scenarios
go run ./cmd/specs -run "Orders / creates"           # filter by regexp
go run ./cmd/specs -coverage -strict                 # fail if any requirement has NONE coverage
go run ./cmd/specs -export-use-cases docs/use_cases.json
go run ./cmd/specs -coverage -include-infrastructure # include Infrastructure features
go run ./cmd/specs -no-color                         # disable ANSI colors (also respects NO_COLOR)
```

Exit codes: `0` pass, `1` assertion or strict-coverage failure, `2` flag, contract, or setup error.

> Note: include `spectest.Success[Env]()` or `spectest.Error[Env]()` on `KafkaBatch` and `Run` steps so returned handler errors are explicitly asserted. Outbound `HTTPRequest` checks support `WithQuery`, `WithNoQuery`, `WithHeader`, `WithBodyPartial`/`WithBodyExact`, `WithTarget`, and `WithCount`. Set `Config.Replaces` to superseded legacy service names when exporting `docs/use_cases.json` to emit a companion `docs/use_cases_meta.json` (`{"replaces":[...]}`) for cross-service contract stitchers.

## PostgreSQL Testing (`pgtest`)

```go
schema, err := pgtest.Open(ctx, "specs", func(ctx context.Context, dsn, schema string) error {
	return migrateUp(ctx, dsn, pgtest.SchemaLockID(schema))
})
if err != nil {
	return err
}
defer schema.Close()
```

In `go test` suites, use `pgtest.ForTest(t, "prefix", migrateFn, pgtest.WithMaxConns(8))` to open a schema scoped to `t.Cleanup`.

Set `TEST_DATABASE_URL` (for example `postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable`) to run `pgtest` integration tests.

## License

MIT — see [LICENSE](LICENSE).
