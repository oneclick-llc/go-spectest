# go-spectest

Public Go BDD contract-specification library (`github.com/oneclick-llc/go-spectest`).

## Layout

- Root package `spectest`: **100% Go standard library only** — never add third-party imports here (`spec.go`, `request.go`, `result.go`, `json_compare.go`, `checks.go`, `checks_io.go`, `stubs.go`, `http_stub.go`, `requirements.go`, `export_shape.go`, `export.go`, `runner.go`, `cli.go`).
- Subpackage `pgtest`: PostgreSQL schema isolation and fault-injection helpers (`pgtest/schema.go`, `pgtest/faults.go`) using `github.com/jackc/pgx/v5`.

## Rules

- Keep this repository 100% public-OSS clean: no internal product names, service names, secrets, or personal handles.
- Keep files focused and small (<= ~350–400 LOC).
- Preserve strict `<unobserved>` failure semantics whenever a `StepResult` observation pointer is `nil`.
- Before finishing changes, run `go test -race ./...`, `go vet ./...`, and `go mod tidy`.
