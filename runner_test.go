package spectest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oneclick-llc/go-spectest"
)

type demoEnv struct {
	clock    *spectest.Clock
	sessions *spectest.SessionStore
	kafka    *spectest.KafkaOut
	httpStub *spectest.HTTPStub
	dbCount  int
	cleaned  bool
}

func TestStubsBehavior(t *testing.T) {
	ctx := context.Background()

	// Clock
	fixed := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	clk := spectest.NewClock(fixed)
	if !clk.Now().Equal(fixed) {
		t.Fatalf("expected fixed time %v, got %v", fixed, clk.Now())
	}

	// SessionStore with custom NotFoundErr & failure modes
	customMissing := errors.New("adapter: missing")
	ss := spectest.NewSessionStore()
	ss.NotFoundErr = customMissing
	ss.Seed("s1", `{"user":"u1"}`)

	val, err := ss.Get(ctx, "s1")
	if err != nil || val != `{"user":"u1"}` {
		t.Fatalf("Get hit failed: val=%q err=%v", val, err)
	}
	if _, err := ss.Get(ctx, "missing"); !errors.Is(err, customMissing) {
		t.Fatalf("expected custom NotFoundErr, got %v", err)
	}
	ss.SetFailure(spectest.FailureTimeout)
	if err := ss.Ping(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected timeout on Ping, got %v", err)
	}
	if len(ss.Calls()) != 3 {
		t.Fatalf("expected 3 calls, got %d", len(ss.Calls()))
	}
	ss.ResetCalls()
	if len(ss.Calls()) != 0 {
		t.Fatalf("expected 0 calls after reset")
	}

	// KafkaOut
	ko := spectest.NewKafkaOut()
	if err := ko.Produce(ctx, "orders", []byte("k1"), []byte(`{"id":1}`)); err != nil {
		t.Fatalf("Produce failed: %v", err)
	}
	ko.SetFailure(spectest.FailureUnavailable)
	if err := ko.Produce(ctx, "orders", nil, nil); !errors.Is(err, spectest.ErrDependencyUnavailable) {
		t.Fatalf("expected ErrDependencyUnavailable, got %v", err)
	}
	if len(ko.Records()) != 1 {
		t.Fatalf("expected 1 record, got %d", len(ko.Records()))
	}

	// HTTPStub sequential responses + sticky last + timeout + unexpected
	stub := spectest.NewHTTPStub()
	stub.Stub("GET", "/v1/items", spectest.HTTPStubResponse{Status: 503, Body: "retry"})
	stub.Stub("GET", "/v1/items", spectest.HTTPStubResponse{Status: 200, Body: map[string]any{"ok": true}, To: "catalog-svc"})
	stub.Stub("POST", spectest.Regexp(`^/v1/slow$`), spectest.HTTPStubResponse{Timeout: true})

	client := &http.Client{Transport: stub}
	r1, err := client.Get("http://internal/v1/items")
	if err != nil || r1.StatusCode != 503 {
		t.Fatalf("call 1: status=%v err=%v", r1, err)
	}
	r2, err := client.Get("http://internal/v1/items")
	if err != nil || r2.StatusCode != 200 || r2.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("call 2: resp=%v err=%v", r2, err)
	}
	r3, err := client.Get("http://internal/v1/items")
	if err != nil || r3.StatusCode != 200 {
		t.Fatalf("call 3 should reuse last stubbed response: resp=%v err=%v", r3, err)
	}
	if _, err := client.Post("http://internal/v1/slow", "application/json", strings.NewReader("{}")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected timeout error, got %v", err)
	}
	if _, err := client.Get("http://internal/unknown"); err == nil {
		t.Fatal("expected error for unstubbed URL")
	}
	if len(stub.Requests()) != 5 {
		t.Fatalf("expected 5 recorded requests, got %d", len(stub.Requests()))
	}
}

func TestReadRequirementsAndValidateFeatures(t *testing.T) {
	doc := `
## ORD-1. Order Creation
ORD-1.1. Creates an order for an authenticated user.
ORD-1.2. Publishes an order event.
`
	reqs, err := spectest.ReadRequirements(strings.NewReader(doc))
	if err != nil {
		t.Fatalf("ReadRequirements failed: %v", err)
	}
	if len(reqs) != 2 || reqs[0].ID != "ORD-1.1" || reqs[1].ID != "ORD-1.2" {
		t.Fatalf("unexpected requirements: %+v", reqs)
	}

	// Reject nested heading, duplicate, missing parent
	for name, badDoc := range map[string]string{
		"nested heading": "## ORD-1.1. Bad Heading\nORD-1.1.1. Child\n",
		"duplicate":      "ORD-1. First\nORD-1. Second\n",
		"missing parent": "ORD-1.1. Orphan\n",
		"empty":          "# Just prose\n",
	} {
		if _, err := spectest.ReadRequirements(strings.NewReader(badDoc)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}

	// Business feature rejects >1 step and missing Covers; infra allows both.
	var badBiz spectest.Specs[demoEnv]
	badBiz.Add("two steps", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Get[demoEnv]("/a")).Then("a").Covers("ORD-1.1").Expect(spectest.Status[demoEnv](200))
		b.When(spectest.Get[demoEnv]("/b")).Then("b").Covers("ORD-1.2").Expect(spectest.Status[demoEnv](200))
	})
	if err := spectest.ValidateFeatures(reqs, []spectest.Feature[demoEnv]{{Name: "Biz", Specs: badBiz}}); err == nil {
		t.Fatal("expected error for multi-step business spec")
	}
	if err := spectest.ValidateFeatures(reqs, []spectest.Feature[demoEnv]{{Name: "Infra", Infrastructure: true, Specs: badBiz}}); err != nil {
		t.Fatalf("infra multi-step spec should be valid: %v", err)
	}
}

func TestComputeShapeAndSanitizeHeaders(t *testing.T) {
	shape := spectest.ComputeShape(map[string]any{
		"event": "order_created",
		"total": json.Number("100"),
		"meta":  map[string]any{"source": "web", "flag": true, "note": nil},
		"items": []any{map[string]any{"sku": "A1", "qty": 2}},
	})
	want := map[string]string{
		"event":       "string=order_created",
		"total":       "number",
		"meta":        "object",
		"meta.source": "string",
		"meta.flag":   "boolean",
		"meta.note":   "null",
		"items":       "array",
		"items[].sku": "string",
		"items[].qty": "number",
	}
	if len(shape) != len(want) {
		t.Fatalf("shape size mismatch: got %v want %v", shape, want)
	}
	for k, v := range want {
		if shape[k] != v {
			t.Errorf("shape[%q] = %q, want %q", k, shape[k], v)
		}
	}
	if s := spectest.ComputeShape("raw-string"); len(s) != 0 {
		t.Fatalf("raw string should have empty shape, got %v", s)
	}

	sanitized := spectest.SanitizeHeaders(spectest.KV{
		"Session-Id":    "s1",
		"Authorization": "Bearer xyz",
		"X-API-Key":     "k1",
		"X-CSRF-Token":  "t1",
		"Cookie":        "c=1",
		"X-Secret":      "shh",
		"X-Request-Id":  "req-1",
	})
	for _, redacted := range []string{"Session-Id", "Authorization", "X-API-Key", "X-CSRF-Token", "Cookie", "X-Secret"} {
		if sanitized[redacted] != "…" {
			t.Errorf("header %s was not redacted: %q", redacted, sanitized[redacted])
		}
	}
	if sanitized["X-Request-Id"] != "req-1" {
		t.Errorf("non-sensitive header altered: %q", sanitized["X-Request-Id"])
	}
}

func TestRunMainEndToEndCoverageAndExport(t *testing.T) {
	dir := t.TempDir()
	behaviorFile := filepath.Join(dir, "behavior.md")
	behaviorDoc := `
## ORD-1. Orders
ORD-1.1. Creates an order and notifies downstream.
ORD-1.2. Infra-only covered requirement.
`
	if err := os.WriteFile(behaviorFile, []byte(behaviorDoc), 0o644); err != nil {
		t.Fatal(err)
	}

	var bizSpecs spectest.Specs[demoEnv]
	bizSpecs.Add("create order", func(b *spectest.B[demoEnv]) {
		b.GivenTimeRFC3339("2026-06-01T12:00:00Z")
		b.Given(spectest.GivenHTTP(
			func(e *demoEnv) *spectest.HTTPStub { return e.httpStub },
			"profile lookup succeeds",
			"GET", "/v1/profiles/u1",
			spectest.HTTPStubResponse{
				Status: 200,
				Body:   map[string]any{"id": "u1", "tier": "pro"},
				To:     "profile-svc",
			},
		))
		b.GivenFunc("valid session", func(_ context.Context, e *demoEnv) error {
			e.sessions.Seed("tok-1", "u1")
			return nil
		})
		b.When(spectest.Post[demoEnv]("/v1/orders", map[string]any{"sku": "A1"}, spectest.KV{"Session-Id": "tok-1"})).
			Then("returns 201 and publishes event").
			Covers("ORD-1.1").
			Expect(
				spectest.Status[demoEnv](http.StatusCreated),
				spectest.PartialJSON[demoEnv](map[string]any{"sku": "A1", "at": "2026-06-01T12:00:00Z"}),
				spectest.PublishedJSON[demoEnv]("orders", map[string]any{"event": "created", "sku": "A1"}, spectest.WithKey("u1")),
				spectest.HTTPRequest[demoEnv]("GET", "/v1/profiles/u1", spectest.WithTarget("profile-svc")),
				spectest.RedisCommands[demoEnv](spectest.RedisCall{Command: "GET", Key: "tok-1"}),
				spectest.DBQueries[demoEnv](1),
			)
	})

	var infraSpecs spectest.Specs[demoEnv]
	infraSpecs.Add("multi-step infra check", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Run("step one", func(_ context.Context, e *demoEnv) error {
			e.dbCount++
			return nil
		})).Then("first step runs").Covers("ORD-1.2").Expect(spectest.Success[demoEnv](), spectest.DBQueries[demoEnv](1))
		b.When(spectest.Run("step two", func(_ context.Context, e *demoEnv) error {
			return nil
		})).Then("counter reset between steps").Expect(spectest.Success[demoEnv](), spectest.DBQueries[demoEnv](0))
	})

	var cleanupCalls int
	cfg := spectest.Config[demoEnv]{
		BehaviorPath: behaviorFile,
		Features: []spectest.Feature[demoEnv]{
			{Name: "Orders", File: "./specs/orders.go", Specs: bizSpecs},
			{Name: "Infra", File: "./specs/infra.go", Infrastructure: true, Specs: infraSpecs},
		},
		NewEnv: func(_ context.Context) (*demoEnv, func() error, error) {
			env := &demoEnv{
				clock:    spectest.NewClock(time.Time{}),
				sessions: spectest.NewSessionStore(),
				kafka:    spectest.NewKafkaOut(),
				httpStub: spectest.NewHTTPStub(),
			}
			return env, func() error {
				env.cleaned = true
				cleanupCalls++
				return nil
			}, nil
		},
		HTTPHandler: func(e *demoEnv) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				uid, err := e.sessions.Get(r.Context(), r.Header.Get("Session-Id"))
				if err != nil {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				client := &http.Client{Transport: e.httpStub}
				resp, err := client.Get("http://profile-svc/v1/profiles/" + uid)
				if err != nil {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				_, _ = io.ReadAll(resp.Body)
				_ = resp.Body.Close()

				e.dbCount++
				_ = e.kafka.Produce(r.Context(), "orders", []byte(uid), []byte(`{"event":"created","sku":"A1"}`))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"sku": "A1",
					"at":  e.clock.Now().Format(time.RFC3339),
				})
			})
		},
		ClockOf:        func(e *demoEnv) *spectest.Clock { return e.clock },
		KafkaOutOf:     func(e *demoEnv) *spectest.KafkaOut { return e.kafka },
		SessionsOf:     func(e *demoEnv) *spectest.SessionStore { return e.sessions },
		HTTPStubOf:     func(e *demoEnv) *spectest.HTTPStub { return e.httpStub },
		DBQueryCountOf: func(e *demoEnv) *int { return &e.dbCount },
		ResetDBCounter: func(e *demoEnv) { e.dbCount = 0 },
	}

	// 1. Flag validation errors return exit 2.
	var out, errBuf bytes.Buffer
	if code := spectest.RunMain(cfg, []string{"-run", "Orders", "-coverage"}, &out, &errBuf); code != 2 {
		t.Fatalf("-run + -coverage: want exit 2, got %d", code)
	}
	if code := spectest.RunMain(cfg, []string{"-strict"}, &out, &errBuf); code != 2 {
		t.Fatalf("-strict without -coverage: want exit 2, got %d", code)
	}
	if code := spectest.RunMain(cfg, []string{"-run", "Orders", "-export-use-cases", "x.json"}, &out, &errBuf); code != 2 {
		t.Fatalf("-run + -export-use-cases: want exit 2, got %d", code)
	}

	// 2. Strict coverage WITHOUT -include-infrastructure must fail (ORD-1.2 is only covered by infra!).
	out.Reset()
	errBuf.Reset()
	exportFile := filepath.Join(dir, "use_cases.json")
	if code := spectest.RunMain(cfg, []string{"-coverage", "-strict", "-export-use-cases", exportFile, "-no-color"}, &out, &errBuf); code != 1 {
		t.Fatalf("expected exit 1 for uncovered ORD-1.2 without -include-infrastructure, got %d\nstdout:\n%s\nstderr:\n%s", code, out.String(), errBuf.String())
	}
	if !strings.Contains(out.String(), "ORD-1.2") || !strings.Contains(out.String(), "NONE") {
		t.Fatalf("expected ORD-1.2 NONE in coverage output:\n%s", out.String())
	}
	if cleanupCalls != 2 {
		t.Fatalf("expected 2 scenario cleanups, got %d", cleanupCalls)
	}

	// Verify exported JSON excludes infrastructure by default and contains given_http, kafka, http_out, redacted headers.
	rawExport, err := os.ReadFile(exportFile)
	if err != nil {
		t.Fatalf("read export: %v", err)
	}
	var exported []spectest.ExportedUseCase
	if err := json.Unmarshal(rawExport, &exported); err != nil {
		t.Fatalf("unmarshal export: %v", err)
	}
	if len(exported) != 1 || exported[0].Group != "Orders" {
		t.Fatalf("expected only 1 business use case in export, got %+v", exported)
	}
	var sawGivenHTTP, sawPublishedKafka, sawThenHTTPOut bool
	for _, st := range exported[0].Steps {
		if st.Kind == "given" && st.HTTPOut == "GET /v1/profiles/u1" && st.To == "profile-svc" && st.HTTPResponse != nil && *st.HTTPResponse == 200 {
			sawGivenHTTP = true
		}
		if st.Kind == "then" && st.Kafka == "orders" && len(st.Shapes) == 1 && st.Shapes[0]["event"] == "string=created" {
			sawPublishedKafka = true
		}
		if st.Kind == "then" && st.HTTPOut == "GET /v1/profiles/u1" && st.To == "profile-svc" {
			sawThenHTTPOut = true
		}
	}
	if !sawGivenHTTP || !sawPublishedKafka || !sawThenHTTPOut {
		t.Fatalf("missing expected export steps (givenHTTP=%v kafka=%v httpOut=%v):\n%s",
			sawGivenHTTP, sawPublishedKafka, sawThenHTTPOut, string(rawExport))
	}

	// 3. Strict coverage WITH -include-infrastructure passes (exit 0) and exports both features.
	out.Reset()
	errBuf.Reset()
	if code := spectest.RunMain(cfg, []string{"-coverage", "-strict", "-include-infrastructure", "-export-use-cases", exportFile, "-no-color"}, &out, &errBuf); code != 0 {
		t.Fatalf("expected exit 0 with -include-infrastructure, got %d\nstdout:\n%s\nstderr:\n%s", code, out.String(), errBuf.String())
	}
	rawExport, _ = os.ReadFile(exportFile)
	exported = nil
	if err := json.Unmarshal(rawExport, &exported); err != nil {
		t.Fatal(err)
	}
	if len(exported) != 2 {
		t.Fatalf("expected 2 use cases with -include-infrastructure, got %d", len(exported))
	}
}
