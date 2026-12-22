package spectest_test

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oneclick-llc/go-spectest"
)

func TestNewEnvPartialErrorRunsCleanup(t *testing.T) {
	cleaned := false
	var specs spectest.Specs[demoEnv]
	specs.Add("s", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Run("noop", func(context.Context, *demoEnv) error { return nil })).
			Then("ok").Covers("A-1").Expect(spectest.Success[demoEnv]())
	})

	cfg := spectest.Config[demoEnv]{
		NewEnv: func(context.Context) (*demoEnv, func() error, error) {
			return &demoEnv{}, func() error {
				cleaned = true
				return errors.New("cleanup boom")
			}, errors.New("init boom")
		},
	}

	_, _, failures := spectest.RunScenario(cfg, specs[0])
	if !cleaned {
		t.Fatal("expected cleanup to run even when NewEnv returned an error")
	}
	if len(failures) != 2 || !strings.Contains(failures[0].Error(), "init boom") || !strings.Contains(failures[1].Error(), "cleanup boom") {
		t.Fatalf("expected both init and cleanup errors, got %v", failures)
	}
}

func TestStepTimeoutFailsEvenWhenCheckExpectsError(t *testing.T) {
	var specs spectest.Specs[demoEnv]
	specs.Add("hung step", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Run("hang", func(ctx context.Context, _ *demoEnv) error {
			<-ctx.Done()
			return ctx.Err()
		})).Then("should fail on runner timeout, not pass Error()").
			Covers("A-1").
			Expect(spectest.Error[demoEnv]())
	})

	cfg := spectest.Config[demoEnv]{
		StepTimeout: 30 * time.Millisecond,
		NewEnv: func(context.Context) (*demoEnv, func() error, error) {
			return &demoEnv{}, nil, nil
		},
	}

	_, _, failures := spectest.RunScenario(cfg, specs[0])
	if len(failures) == 0 || !strings.Contains(failures[0].Error(), "scenario timed out") {
		t.Fatalf("expected runner timeout failure, got %v", failures)
	}
}

func TestSanitizeHeadersNormalizedAPIKeyAndRootArrayShape(t *testing.T) {
	sanitized := spectest.SanitizeHeaders(spectest.KV{
		"X-ApiKey":  "1",
		"ApiKey":    "2",
		"X-API_KEY": "3",
		"X-Api-Key": "4",
		"X-Safe":    "ok",
	})
	for _, h := range []string{"X-ApiKey", "ApiKey", "X-API_KEY", "X-Api-Key"} {
		if sanitized[h] != "…" {
			t.Errorf("header %s was not redacted: %q", h, sanitized[h])
		}
	}
	if sanitized["X-Safe"] != "ok" {
		t.Errorf("safe header altered: %q", sanitized["X-Safe"])
	}

	shape := spectest.ComputeShape([]any{map[string]any{"id": 1, "name": "a"}})
	if shape["[].id"] != "number" || shape["[].name"] != "string" {
		t.Fatalf("unexpected root array shape: %v", shape)
	}
}

func TestExportEdgeCases(t *testing.T) {
	// 1. GivenHTTP strips "re:" prefix in exported http_out.
	setup := spectest.GivenHTTP(
		func(e *demoEnv) *spectest.HTTPStub { return e.httpStub },
		"regex stub",
		"GET", spectest.Regexp(`^/v1/orders/\d+$`),
		spectest.HTTPStubResponse{Status: 200, Body: map[string]any{"ok": true}, To: "order-svc"},
	)
	if setup.Export == nil || setup.Export.HTTPOut != `GET ^/v1/orders/\d+$` {
		t.Fatalf("expected stripped regexp in http_out, got %+v", setup.Export)
	}

	// 2. Root array HTTP body, trailing garbage HTTP response, KafkaMsg([]byte), and multi-target HTTPRequest checks.
	var specs spectest.Specs[demoEnv]
	specs.Add("http root array and garbage resp", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Post[demoEnv]("/v1/bulk", []map[string]any{{"id": 1}})).
			Then("ignores trailing garbage").
			Covers("A-1").
			Expect(
				spectest.Status[demoEnv](200),
				spectest.HTTPRequest[demoEnv]("POST", "/v1/hook",
					spectest.WithBodyPartial(map[string]any{"kind": "alpha"}),
					spectest.WithTarget("alpha-svc")),
				spectest.HTTPRequest[demoEnv]("POST", "/v1/hook",
					spectest.WithBodyPartial(map[string]any{"kind": "beta"}),
					spectest.WithTarget("beta-svc")),
				spectest.HTTPRequest[demoEnv]("POST", "/v1/hook",
					spectest.WithTarget("never-svc"),
					spectest.WithCount(0)),
			)
	})
	specs.Add("kafka bytes and tombstone", func(b *spectest.B[demoEnv]) {
		b.When(spectest.KafkaBatch[demoEnv]("events",
			spectest.KafkaMsg([]byte(`{"event":"created","id":7}`)),
			spectest.KafkaMsg([]byte(nil)),
		)).Then("decodes bytes and keeps tombstone").
			Covers("A-1").
			Expect(spectest.Success[demoEnv]())
	})

	reqs := []spectest.RecordedHTTPRequest{
		{Method: "POST", URL: "http://hook/v1/hook", Path: "/v1/hook", Body: []byte(`{"kind":"beta","n":2}`)},
		{Method: "POST", URL: "http://hook/v1/hook", Path: "/v1/hook", Body: []byte(`{"kind":"alpha","n":1}`)},
	}
	outcomes := []spectest.ScenarioOutcome[demoEnv]{
		{
			Feature:  "Export",
			Scenario: specs[0],
			Results: []spectest.StepResult{{
				StatusCode:   200,
				Body:         []byte(`{"ok":true} garbage`),
				HTTPRequests: &reqs,
			}},
		},
		{
			Feature:  "Export",
			Scenario: specs[1],
			Results:  []spectest.StepResult{{Processed: true}},
		},
	}

	exported := spectest.BuildUseCasesExport(outcomes, false)
	if len(exported) != 2 {
		t.Fatalf("expected 2 exported use cases, got %d", len(exported))
	}

	// Check root array when_http shape.
	whenHTTP := exported[0].Steps[0]
	if len(whenHTTP.Shapes) != 1 || whenHTTP.Shapes[0]["[].id"] != "number" {
		t.Fatalf("expected root array shape in when_http, got %+v", whenHTTP.Shapes)
	}
	// Check trailing garbage response has nil Data and empty Shapes.
	thenHTTP := exported[0].Steps[1]
	if thenHTTP.Data != nil || len(thenHTTP.Shapes) != 0 {
		t.Fatalf("expected nil data/shapes for trailing-garbage response, got data=%#v shapes=%v", thenHTTP.Data, thenHTTP.Shapes)
	}
	// Check two outbound HTTP requests got attributed to beta-svc and alpha-svc respectively (not never-svc).
	if len(exported[0].Steps) != 4 {
		t.Fatalf("expected 4 steps (when, then, 2 http_out), got %d: %+v", len(exported[0].Steps), exported[0].Steps)
	}
	if exported[0].Steps[2].To != "beta-svc" || exported[0].Steps[3].To != "alpha-svc" {
		t.Fatalf("wrong target attribution: step2.To=%q step3.To=%q", exported[0].Steps[2].To, exported[0].Steps[3].To)
	}

	// Check Kafka []byte decoded as JSON object + shape, and []byte(nil) kept as nil tombstone.
	whenKafka := exported[1].Steps[0]
	payloads, ok := whenKafka.Data.([]any)
	if !ok || len(payloads) != 2 {
		t.Fatalf("unexpected kafka payloads: %#v", whenKafka.Data)
	}
	if _, isMap := payloads[0].(map[string]any); !isMap {
		t.Fatalf("expected JSON object from []byte payload, got %T (%#v)", payloads[0], payloads[0])
	}
	if payloads[1] != nil {
		t.Fatalf("expected nil tombstone for []byte(nil), got %#v", payloads[1])
	}
	if len(whenKafka.Shapes) != 2 || whenKafka.Shapes[0]["event"] != "string=created" || len(whenKafka.Shapes[1]) != 0 {
		t.Fatalf("unexpected kafka shapes: %+v", whenKafka.Shapes)
	}
}

func TestReadRequirementsTyposAndProse(t *testing.T) {
	// Normal prose with UTF-8 and ISO-8601 must not trigger false positives.
	valid := `
## UTF-8 support
## ORD-1. Orders
UTF-8 is supported everywhere.
ISO-8601 timestamps are UTC.
ORD-1.1. Creates an order.
`
	reqs, err := spectest.ReadRequirements(strings.NewReader(valid))
	if err != nil || len(reqs) != 1 || reqs[0].ID != "ORD-1.1" {
		t.Fatalf("expected valid parse with prose, got reqs=%+v err=%v", reqs, err)
	}

	for name, bad := range map[string]string{
		"nested missing dot":        "## ORD-1. Orders\nORD-1.2 Missing dot\n",
		"known prefix no dot":       "## ORD-1. Orders\nORD-2 Missing dot\n",
		"known prefix before valid": "ORD-1 Missing dot\nORD-2. Valid rule.\n",
		"heading missing dot":       "## ORD-1 Orders\nORD-1.1. Rule\n",
	} {
		if _, err := spectest.ReadRequirements(strings.NewReader(bad)); err == nil || !strings.Contains(err.Error(), "missing a trailing period") {
			t.Errorf("%s: expected missing period error, got %v", name, err)
		}
	}
}

func TestValidateFeaturesUpfrontStructure(t *testing.T) {
	reqs := []spectest.Requirement{{ID: "A-1", Text: "Rule"}}

	var emptySteps spectest.Specs[demoEnv]
	emptySteps.Add("no steps", func(b *spectest.B[demoEnv]) {})

	var missingThen spectest.Specs[demoEnv]
	missingThen.Add("no then", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Get[demoEnv]("/")).Covers("A-1").Expect(spectest.Status[demoEnv](200))
	})

	var missingChecks spectest.Specs[demoEnv]
	missingChecks.Add("no checks", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Get[demoEnv]("/")).Then("ok").Covers("A-1")
	})

	var zeroReq spectest.Specs[demoEnv]
	zeroReq.Add("zero req", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Request[demoEnv]{}).Then("ok").Covers("A-1").Expect(spectest.Status[demoEnv](200))
	})

	for name, s := range map[string]spectest.Specs[demoEnv]{
		"empty steps":    emptySteps,
		"missing then":   missingThen,
		"missing checks": missingChecks,
		"zero request":   zeroReq,
	} {
		if err := spectest.ValidateFeatures(reqs, []spectest.Feature[demoEnv]{{Name: "F", Specs: s}}); err == nil {
			t.Errorf("%s: expected ValidateFeatures error", name)
		}
	}
}

func TestMultiStepCoverageStatesAndSafeKafkaFailurePrint(t *testing.T) {
	dir := t.TempDir()
	behaviorFile := filepath.Join(dir, "behavior.md")
	doc := `
## INF-1. Multi-step
INF-1.1. Step 1 passes.
INF-1.2. Step 2 fails.
INF-1.3. Step 3 not run.
`
	if err := os.WriteFile(behaviorFile, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}

	var infra spectest.Specs[demoEnv]
	infra.Add("three steps", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Run("one", func(context.Context, *demoEnv) error { return nil })).
			Then("step 1").Covers("INF-1.1").Expect(spectest.Success[demoEnv]())
		b.When(spectest.Run("two", func(context.Context, *demoEnv) error { return errors.New("boom") })).
			Then("step 2").Covers("INF-1.2").Expect(spectest.Success[demoEnv]())
		b.When(spectest.Run("three", func(context.Context, *demoEnv) error { return nil })).
			Then("step 3").Covers("INF-1.3").Expect(spectest.Success[demoEnv]())
	})

	var out, errBuf bytes.Buffer
	cfg := spectest.Config[demoEnv]{
		BehaviorPath: behaviorFile,
		Features:     []spectest.Feature[demoEnv]{{Name: "Infra", Infrastructure: true, Specs: infra}},
		NewEnv:       func(context.Context) (*demoEnv, func() error, error) { return &demoEnv{}, nil, nil },
	}
	code := spectest.RunMain(cfg, []string{"-coverage", "-include-infrastructure", "-no-color"}, &out, &errBuf)
	if code != 1 {
		t.Fatalf("expected exit 1, got %d", code)
	}
	gotStates := map[string]string{}
	for _, line := range strings.Split(out.String(), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && strings.HasPrefix(fields[0], "INF-") {
			gotStates[fields[0]] = fields[1]
		}
	}
	for id, want := range map[string]string{"INF-1.1": "PASS", "INF-1.2": "FAIL", "INF-1.3": "NOT_RUN"} {
		if gotStates[id] != want {
			t.Errorf("%s state = %q, want %q\nfull output:\n%s", id, gotStates[id], want, out.String())
		}
	}

	// Unmarshalable Kafka payload must not double-panic during failure printing.
	var badKafka spectest.Specs[demoEnv]
	badKafka.Add("unmarshalable kafka", func(b *spectest.B[demoEnv]) {
		b.When(spectest.KafkaBatch[demoEnv]("t", spectest.KafkaMsg(make(chan int)))).
			Then("fails safely").Covers("INF-1.1").Expect(spectest.Success[demoEnv]())
	})
	cfg2 := spectest.Config[demoEnv]{
		BehaviorPath: behaviorFile,
		Features:     []spectest.Feature[demoEnv]{{Name: "Kafka", Specs: badKafka}},
		NewEnv:       func(context.Context) (*demoEnv, func() error, error) { return &demoEnv{}, nil, nil },
		ExecuteKafka: func(_ context.Context, _ *demoEnv, req spectest.Request[demoEnv]) (bool, error) {
			_ = spectest.EncodeKafkaPayload(req.Messages[0].Payload)
			return true, nil
		},
	}
	out.Reset()
	errBuf.Reset()
	if code := spectest.RunMain(cfg2, []string{"-no-color"}, &out, &errBuf); code != 1 {
		t.Fatalf("expected clean exit 1 for unmarshalable kafka payload, got %d\nstdout:\n%s\nstderr:\n%s", code, out.String(), errBuf.String())
	}
	if !strings.Contains(out.String(), "<unmarshalable") {
		t.Fatalf("expected safe <unmarshalable ...> message in stdout:\n%s", out.String())
	}
}

func TestRound2Fixes(t *testing.T) {
	// 1. Deadline expiring inside ExpectFunc fails the scenario instead of passing.
	var s spectest.Specs[demoEnv]
	s.Add("check times out", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Run[demoEnv]("fast", func(context.Context, *demoEnv) error { return nil })).
			Then("runs check").Covers("A-1").
			ExpectFunc("slow check", func(ctx context.Context, _ *demoEnv, _ spectest.StepResult) error {
				<-ctx.Done()
				return nil
			})
	})
	cfg := spectest.Config[demoEnv]{
		StepTimeout: 25 * time.Millisecond,
		NewEnv:      func(context.Context) (*demoEnv, func() error, error) { return &demoEnv{}, nil, nil },
	}
	_, _, failures := spectest.RunScenario(cfg, s[0])
	if len(failures) == 0 || !strings.Contains(failures[0].Error(), "scenario timed out") {
		t.Fatalf("expected scenario timeout failure after slow check, got %v", failures)
	}

	// 2. Unmarshalable WithBodyPartial + WithTarget must not re-panic during BuildUseCasesExport.
	var badBody spectest.Specs[demoEnv]
	badBody.Add("unmarshalable expected http body", func(b *spectest.B[demoEnv]) {
		b.When(spectest.Run[demoEnv]("call", func(_ context.Context, env *demoEnv) error {
			req, _ := http.NewRequest(http.MethodPost, "https://svc.internal/v1/x", strings.NewReader(`{"ok":true}`))
			_, err := (&http.Client{Transport: env.httpStub}).Do(req)
			return err
		})).Then("checks body").Covers("A-1").Expect(
			spectest.HTTPRequest[demoEnv]("POST", "/v1/x",
				spectest.WithTarget("svc"),
				spectest.WithBodyPartial(make(chan int)),
			),
		)
	})
	cfg2 := spectest.Config[demoEnv]{
		NewEnv: func(context.Context) (*demoEnv, func() error, error) {
			stub := spectest.NewHTTPStub()
			stub.Stub("POST", "/v1/x", spectest.HTTPStubResponse{Status: 200})
			return &demoEnv{httpStub: stub}, nil, nil
		},
		HTTPStubOf: func(e *demoEnv) *spectest.HTTPStub { return e.httpStub },
	}
	failedStep, results, fails := spectest.RunScenario(cfg2, badBody[0])
	if len(fails) == 0 {
		t.Fatal("expected panic failure during RunScenario for unmarshalable WithBodyPartial")
	}
	exported := spectest.BuildUseCasesExport([]spectest.ScenarioOutcome[demoEnv]{{
		Feature: "F", Scenario: badBody[0], Results: results, Failures: fails, FailedStep: failedStep,
	}}, false)
	if len(exported) != 1 {
		t.Fatalf("expected clean export without panic, got %d entries", len(exported))
	}

	// 3. Conflicting header casing inside one KV panics deterministically.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic on conflicting header casing inside single KV")
			}
		}()
		_ = spectest.Get[demoEnv]("/", spectest.KV{"Authorization": "a", "authorization": "b"})
	}()
}
