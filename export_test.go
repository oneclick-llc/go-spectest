package spectest_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oneclick-llc/go-spectest"
)

func TestGivenTimePreservesSubSecondPrecision(t *testing.T) {
	var specs spectest.Specs[testEnv]
	specs.Add("whole second", func(b *spectest.B[testEnv]) {
		b.GivenTimeRFC3339("2026-06-01T12:00:00Z")
		b.When(spectest.Get[testEnv]("/items")).Then("ok").Covers("A-1").Expect(spectest.Status[testEnv](200))
	})
	specs.Add("fractional second RFC3339", func(b *spectest.B[testEnv]) {
		b.GivenTimeRFC3339("2026-06-01T12:34:56.789Z")
		b.When(spectest.Get[testEnv]("/items")).Then("ok").Covers("A-1").Expect(spectest.Status[testEnv](200))
	})
	specs.Add("fractional second GivenTime non-UTC", func(b *spectest.B[testEnv]) {
		loc := time.FixedZone("UTC+2", 2*3600)
		b.GivenTime(time.Date(2026, 6, 1, 14, 34, 56, 789_000_000, loc))
		b.When(spectest.Get[testEnv]("/items")).Then("ok").Covers("A-1").Expect(spectest.Status[testEnv](200))
	})

	wantDescs := []string{
		"service clock is fixed to 2026-06-01T12:00:00Z",
		"service clock is fixed to 2026-06-01T12:34:56.789Z",
		"service clock is fixed to 2026-06-01T12:34:56.789Z",
	}

	outcomes := make([]spectest.ScenarioOutcome[testEnv], len(specs))
	for i, sc := range specs {
		if len(sc.Setups) != 1 || sc.Setups[0].Desc != wantDescs[i] {
			t.Fatalf("spec %q Setup.Desc = %q, want %q", sc.Name, sc.Setups[0].Desc, wantDescs[i])
		}
		outcomes[i] = spectest.ScenarioOutcome[testEnv]{
			Feature:  "Clock",
			Scenario: sc,
			Results:  []spectest.StepResult{{StatusCode: 200}},
		}
	}

	exportPath := filepath.Join(t.TempDir(), "use_cases.json")
	if err := spectest.WriteUseCasesJSON(exportPath, outcomes, false); err != nil {
		t.Fatalf("WriteUseCasesJSON failed: %v", err)
	}
	raw, err := os.ReadFile(exportPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	var exported []spectest.ExportedUseCase
	if err := json.Unmarshal(raw, &exported); err != nil {
		t.Fatalf("Unmarshal exported JSON failed: %v", err)
	}
	if len(exported) != len(wantDescs) {
		t.Fatalf("expected %d exported use cases, got %d", len(wantDescs), len(exported))
	}
	for i, want := range wantDescs {
		if got := exported[i].Steps[0].Text; got != want {
			t.Errorf("exported[%d].Steps[0].Text = %q, want %q", i, got, want)
		}
	}
}

func TestExportHTTPQueryValidMalformedAndSanitized(t *testing.T) {
	exportWhenStep := func(t *testing.T, uri string) (spectest.ExportedStep, map[string]any, string) {
		t.Helper()
		var specs spectest.Specs[testEnv]
		specs.Add("query case", func(b *spectest.B[testEnv]) {
			b.When(spectest.Get[testEnv](uri)).Then("ok").Covers("A-1").Expect(spectest.Status[testEnv](200))
		})
		outcomes := []spectest.ScenarioOutcome[testEnv]{{
			Feature:  "Query",
			Scenario: specs[0],
			Results:  []spectest.StepResult{{StatusCode: 200}},
		}}

		exportPath := filepath.Join(t.TempDir(), "use_cases.json")
		if err := spectest.WriteUseCasesJSON(exportPath, outcomes, false); err != nil {
			t.Fatalf("WriteUseCasesJSON(%q) failed: %v", uri, err)
		}
		raw, err := os.ReadFile(exportPath)
		if err != nil {
			t.Fatalf("ReadFile failed: %v", err)
		}
		var exported []spectest.ExportedUseCase
		if err := json.Unmarshal(raw, &exported); err != nil {
			t.Fatalf("Unmarshal exported JSON(%q) failed: %v", uri, err)
		}
		if len(exported) != 1 || len(exported[0].Steps) < 1 {
			t.Fatalf("unexpected exported structure for %q: %+v", uri, exported)
		}
		step := exported[0].Steps[0]
		data, ok := step.Data.(map[string]any)
		if !ok {
			t.Fatalf("expected map data for %q, got %T (%#v)", uri, step.Data, step.Data)
		}
		stepJSON, err := json.Marshal(step)
		if err != nil {
			t.Fatalf("Marshal ExportedStep(%q) failed: %v", uri, err)
		}
		return step, data, string(stepJSON)
	}

	assertNoLeaks := func(t *testing.T, uri, stepJSON string, forbidden []string) {
		t.Helper()
		for _, secret := range forbidden {
			if strings.Contains(stepJSON, secret) {
				t.Errorf("exported step JSON for %q leaked %q:\n%s", uri, secret, stepJSON)
			}
		}
	}

	// 1. Valid query: params populated, no raw_query.
	t.Run("valid query", func(t *testing.T) {
		_, data, _ := exportWhenStep(t, "/items?ok=1&limit=10")
		if _, hasRaw := data["raw_query"]; hasRaw {
			t.Fatalf("valid query must not set raw_query, got %#v", data)
		}
		params, ok := data["params"].(map[string]any)
		if !ok || params["ok"] != "1" || params["limit"] != "10" {
			t.Fatalf("unexpected params: %#v", data["params"])
		}
	})

	// 2. Valid query with sensitive single and multi-valued params: redacted in params, no raw_query, shapes intact.
	t.Run("valid query with sensitive single param", func(t *testing.T) {
		step, data, stepJSON := exportWhenStep(t, "/items?token=supersecret&limit=10")
		if _, hasRaw := data["raw_query"]; hasRaw {
			t.Fatalf("valid query must not set raw_query, got %#v", data)
		}
		params, ok := data["params"].(map[string]any)
		if !ok || params["token"] != "…" || params["limit"] != "10" {
			t.Fatalf("unexpected params: %#v", data["params"])
		}
		if len(step.Shapes) != 1 || step.Shapes[0]["token"] != "string" || step.Shapes[0]["limit"] != "string" {
			t.Fatalf("unexpected shapes: %+v", step.Shapes)
		}
		assertNoLeaks(t, "/items?token=supersecret&limit=10", stepJSON, []string{"supersecret"})
	})

	t.Run("valid query with sensitive multi-valued param", func(t *testing.T) {
		step, data, stepJSON := exportWhenStep(t, "/items?token=supersecret&token=hunter2&limit=10")
		if _, hasRaw := data["raw_query"]; hasRaw {
			t.Fatalf("valid query must not set raw_query, got %#v", data)
		}
		params, ok := data["params"].(map[string]any)
		if !ok || params["limit"] != "10" {
			t.Fatalf("unexpected params: %#v", data["params"])
		}
		vals, ok := params["token"].([]any)
		if !ok || len(vals) != 2 || vals[0] != "…" || vals[1] != "…" {
			t.Fatalf("expected 2 redacted token values, got %#v", params["token"])
		}
		if len(step.Shapes) != 1 || step.Shapes[0]["token"] != "array" || step.Shapes[0]["limit"] != "string" {
			t.Fatalf("unexpected shapes: %+v", step.Shapes)
		}
		assertNoLeaks(t, "/items?token=supersecret&token=hunter2&limit=10", stepJSON, []string{"supersecret", "hunter2"})
	})

	// 3. Malformed query only: raw_query preserved verbatim, no params, valid export.
	t.Run("malformed query only", func(t *testing.T) {
		_, data, _ := exportWhenStep(t, "/items?id=%ZZ")
		if _, hasParams := data["params"]; hasParams {
			t.Fatalf("expected no params for wholly malformed query, got %#v", data["params"])
		}
		if got := data["raw_query"]; got != "id=%ZZ" {
			t.Fatalf("raw_query = %#v, want %q", got, "id=%ZZ")
		}
	})

	// 4. Partially valid + malformed query: valid params AND raw_query both recorded.
	t.Run("partially valid and malformed query", func(t *testing.T) {
		_, data, _ := exportWhenStep(t, "/items?ok=1&bad=%ZZ")
		params, ok := data["params"].(map[string]any)
		if !ok || params["ok"] != "1" || len(params) != 1 {
			t.Fatalf("unexpected params: %#v", data["params"])
		}
		if got := data["raw_query"]; got != "ok=1&bad=%ZZ" {
			t.Fatalf("raw_query = %#v, want %q", got, "ok=1&bad=%ZZ")
		}
	})

	// 5. Malformed queries containing sensitive parameters redact values in BOTH params and raw_query.
	allSecrets := []string{"supersecret", "hunter2", "k1", "s1", `"sec"`, "=sec", "bearer", "c1", "part1", "part2"}
	sensitiveCases := []struct {
		name       string
		uri        string
		wantRaw    string
		wantParams map[string]any
	}{
		{
			name:       "token parameter",
			uri:        "/items?token=supersecret&id=%ZZ",
			wantRaw:    "token=…&id=%ZZ",
			wantParams: map[string]any{"token": "…"},
		},
		{
			name:       "password parameter",
			uri:        "/items?password=hunter2&id=%ZZ",
			wantRaw:    "password=…&id=%ZZ",
			wantParams: map[string]any{"password": "…"},
		},
		{
			name:       "percent-encoded sensitive key",
			uri:        "/items?pass%77ord=hunter2&id=%ZZ",
			wantRaw:    "pass%77ord=…&id=%ZZ",
			wantParams: map[string]any{"password": "…"},
		},
		{
			name:    "normalized sensitive keys",
			uri:     "/items?api_key=k1&x-session-id=s1&client_secret=sec&authorization=bearer&cookie=c1&id=%ZZ",
			wantRaw: "api_key=…&x-session-id=…&client_secret=…&authorization=…&cookie=…&id=%ZZ",
			wantParams: map[string]any{
				"api_key":       "…",
				"x-session-id":  "…",
				"client_secret": "…",
				"authorization": "…",
				"cookie":        "…",
			},
		},
		{
			name:    "semicolon separator with sensitive key",
			uri:     "/items?ok=1;token=supersecret",
			wantRaw: "ok=1;token=…",
		},
		{
			name:    "semicolon inside sensitive value",
			uri:     "/items?token=part1;part2&id=%ZZ",
			wantRaw: "token=…;…&id=%ZZ",
		},
	}
	for _, tc := range sensitiveCases {
		t.Run(tc.name, func(t *testing.T) {
			_, data, stepJSON := exportWhenStep(t, tc.uri)
			if got := data["raw_query"]; got != tc.wantRaw {
				t.Errorf("raw_query(%q) = %#v, want %q", tc.uri, got, tc.wantRaw)
			}
			if tc.wantParams != nil {
				params, ok := data["params"].(map[string]any)
				if !ok || len(params) != len(tc.wantParams) {
					t.Errorf("params(%q) = %#v, want %#v", tc.uri, data["params"], tc.wantParams)
				} else {
					for k, wantV := range tc.wantParams {
						if params[k] != wantV {
							t.Errorf("params(%q)[%q] = %#v, want %#v", tc.uri, k, params[k], wantV)
						}
					}
				}
			}
			assertNoLeaks(t, tc.uri, stepJSON, allSecrets)
		})
	}
}

func TestExportRedactsSensitiveHeadersBodiesAndKafkaPayloads(t *testing.T) {
	// Password header is redacted alongside other sensitive headers.
	headers := spectest.SanitizeHeaders(spectest.KV{
		"Password":   "pw-1",
		"X-Password": "pw-2",
		"X-Safe":     "ok",
	})
	if headers["Password"] != "…" || headers["X-Password"] != "…" || headers["X-Safe"] != "ok" {
		t.Fatalf("unexpected SanitizeHeaders: %#v", headers)
	}

	type nestedSecret struct {
		PrivateKey string `json:"private_key"`
		PublicID   int64  `json:"public_id"`
	}

	var specs spectest.Specs[testEnv]
	specs.Add("redacts structured HTTP and Kafka payloads while preserving shapes", func(b *spectest.B[testEnv]) {
		b.Given(spectest.GivenHTTP(
			func(*testEnv) *spectest.HTTPStub { return nil },
			"downstream auth call",
			"GET", "/v1/check?token=given-url-secret&private_key=given-priv-secret&ok=1",
			spectest.HTTPStubResponse{Status: 200, To: "auth-svc"},
		))

		b.When(spectest.Post[testEnv]("/v1/login", map[string]any{
			"password":   "req-pw-secret",
			"secretPin":  123456,
			"hasToken":   true,
			"session_id": "req-session-secret",
			"cookie":     "req-cookie-secret",
			"embedded":   `{"secret_obj":{"a":"nested-str-secret"},"safe":"ok"}`,
			"nested":     map[string]any{"api_key": "req-apikey-secret", "safe": "visible"},
		}, spectest.KV{"X-Password": "hdr-pw-secret"})).
			Then("authenticates").Covers("A-1").Expect(spectest.Status[testEnv](200))

		b.When(spectest.Post[testEnv]("/v1/form", "password=form-pw-secret&private_key=form-priv-secret&id=42",
			spectest.KV{"Content-Type": "application/x-www-form-urlencoded; charset=utf-8"})).
			Then("accepts form").Covers("A-1").Expect(spectest.Status[testEnv](200))

		b.When(spectest.Post[testEnv]("/v1/raw", "token=raw-form-no-ct&id=7",
			spectest.KV{"Content-Type": "text/plain"})).
			Then("accepts plain text").Covers("A-1").Expect(spectest.Status[testEnv](200))

		b.When(spectest.Post[testEnv]("/v1/broken", `{"password":"broken-req-secret",`,
			spectest.KV{"Content-Type": "application/json"})).
			Then("rejects broken JSON").Covers("A-1").Expect(spectest.Status[testEnv](400))

		b.When(spectest.KafkaBatch[testEnv]("events",
			spectest.KafkaMsg(map[string]any{
				"nested": []any{map[string]any{
					"password":             []any{"kafka-array-secret"},
					"invalid_device_token": false,
					"device_token":         "kafka-token-secret",
					"profile_private":      true,
					"setting_key":          "mentions",
				}},
			}),
			spectest.KafkaMsg(`{"authorization":"kafka-json-secret","secret_obj":{"a":"nested-secret","b":8675309}}`),
			spectest.KafkaMsg(`{"token":"truncated-kafka-secret`),
			spectest.KafkaMsg(`{"id":12`),
			spectest.KafkaMsg(nestedSecret{PrivateKey: "struct-priv-secret", PublicID: 9007199254740993}),
		)).Then("consumes").Covers("A-1").Expect(spectest.Success[testEnv]())
	})

	pubs := []spectest.PublishedRecord{{
		Topic:   "out",
		Payload: []byte(`{"event":"sent","client_secret":"pub-secret","count":3}`),
	}}
	outReqs := []spectest.RecordedHTTPRequest{
		{
			Method: "POST",
			URL:    "https://downstream/v1/push",
			Path:   "/v1/push",
			Body:   []byte(`{"device_token":"out-http-token","priority":1}`),
			To:     "push-svc",
		},
		{
			Method: "POST",
			URL:    "https://downstream/v1/form",
			Path:   "/v1/form",
			Header: map[string][]string{"content-type": {"application/x-www-form-urlencoded"}},
			Body:   []byte(`token=out-form-secret&user=u1`),
			To:     "form-svc",
		},
		{
			Method: "GET",
			URL:    "https://user:url-pass-secret@downstream?token=empty-path-secret&ok=1",
			Path:   "",
			To:     "root-svc",
		},
	}
	outcomes := []spectest.ScenarioOutcome[testEnv]{{
		Feature:  "Redaction",
		Scenario: specs[0],
		Results: []spectest.StepResult{
			{
				StatusCode:   200,
				Body:         []byte(`{"data":[{"token":"resp-token-secret","secret_id":777,"ok":true}]}`),
				Published:    &pubs,
				HTTPRequests: &outReqs,
			},
			{StatusCode: 200},
			{StatusCode: 200},
			{StatusCode: 400},
			{Processed: true},
		},
	}}

	exportPath := filepath.Join(t.TempDir(), "use_cases.json")
	if err := spectest.WriteUseCasesJSON(exportPath, outcomes, false); err != nil {
		t.Fatalf("WriteUseCasesJSON failed: %v", err)
	}
	raw, err := os.ReadFile(exportPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	rawStr := string(raw)

	for _, forbidden := range []string{
		"given-url-secret", "given-priv-secret",
		"req-pw-secret", "123456", "req-session-secret", "req-cookie-secret",
		"nested-str-secret", "req-apikey-secret", "hdr-pw-secret",
		"form-pw-secret", "form-priv-secret", "raw-form-no-ct", "broken-req-secret",
		"kafka-array-secret", "kafka-token-secret", "kafka-json-secret",
		"nested-secret", "8675309", "truncated-kafka-secret", "struct-priv-secret",
		"pub-secret", "out-http-token", "out-form-secret",
		"url-pass-secret", "empty-path-secret",
		"resp-token-secret", "777",
	} {
		if strings.Contains(rawStr, forbidden) {
			t.Errorf("exported use_cases.json leaked secret %q:\n%s", forbidden, rawStr)
		}
	}

	// Non-secret fields, int64 precision, boolean flags, sanitized URLs, and original shapes must remain intact.
	for _, want := range []string{
		`"http_out": "GET /v1/check?token=…&private_key=…&ok=1"`,
		`"http_out": "GET https://user:%E2%80%A6@downstream?token=…&ok=1"`,
		`"safe": "visible"`,
		`"hasToken": true`,
		`"invalid_device_token": false`,
		`"profile_private": true`,
		`"setting_key": "mentions"`,
		`"public_id": 9007199254740993`,
		`"body": "password=…&private_key=…&id=42"`,
		`"body": "token=…&id=7"`,
		`"data": "token=…&user=u1"`,
		`"{\"id\":12"`,
	} {
		if !strings.Contains(rawStr, want) {
			t.Errorf("exported use_cases.json missing expected %s:\n%s", want, rawStr)
		}
	}

	var exported []spectest.ExportedUseCase
	if err := json.Unmarshal(raw, &exported); err != nil {
		t.Fatalf("Unmarshal exported JSON failed: %v", err)
	}
	steps := exported[0].Steps
	// Step 1 (after GivenHTTP at 0): POST /v1/login — shape preserves number for redacted secretPin and boolean for hasToken.
	if got := steps[1].Shapes[0]["secretPin"]; got != "number" {
		t.Errorf("when HTTP shape[secretPin] = %q, want number", got)
	}
	if got := steps[1].Shapes[0]["hasToken"]; got != "boolean" {
		t.Errorf("when HTTP shape[hasToken] = %q, want boolean", got)
	}
	// Step 2: HTTP 200 response — shape preserves number for redacted secret_id.
	if got := steps[2].Shapes[0]["data[].secret_id"]; got != "number" {
		t.Errorf("then HTTP shape[data[].secret_id] = %q, want number", got)
	}
	// Step 3: Published Kafka — shape preserves string for client_secret and discriminator for event.
	if got := steps[3].Shapes[0]["client_secret"]; got != "string" {
		t.Errorf("published Kafka shape[client_secret] = %q, want string", got)
	}
	// When Kafka — shape preserves boolean for invalid_device_token and number for secret_obj.b.
	var kafkaStep spectest.ExportedStep
	for _, st := range steps {
		if st.Kafka == "events" {
			kafkaStep = st
			break
		}
	}
	if got := kafkaStep.Shapes[0]["nested[].invalid_device_token"]; got != "boolean" {
		t.Errorf("when Kafka shape[nested[].invalid_device_token] = %q, want boolean", got)
	}
	if got := kafkaStep.Shapes[1]["secret_obj.b"]; got != "number" {
		t.Errorf("when Kafka shape[secret_obj.b] = %q, want number", got)
	}
}
