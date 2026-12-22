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
