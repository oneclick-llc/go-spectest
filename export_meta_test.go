package spectest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/oneclick-llc/go-spectest"
)

func TestUseCasesMetaPath(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{filepath.Join("docs", "use_cases.json"), filepath.Join("docs", "use_cases_meta.json")},
		{"use_cases.json", "use_cases_meta.json"},
		{filepath.Join("tmp", "service.json"), filepath.Join("tmp", "service.meta.json")},
		{filepath.Join("tmp", "service"), filepath.Join("tmp", "service.meta.json")},
	}
	for _, tc := range cases {
		if got := spectest.UseCasesMetaPath(tc.in); got != tc.want {
			t.Errorf("UseCasesMetaPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestWriteUseCasesMeta(t *testing.T) {
	t.Run("empty replaces creates no file", func(t *testing.T) {
		dir := t.TempDir()
		exportPath := filepath.Join(dir, "docs", "use_cases.json")
		if err := spectest.WriteUseCasesMeta(exportPath, []string{"", "   "}); err != nil {
			t.Fatalf("WriteUseCasesMeta empty failed: %v", err)
		}
		if _, err := os.Stat(spectest.UseCasesMetaPath(exportPath)); !os.IsNotExist(err) {
			t.Fatalf("expected no meta file when replaces is empty, stat err = %v", err)
		}
	})

	t.Run("normalizes sorts and deduplicates replaces", func(t *testing.T) {
		dir := t.TempDir()
		exportPath := filepath.Join(dir, "docs", "use_cases.json")
		if err := spectest.WriteUseCasesMeta(exportPath, []string{" legacy_b ", "legacy_a", "legacy_b", ""}); err != nil {
			t.Fatalf("WriteUseCasesMeta failed: %v", err)
		}
		metaPath := filepath.Join(dir, "docs", "use_cases_meta.json")
		raw, err := os.ReadFile(metaPath)
		if err != nil {
			t.Fatalf("ReadFile(%s) failed: %v", metaPath, err)
		}
		want := "{\n  \"replaces\": [\n    \"legacy_a\",\n    \"legacy_b\"\n  ]\n}\n"
		if string(raw) != want {
			t.Fatalf("meta file =\n%s\nwant:\n%s", string(raw), want)
		}
	})
}

func TestRunMainExportsCompanionMetaWhenReplacesConfigured(t *testing.T) {
	dir := t.TempDir()
	behaviorPath := filepath.Join(dir, "behavior.md")
	if err := os.WriteFile(behaviorPath, []byte("## ORD-1. Orders\nORD-1.1. Returns 200.\n"), 0o644); err != nil {
		t.Fatalf("write behavior.md: %v", err)
	}

	var specs spectest.Specs[testEnv]
	specs.Add("returns ok", func(b *spectest.B[testEnv]) {
		b.When(spectest.Get[testEnv]("/ok")).Then("ok").Covers("ORD-1.1").Expect(spectest.Status[testEnv](http.StatusOK))
	})

	cfg := spectest.Config[testEnv]{
		BehaviorPath: behaviorPath,
		Replaces:     []string{"legacy_orders_api"},
		Features: []spectest.Feature[testEnv]{{
			Name:  "Orders",
			File:  "./specs/orders.go",
			Specs: specs,
		}},
		NewEnv: func(context.Context) (*testEnv, func() error, error) { return &testEnv{}, nil, nil },
		HTTPHandler: func(*testEnv) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		},
	}

	exportPath := filepath.Join(dir, "docs", "use_cases.json")
	var stdout, stderr bytes.Buffer
	code := spectest.RunMain(cfg, []string{"-export-use-cases", exportPath, "-no-color"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("RunMain exit=%d\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}

	raw, err := os.ReadFile(filepath.Join(dir, "docs", "use_cases_meta.json"))
	if err != nil {
		t.Fatalf("expected companion use_cases_meta.json: %v", err)
	}
	var meta spectest.UseCasesMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatalf("unmarshal use_cases_meta.json: %v", err)
	}
	if len(meta.Replaces) != 1 || meta.Replaces[0] != "legacy_orders_api" {
		t.Fatalf("meta.Replaces = %#v, want [legacy_orders_api]", meta.Replaces)
	}
}
