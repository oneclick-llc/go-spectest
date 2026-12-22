package pgtest

import (
	"strings"
	"testing"
)

func TestBuildSchemaNameNormalizationAndLimits(t *testing.T) {
	// Uppercase prefix is normalized to lowercase.
	name, err := buildSchemaName("MyService_1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.HasPrefix(name, "myservice_1_") {
		t.Fatalf("expected lowercase prefix, got %q", name)
	}
	if len(name) > maxPGIdentifierBytes {
		t.Fatalf("schema name exceeded %d bytes: len=%d (%q)", maxPGIdentifierBytes, len(name), name)
	}

	// Default empty prefix works.
	defName, err := buildSchemaName("")
	if err != nil || !strings.HasPrefix(defName, "spectest_") {
		t.Fatalf("unexpected default schema name: %q err=%v", defName, err)
	}

	// Reject commas, spaces, quotes, hyphens, and over-long prefixes (>36 bytes).
	for _, bad := range []string{
		"bad,public",
		"has space",
		`has"quote`,
		"has-hyphen",
		"has.dot",
		" ",
		strings.Repeat("a", 37),
	} {
		if _, err := buildSchemaName(bad); err == nil {
			t.Errorf("expected error for invalid prefix %q", bad)
		}
	}

	// Exact 36-byte prefix fits within 63 bytes (36 + 1 + 26 = 63).
	maxName, err := buildSchemaName(strings.Repeat("a", 36))
	if err != nil || len(maxName) != maxPGIdentifierBytes {
		t.Fatalf("expected exact 63-byte name, got len=%d err=%v", len(maxName), err)
	}
}
