package spectest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// UseCasesMeta is the optional companion metadata record consumed by
// cross-service contract stitchers to retire superseded service names.
type UseCasesMeta struct {
	Replaces []string `json:"replaces,omitempty"`
}

// UseCasesMetaPath returns the companion metadata path for an exported
// use-cases JSON file: use_cases_meta.json next to use_cases.json, or
// <stem>.meta.json for other filenames.
func UseCasesMetaPath(exportPath string) string {
	if filepath.Base(exportPath) == "use_cases.json" {
		return filepath.Join(filepath.Dir(exportPath), "use_cases_meta.json")
	}
	if strings.HasSuffix(exportPath, ".json") {
		return strings.TrimSuffix(exportPath, ".json") + ".meta.json"
	}
	return exportPath + ".meta.json"
}

// NormalizeReplaces trims, deduplicates, and sorts superseded service names.
func NormalizeReplaces(replaces []string) []string {
	if len(replaces) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(replaces))
	out := make([]string, 0, len(replaces))
	for _, name := range replaces {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	if len(out) == 0 {
		return nil
	}
	slices.Sort(out)
	return out
}

// WriteUseCasesMeta writes the companion metadata file for exportPath when
// replaces contains at least one non-empty service name. When replaces has no
// non-empty entries, it leaves the filesystem untouched and returns nil.
func WriteUseCasesMeta(exportPath string, replaces []string) error {
	normalized := NormalizeReplaces(replaces)
	if len(normalized) == 0 {
		return nil
	}
	metaPath := UseCasesMetaPath(exportPath)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(UseCasesMeta{Replaces: normalized}); err != nil {
		return fmt.Errorf("marshal use cases meta: %w", err)
	}
	if dir := filepath.Dir(metaPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create export directory: %w", err)
		}
	}
	if err := os.WriteFile(metaPath, buf.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", metaPath, err)
	}
	return nil
}
