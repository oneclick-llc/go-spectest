package spectest

import (
	"bytes"
	"encoding/json"
	"net/url"
	"strings"
)

const redactedExportMarker = "…"

var sensitiveHeaderSubstrings = []string{
	"session",
	"authorization",
	"token",
	"cookie",
	"secret",
	"apikey",
}

var sensitiveQuerySubstrings = []string{
	"session",
	"authorization",
	"token",
	"cookie",
	"secret",
	"apikey",
	"password",
}

var headerNormalizer = strings.NewReplacer("-", "", "_", "")

// ComputeShape flattens a JSON-compatible value into field-path -> JSON type pairs:
//   - nested objects use dot paths ("locale.en.message": "string")
//   - arrays of objects use "[]" ("items[].id": "string")
//   - top-level string field "event" encodes its discriminator value ("string=<v>")
//   - nil or raw string payloads return an empty map {}.
func ComputeShape(value any) map[string]string {
	types := make(map[string]string)
	if value == nil {
		return types
	}
	if _, isStr := value.(string); isStr {
		return types
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return types
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var normalized any
	if err := dec.Decode(&normalized); err != nil {
		return types
	}
	walkShape(normalized, "", types)
	return types
}

func walkShape(v any, prefix string, types map[string]string) {
	switch x := v.(type) {
	case map[string]any:
		for name, item := range x {
			path := name
			if prefix != "" {
				path = prefix + "." + name
			}
			isDiscriminator := prefix == "" && name == "event"
			types[path] = shapeTypeOf(item, isDiscriminator)
			walkShape(item, path, types)
		}
	case []any:
		for _, item := range x {
			if _, isObj := item.(map[string]any); isObj {
				walkShape(item, prefix+"[]", types)
			}
		}
	}
}

func shapeTypeOf(v any, discriminator bool) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		if discriminator {
			return "string=" + x
		}
		return "string"
	case float64, json.Number:
		return "number"
	case bool:
		return "boolean"
	case []any:
		return "array"
	default:
		return "object"
	}
}

// SanitizeHeaders returns a copy of headers with sensitive credential/token values redacted.
func SanitizeHeaders(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return nil
	}
	out := make(map[string]string, len(headers))
	for k, v := range headers {
		if isSensitiveHeader(k) {
			out[k] = redactedExportMarker
		} else {
			out[k] = v
		}
	}
	return out
}

func isSensitiveHeader(name string) bool {
	return containsSensitiveSubstring(name, sensitiveHeaderSubstrings)
}

func isSensitiveQueryKey(rawKey string) bool {
	if containsSensitiveSubstring(rawKey, sensitiveQuerySubstrings) {
		return true
	}
	if unescaped, err := url.QueryUnescape(rawKey); err == nil && unescaped != rawKey {
		return containsSensitiveSubstring(unescaped, sensitiveQuerySubstrings)
	}
	return false
}

func containsSensitiveSubstring(name string, substrings []string) bool {
	normalized := headerNormalizer.Replace(strings.ToLower(name))
	for _, sub := range substrings {
		if strings.Contains(normalized, sub) {
			return true
		}
	}
	return false
}

// sanitizeRawQuery redacts values of sensitive query parameters while preserving
// non-sensitive malformed segments verbatim for export diagnostics.
func sanitizeRawQuery(raw string) string {
	if raw == "" {
		return ""
	}
	parts := strings.Split(raw, "&")
	for i, part := range parts {
		parts[i] = sanitizeRawQuerySegment(part)
	}
	return strings.Join(parts, "&")
}

func sanitizeRawQuerySegment(seg string) string {
	if !strings.Contains(seg, ";") {
		sanitized, _ := sanitizeRawQueryPair(seg)
		return sanitized
	}
	sub := strings.Split(seg, ";")
	redactedPrev := false
	for i, part := range sub {
		if !strings.Contains(part, "=") {
			if redactedPrev && part != "" {
				sub[i] = redactedExportMarker
			}
			continue
		}
		sub[i], redactedPrev = sanitizeRawQueryPair(part)
	}
	return strings.Join(sub, ";")
}

func sanitizeRawQueryPair(pair string) (string, bool) {
	k, _, hasEq := strings.Cut(pair, "=")
	if !hasEq {
		return pair, false
	}
	if isSensitiveQueryKey(k) {
		return k + "=" + redactedExportMarker, true
	}
	return pair, false
}
