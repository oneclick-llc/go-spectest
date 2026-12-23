package spectest

import (
	"bytes"
	"encoding/json"
	"net/url"
	"regexp"
	"strings"
)

const redactedExportMarker = "…"

var sensitiveKeySubstrings = []string{
	"session",
	"authorization",
	"token",
	"cookie",
	"secret",
	"apikey",
	"password",
	"privatekey",
}

var (
	headerNormalizer = strings.NewReplacer("-", "", "_", "")
	// Matches JSON-like `"key": <quoted-or-truncated-string|number|flat-array>` fragments
	// inside malformed strings so secrets cannot bypass JSON sanitization.
	rawJSONKeyValueRE = regexp.MustCompile(`"((?:\\.|[^"\\])+)"(\s*:\s*)(?:"(?:\\.|[^"\\])*(?:"|$)|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|\[[^\[\]{}]*(?:\]|$))`)
)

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
			return "string=" + sanitizeRawText(x)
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
	return containsSensitiveSubstring(name, sensitiveKeySubstrings)
}

func isSensitiveField(name string) bool {
	return containsSensitiveSubstring(name, sensitiveKeySubstrings)
}

// SanitizeValue returns a copy of v with values under sensitive key names
// (session, authorization, token, cookie, secret, api_key, password, private_key)
// redacted recursively. Structured Go values (structs, typed maps/slices) are
// normalized via JSON so json struct tags are inspected consistently while
// preserving integer precision via json.Number. Raw strings (including malformed
// JSON or embedded JSON/form fragments) are scrubbed for sensitive key/value pairs.
func SanitizeValue(v any) any {
	if v == nil {
		return nil
	}
	switch x := v.(type) {
	case string:
		return sanitizeRawText(x)
	case bool, json.Number,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return v
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return v
	}
	normalized, err := decodeJSONNumber(raw)
	if err != nil {
		return v
	}
	return sanitizeNormalized(normalized)
}

func sanitizeNormalized(v any) any {
	switch x := v.(type) {
	case string:
		return sanitizeRawText(x)
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			if isSensitiveField(k) {
				out[k] = redactAllValues(val)
				continue
			}
			out[k] = sanitizeNormalized(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = sanitizeNormalized(item)
		}
		return out
	default:
		return v
	}
}

func redactAllValues(v any) any {
	switch x := v.(type) {
	case nil, bool:
		return x
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = redactAllValues(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = redactAllValues(val)
		}
		return out
	default:
		return redactedExportMarker
	}
}

func isSensitiveQueryKey(rawKey string) bool {
	if containsSensitiveSubstring(rawKey, sensitiveKeySubstrings) {
		return true
	}
	if unescaped, err := url.QueryUnescape(rawKey); err == nil && unescaped != rawKey {
		return containsSensitiveSubstring(unescaped, sensitiveKeySubstrings)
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

// sanitizeRawText scrubs sensitive JSON key/value fragments (including embedded
// valid JSON strings and truncated malformed JSON) and query/form key=value pairs
// without altering unrelated synthetic inputs such as truncated IDs or form params.
func sanitizeRawText(raw string) string {
	if raw == "" {
		return ""
	}
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[") {
		if (containsSensitiveSubstring(trimmed, sensitiveKeySubstrings) || strings.Contains(trimmed, `\u`)) && json.Valid([]byte(trimmed)) {
			if parsed, err := decodeJSONNumber([]byte(trimmed)); err == nil {
				if b, err := json.Marshal(sanitizeNormalized(parsed)); err == nil {
					return string(b)
				}
			}
		}
		return rawJSONKeyValueRE.ReplaceAllStringFunc(raw, redactRawJSONMatch)
	}
	out := raw
	if strings.Contains(out, `"`) && strings.Contains(out, `:`) {
		out = rawJSONKeyValueRE.ReplaceAllStringFunc(out, redactRawJSONMatch)
	}
	if strings.Contains(out, "=") {
		out = sanitizeRawQuery(out)
	}
	return out
}

func redactRawJSONMatch(match string) string {
	parts := rawJSONKeyValueRE.FindStringSubmatch(match)
	if len(parts) < 3 {
		return match
	}
	key := parts[1]
	if unquoted, err := strconvUnquoteJSONKey(key); err == nil {
		key = unquoted
	}
	if !isSensitiveField(key) {
		return match
	}
	return `"` + parts[1] + `"` + parts[2] + `"` + redactedExportMarker + `"`
}

func strconvUnquoteJSONKey(escaped string) (string, error) {
	var s string
	err := json.Unmarshal([]byte(`"`+escaped+`"`), &s)
	return s, err
}

// sanitizeExportURL redacts sensitive query parameters and userinfo passwords
// from a URL or literal path+query string before writing it into exported steps.
func sanitizeExportURL(raw string) string {
	if raw == "" {
		return ""
	}
	beforeFrag, frag, hasFrag := strings.Cut(raw, "#")
	base, query, hasQuery := strings.Cut(beforeFrag, "?")
	if u, err := url.Parse(base); err == nil && u.User != nil {
		if _, hasPass := u.User.Password(); hasPass {
			u.User = url.UserPassword(u.User.Username(), redactedExportMarker)
			base = u.String()
		}
	}
	var b strings.Builder
	b.WriteString(base)
	if hasQuery {
		b.WriteByte('?')
		b.WriteString(sanitizeRawQuery(query))
	}
	if hasFrag {
		b.WriteByte('#')
		b.WriteString(sanitizeRawText(frag))
	}
	return b.String()
}
