package spectest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
)

// VerifyExactJSON compares body against expected JSON with exact keys, nulls,
// array length/order, and int64-preserving json.Number fidelity.
func VerifyExactJSON(subject string, expected any, body []byte) error {
	expectedBytes := mustMarshalJSON(expected)
	expectedText := string(expectedBytes)

	if len(body) == 0 {
		return Difference(subject, expectedText, "<empty>")
	}
	if !json.Valid(body) {
		return Difference(subject, expectedText, fmt.Sprintf("invalid JSON %q", body))
	}

	want, err := decodeJSONNumber(expectedBytes)
	if err != nil {
		return fmt.Errorf("%s: decode expected: %w", subject, err)
	}
	got, err := decodeJSONNumber(body)
	if err != nil {
		return fmt.Errorf("%s: %w", subject, err)
	}
	if !reflect.DeepEqual(want, got) {
		return Difference(subject, expectedText, string(body))
	}
	return nil
}

// VerifyPartialJSON performs a left-comparison of expected against body:
// extra object keys in body are allowed, while every key/value in expected
// (including explicit null, false, 0, and empty []) must match.
func VerifyPartialJSON(subject string, expected any, body []byte) error {
	expectedBytes := mustMarshalJSON(expected)
	expectedText := string(expectedBytes)

	if len(body) == 0 {
		return Difference(subject, expectedText, "<empty>")
	}
	if !json.Valid(body) {
		return Difference(subject, expectedText, fmt.Sprintf("invalid JSON %q", body))
	}

	want, err := decodeJSONNumber(expectedBytes)
	if err != nil {
		return fmt.Errorf("%s: decode expected: %w", subject, err)
	}
	got, err := decodeJSONNumber(body)
	if err != nil {
		return fmt.Errorf("%s: %w", subject, err)
	}

	var diffs []string
	compareLeft("$", want, got, &diffs)
	if len(diffs) == 0 {
		return nil
	}
	return fmt.Errorf("%s mismatch:\n  %s", subject, strings.Join(diffs, "\n  "))
}

func compareLeft(path string, want, got any, diffs *[]string) {
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			*diffs = append(*diffs, fmt.Sprintf("%s: want object, got %s", path, formatJSONVal(got)))
			return
		}
		keys := make([]string, 0, len(w))
		for k := range w {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			childPath := path + "." + k
			gv, exists := g[k]
			if !exists {
				*diffs = append(*diffs, fmt.Sprintf("%s: missing key (want %s)", childPath, formatJSONVal(w[k])))
				continue
			}
			compareLeft(childPath, w[k], gv, diffs)
		}

	case []any:
		g, ok := got.([]any)
		if !ok {
			*diffs = append(*diffs, fmt.Sprintf("%s: want array, got %s", path, formatJSONVal(got)))
			return
		}
		if len(w) != len(g) {
			*diffs = append(*diffs, fmt.Sprintf("%s: array length want %d, got %d", path, len(w), len(g)))
			return
		}
		for i := range w {
			compareLeft(fmt.Sprintf("%s[%d]", path, i), w[i], g[i], diffs)
		}

	case nil:
		if got != nil {
			*diffs = append(*diffs, fmt.Sprintf("%s: want null, got %s", path, formatJSONVal(got)))
		}

	case bool:
		g, ok := got.(bool)
		if !ok || g != w {
			*diffs = append(*diffs, fmt.Sprintf("%s: want %t, got %s", path, w, formatJSONVal(got)))
		}

	case string:
		g, ok := got.(string)
		if !ok || g != w {
			*diffs = append(*diffs, fmt.Sprintf("%s: want %q, got %s", path, w, formatJSONVal(got)))
		}

	case json.Number:
		g, ok := got.(json.Number)
		if !ok || g != w {
			*diffs = append(*diffs, fmt.Sprintf("%s: want %s, got %s", path, w, formatJSONVal(got)))
		}

	default:
		if !reflect.DeepEqual(want, got) {
			*diffs = append(*diffs, fmt.Sprintf("%s: want %s, got %s", path, formatJSONVal(want), formatJSONVal(got)))
		}
	}
}

func decodeJSONNumber(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing data after JSON value")
	}
	return value, nil
}

func mustMarshalJSON(value any) []byte {
	raw, err := json.Marshal(value)
	if err != nil {
		panic(fmt.Errorf("marshal expected JSON: %w", err))
	}
	return raw
}

func formatJSONVal(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprint(v)
	}
	return string(raw)
}
