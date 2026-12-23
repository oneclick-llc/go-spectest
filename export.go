package spectest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// ExportedUseCase is the JSON record format consumed by cross-service contract stitchers.
type ExportedUseCase struct {
	File   string         `json:"file"`
	Group  string         `json:"group"`
	Title  string         `json:"title"`
	Status string         `json:"status"`
	Steps  []ExportedStep `json:"steps"`
}

// ExportedStep represents one Given, When, or Then step in a use-case JSON export.
type ExportedStep struct {
	Kind         string              `json:"kind"`
	Text         string              `json:"text"`
	Data         any                 `json:"data"`
	Kafka        string              `json:"kafka,omitempty"`
	Contract     *bool               `json:"contract,omitempty"`
	From         string              `json:"from,omitempty"`
	To           string              `json:"to,omitempty"`
	HTTP         string              `json:"http,omitempty"`
	HTTPOut      string              `json:"http_out,omitempty"`
	HTTPResponse *int                `json:"http_response,omitempty"`
	Shapes       []map[string]string `json:"shapes,omitempty"`
}

// WriteUseCasesJSON writes the use-case export JSON to path.
// Infrastructure outcomes are excluded unless includeInfrastructure is true.
func WriteUseCasesJSON[Env any](path string, outcomes []ScenarioOutcome[Env], includeInfrastructure bool) error {
	exported := BuildUseCasesExport(outcomes, includeInfrastructure)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(exported); err != nil {
		return fmt.Errorf("marshal use cases: %w", err)
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create export directory: %w", err)
		}
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	return nil
}

// BuildUseCasesExport converts scenario outcomes into ExportedUseCase entries.
// Infrastructure outcomes are excluded unless includeInfrastructure is true.
func BuildUseCasesExport[Env any](outcomes []ScenarioOutcome[Env], includeInfrastructure bool) []ExportedUseCase {
	out := make([]ExportedUseCase, 0, len(outcomes))
	for _, oc := range outcomes {
		if oc.Infrastructure && !includeInfrastructure {
			continue
		}
		status := "passed"
		if len(oc.Failures) > 0 {
			status = "failed"
		}
		file := oc.File
		if file == "" {
			file = "./specs"
		}
		out = append(out, ExportedUseCase{
			File:   file,
			Group:  oc.Feature,
			Title:  oc.Scenario.Name,
			Status: status,
			Steps:  buildExportSteps(oc.Scenario, oc.Results),
		})
	}
	return out
}

func buildExportSteps[Env any](sc Spec[Env], results []StepResult) []ExportedStep {
	var steps []ExportedStep

	for _, setup := range sc.Setups {
		if setup.Export != nil {
			steps = append(steps, *setup.Export)
		} else {
			steps = append(steps, ExportedStep{Kind: "given", Text: setup.Desc})
		}
	}

	for i, st := range sc.Steps {
		var res StepResult
		if i < len(results) {
			res = results[i]
		}
		switch st.Request.Kind {
		case RequestHTTP:
			steps = append(steps, buildWhenHTTPStep(st.Request))
			steps = append(steps, buildThenHTTPStep(st.Meaning, res))
		case RequestKafka:
			steps = append(steps, buildWhenKafkaStep(st.Request))
			steps = append(steps, ExportedStep{Kind: "then", Text: st.Meaning})
		case RequestRun:
			steps = append(steps, ExportedStep{Kind: "when", Text: st.Request.Summary()})
			steps = append(steps, ExportedStep{Kind: "then", Text: st.Meaning})
		}

		steps = append(steps, buildPublishedSteps(res)...)
		steps = append(steps, buildOutboundHTTPSteps(st.Checks, res)...)
	}
	return steps
}

func buildPublishedSteps(res StepResult) []ExportedStep {
	if res.Published == nil || len(*res.Published) == 0 {
		return nil
	}
	out := make([]ExportedStep, 0, len(*res.Published))
	for _, rec := range *res.Published {
		payload, ok := decodeExportJSONBytes(rec.Payload)
		var data any
		shape := map[string]string{}
		if ok {
			data = SanitizeValue(payload)
			shape = ComputeShape(payload)
		}
		out = append(out, ExportedStep{
			Kind:   "then",
			Text:   fmt.Sprintf("Kafka `%s`", rec.Topic),
			Kafka:  rec.Topic,
			Data:   []any{data},
			Shapes: []map[string]string{shape},
		})
	}
	return out
}

func buildOutboundHTTPSteps[Env any](checks []Check[Env], res StepResult) []ExportedStep {
	if res.HTTPRequests == nil || len(*res.HTTPRequests) == 0 {
		return nil
	}
	var out []ExportedStep
	for _, rec := range *res.HTTPRequests {
		target := rec.To
		if target == "" {
			for _, chk := range checks {
				if chk.httpOut != nil && chk.httpOut.Match(rec) {
					target = chk.httpOut.Target
					break
				}
			}
		}
		if target == "" {
			continue
		}
		endpoint := strings.ToUpper(rec.Method) + " " + rec.Path
		if rec.Path == "" {
			endpoint = strings.ToUpper(rec.Method) + " " + sanitizeExportURL(rec.URL)
		}
		step := ExportedStep{
			Kind:    "then",
			Text:    fmt.Sprintf("HTTP `%s` to `%s`", endpoint, target),
			HTTPOut: endpoint,
			To:      target,
		}
		if len(rec.Body) > 0 {
			body := decodeExportPayload(rec.Body)
			if isFormContentTypeHeader(rec.Header) {
				if s, ok := body.(string); ok {
					step.Data = sanitizeRawQuery(s)
				} else {
					step.Data = SanitizeValue(body)
				}
			} else {
				step.Data = SanitizeValue(body)
			}
			if shape := ComputeShape(body); len(shape) > 0 {
				step.Shapes = []map[string]string{shape}
			}
		} else if u, err := url.Parse(rec.URL); err == nil && len(u.Query()) > 0 {
			params := queryParamsMap(u.Query())
			step.Data = params
			if shape := ComputeShape(params); len(shape) > 0 {
				step.Shapes = []map[string]string{shape}
			}
		}
		out = append(out, step)
	}
	return out
}

func buildWhenHTTPStep[Env any](req Request[Env]) ExportedStep {
	method := strings.ToUpper(req.Method)
	path := sanitizeExportURL(req.URI)
	params := make(map[string]any)
	var rawQuery string

	if u, err := url.Parse(req.URI); err == nil {
		if u.Path != "" {
			path = u.Path
		}
		parsed, qerr := url.ParseQuery(u.RawQuery)
		params = queryParamsMap(parsed)
		if qerr != nil && u.RawQuery != "" {
			rawQuery = sanitizeRawQuery(u.RawQuery)
		}
	}
	data := make(map[string]any)
	if len(params) > 0 {
		data["params"] = params
	}
	if rawQuery != "" {
		data["raw_query"] = rawQuery
	}
	if len(req.Headers) > 0 {
		data["headers"] = SanitizeHeaders(req.Headers)
	}
	var rawBody any
	if req.Body != "" {
		rawBody = decodeExportString(req.Body)
		if isFormContentType(req.Headers) {
			if s, ok := rawBody.(string); ok {
				data["body"] = sanitizeRawQuery(s)
			} else {
				data["body"] = SanitizeValue(rawBody)
			}
		} else {
			data["body"] = SanitizeValue(rawBody)
		}
	}

	endpoint := method + " " + path
	step := ExportedStep{
		Kind: "when",
		Text: fmt.Sprintf("HTTP `%s`", endpoint),
		Data: data,
		HTTP: endpoint,
	}
	if len(data) == 0 {
		step.Data = nil
	}
	var shaped any = params
	switch body := rawBody.(type) {
	case map[string]any, []any:
		shaped = body
	}
	if shape := ComputeShape(shaped); len(shape) > 0 {
		step.Shapes = []map[string]string{shape}
	}
	return step
}

func buildThenHTTPStep(meaning string, res StepResult) ExportedStep {
	step := ExportedStep{Kind: "then", Text: meaning}
	if res.StatusCode == 0 {
		return step
	}
	status := res.StatusCode
	step.HTTPResponse = &status
	step.Text = fmt.Sprintf("HTTP %d — %s", status, meaning)
	if len(res.Body) > 0 {
		if val, err := decodeJSONNumber(res.Body); err == nil {
			step.Data = SanitizeValue(val)
			if shape := ComputeShape(val); len(shape) > 0 {
				step.Shapes = []map[string]string{shape}
			}
		}
	}
	return step
}

func buildWhenKafkaStep[Env any](req Request[Env]) ExportedStep {
	inContract := !req.OffContract
	payloads := make([]any, 0, len(req.Messages))
	shapes := make([]map[string]string, 0, len(req.Messages))

	for _, msg := range req.Messages {
		var payload any
		hasExportData := true
		switch raw := msg.Payload.(type) {
		case nil:
			payload = nil
		case string:
			payload, hasExportData = decodeExportJSONBytes([]byte(raw))
		case []byte:
			payload, hasExportData = decodeExportJSONBytes(raw)
		default:
			payload = raw
		}
		if !hasExportData {
			shapes = append(shapes, map[string]string{})
			payloads = append(payloads, nil)
			continue
		}
		shapes = append(shapes, ComputeShape(payload))
		payloads = append(payloads, SanitizeValue(payload))
	}

	text := fmt.Sprintf("Kafka `%s`", req.Topic)
	if req.From != "" {
		text += fmt.Sprintf(" from `%s`", req.From)
	}
	if !inContract {
		text += " (off-contract)"
	}

	return ExportedStep{
		Kind:     "when",
		Text:     text,
		Data:     payloads,
		Kafka:    req.Topic,
		Contract: &inContract,
		From:     req.From,
		Shapes:   shapes,
	}
}

func decodeExportPayload(raw []byte) any {
	if raw == nil {
		return nil
	}
	if len(raw) == 0 {
		return ""
	}
	if json.Valid(raw) {
		if val, err := decodeJSONNumber(raw); err == nil {
			return val
		}
	}
	return string(raw)
}

func decodeExportString(raw string) any {
	if json.Valid([]byte(raw)) {
		if val, err := decodeJSONNumber([]byte(raw)); err == nil {
			return val
		}
	}
	return raw
}

func decodeExportJSONBytes(raw []byte) (any, bool) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, false
	}
	if !json.Valid(raw) {
		return nil, false
	}
	val, err := decodeJSONNumber(raw)
	if err != nil {
		return nil, false
	}
	return val, true
}

func queryParamsMap(values url.Values) map[string]any {
	params := make(map[string]any, len(values))
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		vals := values[k]
		baseKey, isArrayParam := strings.CutSuffix(k, "[]")
		if isArrayParam && baseKey == "" {
			isArrayParam = false
		}
		outKey := k
		if isArrayParam {
			outKey = baseKey
		}
		sensitive := isSensitiveQueryKey(outKey) || isSensitiveQueryKey(k)
		var outVals []string
		if sensitive {
			outVals = make([]string, len(vals))
			for i := range outVals {
				outVals[i] = redactedExportMarker
			}
		} else {
			outVals = make([]string, len(vals))
			for i, v := range vals {
				outVals[i] = sanitizeRawText(v)
			}
		}
		if existing, exists := params[outKey]; exists {
			switch prev := existing.(type) {
			case []string:
				params[outKey] = append(prev, outVals...)
			case string:
				params[outKey] = append([]string{prev}, outVals...)
			}
			continue
		}
		if isArrayParam || len(outVals) > 1 {
			params[outKey] = outVals
		} else if len(outVals) == 1 {
			params[outKey] = outVals[0]
		}
	}
	return params
}

func isFormContentType(headers KV) bool {
	for k, v := range headers {
		if strings.EqualFold(k, "Content-Type") {
			return hasFormMediaType(v)
		}
	}
	return false
}

func isFormContentTypeHeader(headers http.Header) bool {
	for k, vals := range headers {
		if strings.EqualFold(k, "Content-Type") {
			for _, v := range vals {
				if hasFormMediaType(v) {
					return true
				}
			}
		}
	}
	return false
}

func hasFormMediaType(contentType string) bool {
	mediaType, _, _ := strings.Cut(contentType, ";")
	return strings.EqualFold(strings.TrimSpace(mediaType), "application/x-www-form-urlencoded")
}
