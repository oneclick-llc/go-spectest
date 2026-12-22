package spectest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
)

// HTTPStubResponse configures a stubbed outbound HTTP response.
type HTTPStubResponse struct {
	Status  int
	Headers KV
	Body    any
	Timeout bool
	Err     error
	To      string
}

type httpStubEntry struct {
	method     string
	urlPattern string
	re         *regexp.Regexp
	responses  []HTTPStubResponse
	calls      int
}

// HTTPStub implements http.RoundTripper to intercept, stub, and record outbound HTTP calls.
type HTTPStub struct {
	mu       sync.Mutex
	stubs    []*httpStubEntry
	requests []RecordedHTTPRequest
}

// NewHTTPStub returns an initialized HTTPStub transport.
func NewHTTPStub() *HTTPStub {
	return &HTTPStub{requests: []RecordedHTTPRequest{}}
}

// Stub registers a response for outbound requests matching method and urlPattern.
// Literal urlPattern strings match exact URL, exact path, or exact path+query ("*" matches all).
// Pass Regexp(expr) for regular-expression matching.
// Calling Stub multiple times for the same (method, urlPattern) queues sequential
// responses, with the last response remaining reusable for subsequent calls.
func (h *HTTPStub) Stub(method, urlPattern string, resp HTTPStubResponse) {
	re := compileHTTPPattern(urlPattern)
	h.mu.Lock()
	defer h.mu.Unlock()
	upper := strings.ToUpper(method)
	for _, entry := range h.stubs {
		if entry.method == upper && entry.urlPattern == urlPattern {
			entry.responses = append(entry.responses, resp)
			return
		}
	}
	h.stubs = append(h.stubs, &httpStubEntry{
		method:     upper,
		urlPattern: urlPattern,
		re:         re,
		responses:  []HTTPStubResponse{resp},
	})
}

// RoundTrip implements http.RoundTripper.
func (h *HTTPStub) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	var bodyBytes []byte
	if req.Body != nil {
		var err error
		bodyBytes, err = io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("spectest: read outbound HTTP body: %w", err)
		}
		if err := req.Context().Err(); err != nil {
			return nil, err
		}
	}

	reqURL := req.URL.String()
	reqPath := req.URL.Path

	h.mu.Lock()
	var matched *httpStubEntry
	for _, entry := range h.stubs {
		if matchCompiledHTTPPattern(entry.method, entry.urlPattern, entry.re, req.Method, reqURL, reqPath) {
			matched = entry
			break
		}
	}
	var resp HTTPStubResponse
	if matched != nil {
		idx := matched.calls
		if idx >= len(matched.responses) {
			idx = len(matched.responses) - 1
		}
		matched.calls++
		resp = matched.responses[idx]
	}
	h.requests = append(h.requests, RecordedHTTPRequest{
		Method: req.Method,
		URL:    reqURL,
		Path:   reqPath,
		Header: req.Header.Clone(),
		Body:   bodyBytes,
		To:     resp.To,
	})
	h.mu.Unlock()

	if matched == nil {
		return nil, fmt.Errorf("spectest: unexpected HTTP request %s %s", req.Method, reqURL)
	}
	if resp.Timeout {
		return nil, context.DeadlineExceeded
	}
	if resp.Err != nil {
		return nil, resp.Err
	}

	status := resp.Status
	if status == 0 {
		status = http.StatusOK
	}
	hdr := make(http.Header, len(resp.Headers)+1)
	for k, v := range resp.Headers {
		hdr.Set(k, v)
	}
	var respBytes []byte
	switch b := resp.Body.(type) {
	case nil:
	case string:
		respBytes = []byte(b)
	case []byte:
		respBytes = b
	default:
		var err error
		respBytes, err = json.Marshal(b)
		if err != nil {
			return nil, fmt.Errorf("spectest: marshal stub HTTP response: %w", err)
		}
		if hdr.Get("Content-Type") == "" {
			hdr.Set("Content-Type", "application/json")
		}
	}

	return &http.Response{
		StatusCode:    status,
		Status:        fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        hdr,
		Body:          io.NopCloser(bytes.NewReader(respBytes)),
		ContentLength: int64(len(respBytes)),
		Request:       req,
	}, nil
}

// Requests returns a deep-cloned non-nil slice of all recorded outbound HTTP requests since ResetRequests.
func (h *HTTPStub) Requests() []RecordedHTTPRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]RecordedHTTPRequest, len(h.requests))
	for i, rec := range h.requests {
		out[i] = RecordedHTTPRequest{
			Method: rec.Method,
			URL:    rec.URL,
			Path:   rec.Path,
			Header: rec.Header.Clone(),
			Body:   bytes.Clone(rec.Body),
			To:     rec.To,
		}
	}
	return out
}

// ResetRequests clears recorded outbound HTTP requests while keeping registered stubs.
func (h *HTTPStub) ResetRequests() {
	h.mu.Lock()
	h.requests = []RecordedHTTPRequest{}
	h.mu.Unlock()
}

// GivenHTTP creates a Setup fixture that registers an outbound HTTP stub and records
// stitch-use-cases compatible export metadata (http_out, to, http_response, shapes).
func GivenHTTP[Env any](stubOf func(*Env) *HTTPStub, desc, method, urlPattern string, resp HTTPStubResponse) Setup[Env] {
	requireDescription("HTTP stub description", desc)
	compileHTTPPattern(urlPattern)
	upper := strings.ToUpper(method)
	text := desc
	if resp.To != "" {
		text = fmt.Sprintf("%s (`%s`)", desc, resp.To)
	}
	exportedPattern := exportHTTPPattern(urlPattern)
	if !strings.HasPrefix(urlPattern, regexpPatternPrefix) {
		exportedPattern = sanitizeExportURL(exportedPattern)
	}
	exp := &ExportedStep{
		Kind:    "given",
		Text:    text,
		HTTPOut: fmt.Sprintf("%s %s", upper, exportedPattern),
	}
	if !resp.Timeout && resp.Err == nil {
		if resp.Body != nil {
			var shapeInput any
			switch b := resp.Body.(type) {
			case string:
				if parsed, ok := decodeExportJSONBytes([]byte(b)); ok {
					shapeInput = parsed
				}
			case []byte:
				if parsed, ok := decodeExportJSONBytes(b); ok {
					shapeInput = parsed
				}
			default:
				shapeInput = resp.Body
			}
			if shapeInput != nil {
				if shape := ComputeShape(shapeInput); len(shape) > 0 {
					exp.Shapes = []map[string]string{shape}
				}
			}
		}
		if resp.To != "" {
			status := resp.Status
			if status == 0 {
				status = http.StatusOK
			}
			exp.To = resp.To
			exp.HTTPResponse = &status
		}
	} else if resp.To != "" {
		exp.To = resp.To
	}

	return Setup[Env]{
		Desc:   text,
		Export: exp,
		Fn: func(_ context.Context, env *Env) error {
			if stubOf == nil {
				return errors.New("GivenHTTP: stubOf callback is nil")
			}
			stub := stubOf(env)
			if stub == nil {
				return errors.New("GivenHTTP: HTTPStub on env is nil")
			}
			stub.Stub(upper, urlPattern, resp)
			return nil
		},
	}
}
