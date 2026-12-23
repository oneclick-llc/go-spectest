package spectest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

type publishExpectConfig struct {
	checkKey    bool
	wantKey     string
	requireKey  bool
	partialJSON bool
}

// PublishExpectOption configures PublishedJSON and PublishedPartial checks.
type PublishExpectOption func(*publishExpectConfig)

// WithKey requires the published Kafka record to have the exact key.
func WithKey(key string) PublishExpectOption {
	return func(c *publishExpectConfig) {
		c.checkKey = true
		c.wantKey = key
	}
}

// WithNonNilKey requires the published Kafka record to have a non-nil, non-empty key.
func WithNonNilKey() PublishExpectOption {
	return func(c *publishExpectConfig) {
		c.requireKey = true
	}
}

// PublishedJSON asserts that a Kafka record with exact JSON payload was published to topic.
func PublishedJSON[Env any](topic string, expected any, opts ...PublishExpectOption) Check[Env] {
	cfg := publishExpectConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}
	return publishedCheck[Env](topic, expected, cfg)
}

// PublishedPartial asserts that a Kafka record matching partial JSON was published to topic.
func PublishedPartial[Env any](topic string, expected any, opts ...PublishExpectOption) Check[Env] {
	cfg := publishExpectConfig{partialJSON: true}
	for _, opt := range opts {
		opt(&cfg)
	}
	return publishedCheck[Env](topic, expected, cfg)
}

func publishedCheck[Env any](topic string, expected any, cfg publishExpectConfig) Check[Env] {
	return Check[Env]{
		Desc: fmt.Sprintf("Kafka published to %s", topic),
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.Published == nil {
				return Difference("Kafka publications", "record on "+topic, "<unobserved>")
			}
			var matching []PublishedRecord
			for _, rec := range *res.Published {
				if rec.Topic == topic {
					matching = append(matching, rec)
				}
			}
			if len(matching) == 0 {
				return Difference("Kafka publications to "+topic, "at least 1", 0)
			}
			var firstErr error
			for _, rec := range matching {
				err := checkPublishedRecord(rec, expected, cfg)
				if err == nil {
					return nil
				}
				if firstErr == nil {
					firstErr = err
				}
			}
			return firstErr
		},
	}
}

func checkPublishedRecord(rec PublishedRecord, expected any, cfg publishExpectConfig) error {
	if cfg.checkKey {
		if rec.Key == nil {
			return Difference("Kafka key", cfg.wantKey, "<nil>")
		}
		if string(rec.Key) != cfg.wantKey {
			return Difference("Kafka key", cfg.wantKey, string(rec.Key))
		}
	}
	if cfg.requireKey && len(rec.Key) == 0 {
		return Difference("Kafka key", "<non-empty>", "<empty>")
	}
	if cfg.partialJSON {
		return VerifyPartialJSON("Kafka JSON payload", expected, rec.Payload)
	}
	return VerifyExactJSON("Kafka JSON payload", expected, rec.Payload)
}

// NoPublications asserts that no Kafka messages were published during the step.
func NoPublications[Env any]() Check[Env] {
	return Check[Env]{
		Desc: "no Kafka publications",
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.Published == nil {
				return Difference("Kafka publications", 0, "<unobserved>")
			}
			if len(*res.Published) != 0 {
				return Difference("Kafka publications", 0, len(*res.Published))
			}
			return nil
		},
	}
}

// NoPublicationsTo asserts that no Kafka messages were published to topic during the step.
func NoPublicationsTo[Env any](topic string) Check[Env] {
	return PublishedCount[Env](topic, 0)
}

// PublishedCount asserts that exactly count Kafka messages were published to topic during the step.
func PublishedCount[Env any](topic string, want int) Check[Env] {
	return Check[Env]{
		Desc: fmt.Sprintf("Kafka publications to %s == %d", topic, want),
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.Published == nil {
				return Difference("Kafka publications to "+topic, want, "<unobserved>")
			}
			count := 0
			for _, rec := range *res.Published {
				if rec.Topic == topic {
					count++
				}
			}
			if count != want {
				return Difference("Kafka publications to "+topic, want, count)
			}
			return nil
		},
	}
}

type queryExpect struct {
	key    string
	values []string
}

type httpExpectConfig struct {
	hasBody   bool
	exactBody bool
	body      any
	headers   KV
	queries   []queryExpect
	noQueries []string
	target    string
	hasCount  bool
	wantCount int
}

// HTTPExpectOption configures HTTPRequest checks.
type HTTPExpectOption func(*httpExpectConfig)

// WithBodyPartial requires the outbound HTTP request JSON body to left-match expected.
func WithBodyPartial(expected any) HTTPExpectOption {
	return func(c *httpExpectConfig) {
		c.hasBody = true
		c.exactBody = false
		c.body = expected
	}
}

// WithBodyExact requires the outbound HTTP request JSON body to match expected exactly.
func WithBodyExact(expected any) HTTPExpectOption {
	return func(c *httpExpectConfig) {
		c.hasBody = true
		c.exactBody = true
		c.body = expected
	}
}

// WithHeader requires the outbound HTTP request to carry header name with exact value.
func WithHeader(name, value string) HTTPExpectOption {
	return func(c *httpExpectConfig) {
		if c.headers == nil {
			c.headers = KV{}
		}
		c.headers[name] = value
	}
}

// WithQuery requires the outbound HTTP request query parameter key to be present with exact values in order.
func WithQuery(key string, values ...string) HTTPExpectOption {
	return func(c *httpExpectConfig) {
		c.queries = append(c.queries, queryExpect{key: key, values: slices.Clone(values)})
	}
}

// WithNoQuery requires the outbound HTTP request query parameter key to be absent.
func WithNoQuery(key string) HTTPExpectOption {
	return func(c *httpExpectConfig) {
		c.noQueries = append(c.noQueries, key)
	}
}

// WithTarget annotates the target service repository name for cross-service export stitching.
func WithTarget(service string) HTTPExpectOption {
	return func(c *httpExpectConfig) {
		c.target = service
	}
}

// WithCount requires an exact number of matching outbound HTTP requests.
func WithCount(n int) HTTPExpectOption {
	return func(c *httpExpectConfig) {
		c.hasCount = true
		c.wantCount = n
	}
}

const regexpPatternPrefix = "re:"

// Regexp wraps a regular expression for use with HTTPStub.Stub, GivenHTTP,
// HTTPRequest, and NoHTTPRequest. It panics eagerly if expr is not a valid regexp.
func Regexp(expr string) string {
	regexp.MustCompile(expr)
	return regexpPatternPrefix + expr
}

func compileHTTPPattern(pattern string) *regexp.Regexp {
	expr, isRegex := strings.CutPrefix(pattern, regexpPatternPrefix)
	if !isRegex {
		return nil
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		panic(fmt.Sprintf("spectest: invalid HTTP regexp pattern %q: %v", pattern, err))
	}
	return re
}

func exportHTTPPattern(pattern string) string {
	return strings.TrimPrefix(pattern, regexpPatternPrefix)
}

// HTTPRequest asserts that one (or WithCount) matching outbound HTTP request was made.
// Literal urlPattern strings match exact URL, exact path, or exact path+query ("*" matches all).
// Pass Regexp(expr) for regular-expression matching.
func HTTPRequest[Env any](method, urlPattern string, opts ...HTTPExpectOption) Check[Env] {
	re := compileHTTPPattern(urlPattern)
	cfg := httpExpectConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}
	var meta *httpOutCheckMeta
	if cfg.target != "" && !(cfg.hasCount && cfg.wantCount == 0) {
		bodyValid := !cfg.hasBody || isMarshalableJSON(cfg.body)
		meta = &httpOutCheckMeta{
			Target: cfg.target,
			Match: func(rec RecordedHTTPRequest) bool {
				if !bodyValid {
					return false
				}
				return matchCompiledHTTPPattern(method, urlPattern, re, rec.Method, rec.URL, rec.Path) &&
					verifyOutboundHTTP(rec, cfg) == nil
			},
		}
	}
	label := fmt.Sprintf("HTTP %s %s", strings.ToUpper(method), urlPattern)
	return Check[Env]{
		Desc:    "outbound " + label,
		httpOut: meta,
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.HTTPRequests == nil {
				return Difference("outbound HTTP requests", label, "<unobserved>")
			}
			var candidates []RecordedHTTPRequest
			for _, rec := range *res.HTTPRequests {
				if matchCompiledHTTPPattern(method, urlPattern, re, rec.Method, rec.URL, rec.Path) {
					candidates = append(candidates, rec)
				}
			}
			if len(candidates) == 0 {
				if cfg.hasCount && cfg.wantCount == 0 {
					return nil
				}
				return Difference("outbound "+label, "at least 1 request", 0)
			}
			var matched int
			var firstErr error
			for _, rec := range candidates {
				if err := verifyOutboundHTTP(rec, cfg); err != nil {
					var parseErr outboundParseError
					if errors.As(err, &parseErr) {
						return err
					}
					if firstErr == nil {
						firstErr = err
					}
					continue
				}
				matched++
			}
			if cfg.hasCount {
				if matched != cfg.wantCount {
					if firstErr != nil && matched == 0 {
						return firstErr
					}
					return Difference("outbound "+label+" count", cfg.wantCount, matched)
				}
				return nil
			}
			if matched == 0 {
				return firstErr
			}
			return nil
		},
	}
}

type outboundParseError struct {
	msg string
}

func (e outboundParseError) Error() string { return e.msg }

func verifyOutboundHTTP(rec RecordedHTTPRequest, cfg httpExpectConfig) error {
	for name, want := range cfg.headers {
		if len(rec.Header.Values(name)) == 0 {
			return Difference("outbound HTTP header "+name, want, "<unset>")
		}
		if got := rec.Header.Get(name); got != want {
			return Difference("outbound HTTP header "+name, want, got)
		}
	}
	if len(cfg.queries) > 0 || len(cfg.noQueries) > 0 {
		u, err := url.Parse(rec.URL)
		if err != nil {
			reason := sanitizeRawText(err.Error())
			var ue *url.Error
			if errors.As(err, &ue) && ue.Err != nil {
				reason = sanitizeRawText(ue.Err.Error())
			}
			return outboundParseError{msg: fmt.Sprintf("parse outbound HTTP URL %q: %s", sanitizeExportURL(rec.URL), reason)}
		}
		q, err := url.ParseQuery(u.RawQuery)
		if err != nil {
			return outboundParseError{msg: fmt.Sprintf("parse outbound HTTP query %q: %s", sanitizeRawQuery(u.RawQuery), sanitizeRawText(err.Error()))}
		}
		for _, qe := range cfg.queries {
			if !q.Has(qe.key) {
				return Difference("outbound HTTP query "+qe.key, qe.values, "<unset>")
			}
			if !slices.Equal(q[qe.key], qe.values) {
				return Difference("outbound HTTP query "+qe.key, qe.values, q[qe.key])
			}
		}
		for _, key := range cfg.noQueries {
			if q.Has(key) {
				return Difference("outbound HTTP query "+key, "<absent>", q[key])
			}
		}
	}
	if cfg.hasBody {
		if cfg.exactBody {
			return VerifyExactJSON("outbound HTTP JSON body", cfg.body, rec.Body)
		}
		return VerifyPartialJSON("outbound HTTP JSON body", cfg.body, rec.Body)
	}
	return nil
}

// NoHTTPRequest asserts that no outbound HTTP request matched method and urlPattern.
func NoHTTPRequest[Env any](method, urlPattern string) Check[Env] {
	re := compileHTTPPattern(urlPattern)
	label := fmt.Sprintf("HTTP %s %s", strings.ToUpper(method), urlPattern)
	return Check[Env]{
		Desc: "no outbound " + label,
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.HTTPRequests == nil {
				return Difference("outbound HTTP requests", "0 matching "+label, "<unobserved>")
			}
			count := 0
			for _, rec := range *res.HTTPRequests {
				if matchCompiledHTTPPattern(method, urlPattern, re, rec.Method, rec.URL, rec.Path) {
					count++
				}
			}
			if count != 0 {
				return Difference("outbound "+label, 0, count)
			}
			return nil
		},
	}
}

func isMarshalableJSON(v any) bool {
	_, err := json.Marshal(v)
	return err == nil
}

func matchCompiledHTTPPattern(wantMethod, pattern string, re *regexp.Regexp, gotMethod, gotURL, gotPath string) bool {
	if wantMethod != "" && wantMethod != "*" && !strings.EqualFold(wantMethod, gotMethod) {
		return false
	}
	if pattern == "" || pattern == "*" {
		return true
	}
	if re != nil {
		return re.MatchString(gotURL) || re.MatchString(gotPath)
	}
	if gotURL == pattern || gotPath == pattern {
		return true
	}
	if u, err := url.Parse(gotURL); err == nil && u.RequestURI() == pattern {
		return true
	}
	return false
}
