package spectest_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/oneclick-llc/go-spectest"
)

type testEnv struct{}

func TestRequirementIDAndCoversValidation(t *testing.T) {
	if _, err := spectest.ParseRequirementID("AUTH-1.2.3"); err != nil {
		t.Fatalf("expected valid ID, got %v", err)
	}
	for _, bad := range []string{"", "auth-1", "AUTH-", "AUTH-1.", "1-2", "AUTH-1..2"} {
		if _, err := spectest.ParseRequirementID(bad); err == nil {
			t.Errorf("expected invalid requirement ID error for %q", bad)
		}
	}

	expectPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected panic", name)
			}
		}()
		fn()
	}

	expectPanic("empty Covers", func() {
		var specs spectest.Specs[testEnv]
		specs.Add("s", func(b *spectest.B[testEnv]) {
			b.When(spectest.Get[testEnv]("/")).Covers()
		})
	})
	expectPanic("duplicate Covers", func() {
		var specs spectest.Specs[testEnv]
		specs.Add("s", func(b *spectest.B[testEnv]) {
			b.When(spectest.Get[testEnv]("/")).Covers("A-1", "A-1")
		})
	})
	expectPanic("double Covers", func() {
		var specs spectest.Specs[testEnv]
		specs.Add("s", func(b *spectest.B[testEnv]) {
			b.When(spectest.Get[testEnv]("/")).Covers("A-1").Covers("A-2")
		})
	})
	expectPanic("double Then", func() {
		var specs spectest.Specs[testEnv]
		specs.Add("s", func(b *spectest.B[testEnv]) {
			b.When(spectest.Get[testEnv]("/")).Then("one").Then("two")
		})
	})
	expectPanic("invalid GivenTimeRFC3339", func() {
		var specs spectest.Specs[testEnv]
		specs.Add("s", func(b *spectest.B[testEnv]) {
			b.GivenTimeRFC3339("not-a-date")
		})
	})
}

func TestRequestBuildersAndKafkaEncoding(t *testing.T) {
	// Structured JSON body sets Content-Type unless explicitly overridden.
	post := spectest.Post[testEnv]("/items", map[string]any{"id": 1})
	if post.Body != `{"id":1}` || post.Headers["Content-Type"] != "application/json" {
		t.Fatalf("unexpected Post: body=%q headers=%v", post.Body, post.Headers)
	}
	rawPost := spectest.Post[testEnv]("/items", "{broken", spectest.KV{"Content-Type": "text/plain"})
	if rawPost.Body != "{broken" || rawPost.Headers["Content-Type"] != "text/plain" {
		t.Fatalf("unexpected raw Post: body=%q headers=%v", rawPost.Body, rawPost.Headers)
	}

	// Canonical HTTP header merging: last header wins even when casing differs.
	merged := spectest.Get[testEnv]("/items",
		spectest.KV{"authorization": "Bearer old", "x-custom": "1"},
		spectest.KV{"Authorization": "Bearer new"},
	)
	if len(merged.Headers) != 2 || merged.Headers["Authorization"] != "Bearer new" || merged.Headers["X-Custom"] != "1" {
		t.Fatalf("unexpected canonical HTTP headers: %v", merged.Headers)
	}

	// Kafka headers preserve exact key casing.
	kmsg := spectest.KafkaMsg("x").WithHeaders(spectest.KV{"trace_id": "1", "Trace_Id": "2"})
	if len(kmsg.Headers) != 2 || kmsg.Headers["trace_id"] != "1" || kmsg.Headers["Trace_Id"] != "2" {
		t.Fatalf("expected case-preserving Kafka headers, got %v", kmsg.Headers)
	}

	// EncodeKafkaPayload distinguishes nil tombstone from string "null" and JSON objects.
	if raw := spectest.EncodeKafkaPayload(nil); raw != nil {
		t.Fatalf("expected nil tombstone, got %q", raw)
	}
	if raw := spectest.EncodeKafkaPayload("null"); string(raw) != "null" {
		t.Fatalf("expected literal null, got %q", raw)
	}
	if raw := spectest.EncodeKafkaPayload(map[string]any{"event": "created"}); string(raw) != `{"event":"created"}` {
		t.Fatalf("unexpected marshaled payload: %q", raw)
	}

	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	msg := spectest.KafkaMsg(map[string]any{"k": "v"}).
		WithKey("user-1").
		WithHeaders(spectest.KV{"h": "1"}).
		WithTimestamp(ts)
	if !msg.HasKey || msg.Key != "user-1" || msg.Headers["h"] != "1" || !msg.Timestamp.Equal(ts) {
		t.Fatalf("unexpected KafkaMessage: %+v", msg)
	}

	batch := spectest.KafkaBatch[testEnv]("events", msg).WithFrom("producer-svc").WithContract(false)
	if batch.From != "producer-svc" || !batch.OffContract {
		t.Fatalf("unexpected KafkaBatch metadata: from=%q offContract=%v", batch.From, batch.OffContract)
	}
}

func TestExactAndPartialJSON(t *testing.T) {
	// int64 precision preserved via json.Number.
	bigID := int64(9007199254740993)
	body := []byte(`{"id":9007199254740993,"active":false,"note":null,"tags":[],"nested":{"a":1,"extra":"ok"}}`)

	if err := spectest.VerifyExactJSON("body", map[string]any{
		"id":     bigID,
		"active": false,
		"note":   nil,
		"tags":   []any{},
		"nested": map[string]any{"a": 1, "extra": "ok"},
	}, body); err != nil {
		t.Fatalf("ExactJSON should match: %v", err)
	}

	// ExactJSON distinguishes int64 off by 1 beyond float64 precision.
	if err := spectest.VerifyExactJSON("body", map[string]any{
		"id":     int64(9007199254740992),
		"active": false,
		"note":   nil,
		"tags":   []any{},
		"nested": map[string]any{"a": 1, "extra": "ok"},
	}, body); err == nil {
		t.Fatal("ExactJSON should fail when int64 differs by 1")
	}

	// PartialJSON allows extra keys while verifying null, false, empty array, and int64.
	if err := spectest.VerifyPartialJSON("body", map[string]any{
		"id":     bigID,
		"active": false,
		"note":   nil,
		"tags":   []any{},
		"nested": map[string]any{"a": 1},
	}, body); err != nil {
		t.Fatalf("PartialJSON should match: %v", err)
	}

	// PartialJSON fails when explicit null key is missing from body.
	if err := spectest.VerifyPartialJSON("body", map[string]any{"missing_null": nil}, body); err == nil || !strings.Contains(err.Error(), "missing key") {
		t.Fatalf("expected missing key diff, got %v", err)
	}

	// PartialJSON fails when expected empty [] gets non-empty array.
	if err := spectest.VerifyPartialJSON("body", map[string]any{"tags": []any{}}, []byte(`{"tags":["x"]}`)); err == nil || !strings.Contains(err.Error(), "array length") {
		t.Fatalf("expected array length diff, got %v", err)
	}
}

func TestBuiltInChecksAndUnobservedFailures(t *testing.T) {
	ctx := context.Background()
	env := &testEnv{}
	emptyRes := spectest.StepResult{}

	// Every boundary check must fail with <unobserved> when its pointer/flag is unset.
	unobservedChecks := []spectest.Check[testEnv]{
		spectest.Success[testEnv](),
		spectest.Error[testEnv](),
		spectest.ErrorIs[testEnv](errors.New("boom")),
		spectest.PublishedJSON[testEnv]("t", map[string]any{}),
		spectest.PublishedPartial[testEnv]("t", map[string]any{}),
		spectest.NoPublications[testEnv](),
		spectest.NoPublicationsTo[testEnv]("t"),
		spectest.HTTPRequest[testEnv]("GET", "/x"),
		spectest.NoHTTPRequest[testEnv]("GET", "/x"),
		spectest.RedisCommands[testEnv](),
		spectest.NoRedisCommands[testEnv](),
		spectest.DBQueries[testEnv](0),
		spectest.DBQueried[testEnv](),
	}
	for _, chk := range unobservedChecks {
		err := chk.Fn(ctx, env, emptyRes)
		if err == nil || !strings.Contains(err.Error(), "<unobserved>") {
			t.Errorf("check %q: expected <unobserved> failure, got %v", chk.Desc, err)
		}
	}

	// Positive checks against a fully populated StepResult.
	sentinel := errors.New("sentinel")
	dbCount := 2
	redisCalls := []spectest.RedisCall{{Command: "GET", Key: "s1"}}
	pubs := []spectest.PublishedRecord{
		{Topic: "events", Key: []byte("k1"), Payload: []byte(`{"event":"done","id":42,"extra":true}`)},
	}
	reqs := []spectest.RecordedHTTPRequest{
		{
			Method: http.MethodPost,
			URL:    "https://api.example.com/v1/notify",
			Path:   "/v1/notify",
			Header: http.Header{"X-Trace": []string{"abc"}},
			Body:   []byte(`{"user":"u1","meta":"ignore"}`),
			To:     "notify-svc",
		},
	}
	res := spectest.StepResult{
		StatusCode:   http.StatusCreated,
		Header:       http.Header{"X-Custom": []string{"val"}},
		Body:         []byte(`{"ok":true,"extra":1}`),
		Processed:    true,
		Err:          sentinel,
		DBQueryCount: &dbCount,
		RedisCalls:   &redisCalls,
		Published:    &pubs,
		HTTPRequests: &reqs,
	}

	passing := []spectest.Check[testEnv]{
		spectest.Status[testEnv](http.StatusCreated),
		spectest.Header[testEnv]("X-Custom", "val"),
		spectest.HeaderPresent[testEnv]("X-Custom"),
		spectest.PartialJSON[testEnv](map[string]any{"ok": true}),
		spectest.Error[testEnv](),
		spectest.ErrorIs[testEnv](sentinel),
		spectest.PublishedPartial[testEnv]("events", map[string]any{"event": "done"}, spectest.WithKey("k1"), spectest.WithNonNilKey()),
		spectest.PublishedCount[testEnv]("events", 1),
		spectest.NoPublicationsTo[testEnv]("other-topic"),
		spectest.HTTPRequest[testEnv]("POST", "/v1/notify",
			spectest.WithHeader("X-Trace", "abc"),
			spectest.WithBodyPartial(map[string]any{"user": "u1"}),
			spectest.WithTarget("notify-svc"),
			spectest.WithCount(1)),
		spectest.NoHTTPRequest[testEnv]("DELETE", "/v1/notify"),
		spectest.RedisCommands[testEnv](spectest.RedisCall{Command: "GET", Key: "s1"}),
		spectest.DBQueries[testEnv](2),
		spectest.DBQueried[testEnv](),
	}
	for _, chk := range passing {
		if err := chk.Fn(ctx, env, res); err != nil {
			t.Errorf("check %q failed unexpectedly: %v", chk.Desc, err)
		}
	}

	if err := spectest.EmptyBody[testEnv]().Fn(ctx, env, spectest.StepResult{}); err != nil {
		t.Errorf("EmptyBody failed on empty body: %v", err)
	}
	if err := spectest.EmptyBody[testEnv]().Fn(ctx, env, res); err == nil {
		t.Error("EmptyBody should fail on non-empty body")
	}
}

func TestHTTPPatternLiteralVsRegexp(t *testing.T) {
	ctx := context.Background()
	env := &testEnv{}

	reqs := []spectest.RecordedHTTPRequest{
		{Method: http.MethodGet, URL: "http://svc/v1/orders/10", Path: "/v1/orders/10"},
		{Method: http.MethodGet, URL: "http://svc/v1/orders/archive", Path: "/v1/orders/archive"},
	}
	res := spectest.StepResult{HTTPRequests: &reqs}

	// Literal patterns must NOT do substring/unanchored regexp matching.
	if err := spectest.HTTPRequest[testEnv]("GET", "/v1/orders/1").Fn(ctx, env, res); err == nil {
		t.Fatal("literal /v1/orders/1 must not match /v1/orders/10")
	}
	if err := spectest.HTTPRequest[testEnv]("GET", "/v1/orders").Fn(ctx, env, res); err == nil {
		t.Fatal("literal /v1/orders must not match /v1/orders/archive")
	}
	if err := spectest.NoHTTPRequest[testEnv]("GET", "/v1/orders/1").Fn(ctx, env, res); err != nil {
		t.Fatalf("NoHTTPRequest literal /v1/orders/1 should pass: %v", err)
	}

	// Explicit Regexp matches as expected.
	if err := spectest.HTTPRequest[testEnv]("GET", spectest.Regexp(`^/v1/orders/\d+$`)).Fn(ctx, env, res); err != nil {
		t.Fatalf("explicit Regexp should match /v1/orders/10: %v", err)
	}

	// Invalid regexp panics eagerly in Regexp, HTTPRequest, NoHTTPRequest, Stub, and GivenHTTP.
	expectPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected panic on invalid regexp", name)
			}
		}()
		fn()
	}
	expectPanic("Regexp", func() { _ = spectest.Regexp("[unclosed") })
	expectPanic("HTTPRequest manual re:", func() { _ = spectest.HTTPRequest[testEnv]("GET", "re:[unclosed") })
	expectPanic("NoHTTPRequest manual re:", func() { _ = spectest.NoHTTPRequest[testEnv]("GET", "re:[unclosed") })
	expectPanic("Stub manual re:", func() { spectest.NewHTTPStub().Stub("GET", "re:[unclosed", spectest.HTTPStubResponse{}) })
	expectPanic("GivenHTTP manual re:", func() {
		_ = spectest.GivenHTTP[testEnv](nil, "bad", "GET", "re:[unclosed", spectest.HTTPStubResponse{})
	})
}

func TestStubEmptyVsNilAndSnapshotIsolation(t *testing.T) {
	ctx := context.Background()

	// KafkaOut preserves non-nil empty []byte{} distinct from nil tombstone/key.
	ko := spectest.NewKafkaOut()
	if err := ko.Produce(ctx, "t", []byte{}, []byte{}); err != nil {
		t.Fatal(err)
	}
	if err := ko.Produce(ctx, "t", nil, nil); err != nil {
		t.Fatal(err)
	}
	recs := ko.Records()
	if recs[0].Key == nil || len(recs[0].Key) != 0 || recs[0].Payload == nil || len(recs[0].Payload) != 0 {
		t.Fatalf("expected non-nil empty key & payload, got key=%#v payload=%#v", recs[0].Key, recs[0].Payload)
	}
	if recs[1].Key != nil || recs[1].Payload != nil {
		t.Fatalf("expected nil key & payload, got key=%#v payload=%#v", recs[1].Key, recs[1].Payload)
	}

	// WithKey("") matches non-nil empty key []byte{} and rejects nil key.
	oneEmpty := []spectest.PublishedRecord{{Topic: "t", Key: []byte{}, Payload: []byte(`{"a":1}`)}}
	if err := spectest.PublishedJSON[testEnv]("t", map[string]any{"a": 1}, spectest.WithKey("")).Fn(ctx, &testEnv{}, spectest.StepResult{Published: &oneEmpty}); err != nil {
		t.Fatalf("WithKey(\"\") should match non-nil empty key: %v", err)
	}
	oneNil := []spectest.PublishedRecord{{Topic: "t", Key: nil, Payload: []byte(`{"a":1}`)}}
	if err := spectest.PublishedJSON[testEnv]("t", map[string]any{"a": 1}, spectest.WithKey("")).Fn(ctx, &testEnv{}, spectest.StepResult{Published: &oneNil}); err == nil {
		t.Fatal("WithKey(\"\") should fail on nil key")
	}

	// Deep-clone snapshot isolation for KafkaOut.Records() and HTTPStub.Requests().
	ko2 := spectest.NewKafkaOut()
	_ = ko2.Produce(ctx, "t", []byte("abc"), []byte(`{"x":1}`))
	snap := ko2.Records()
	snap[0].Key[0] = 'Z'
	snap[0].Payload[0] = 'X'
	fresh := ko2.Records()
	if string(fresh[0].Key) != "abc" || string(fresh[0].Payload) != `{"x":1}` {
		t.Fatalf("mutating Records() snapshot corrupted stub: key=%q payload=%q", fresh[0].Key, fresh[0].Payload)
	}

	stub := spectest.NewHTTPStub()
	stub.Stub("POST", "/v1/x", spectest.HTTPStubResponse{Status: 200})
	client := &http.Client{Transport: stub}
	req, _ := http.NewRequest(http.MethodPost, "http://svc/v1/x", strings.NewReader("hello"))
	req.Header.Set("X-Test", "orig")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()

	rsnap := stub.Requests()
	rsnap[0].Header.Set("X-Test", "mutated")
	rsnap[0].Body[0] = 'Z'
	rfresh := stub.Requests()
	if rfresh[0].Header.Get("X-Test") != "orig" || string(rfresh[0].Body) != "hello" {
		t.Fatalf("mutating Requests() snapshot corrupted stub: header=%q body=%q", rfresh[0].Header.Get("X-Test"), rfresh[0].Body)
	}
}
