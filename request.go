package spectest

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/textproto"
	"strings"
	"time"
)

// KV is a shorthand for string key-value maps such as HTTP or Kafka headers.
type KV = map[string]string

// RequestKind identifies how a step triggers the service under test.
type RequestKind uint8

const (
	RequestHTTP RequestKind = iota
	RequestKafka
	RequestRun
)

// KafkaMessage represents one inbound message in a KafkaBatch request.
type KafkaMessage struct {
	Payload   any
	Key       string
	HasKey    bool
	Headers   KV
	Timestamp time.Time
}

// KafkaMsg constructs a KafkaMessage with the given payload (nil tombstone, raw string,
// or JSON-marshalable Go value).
func KafkaMsg(payload any) KafkaMessage {
	return KafkaMessage{Payload: payload}
}

// WithKey attaches a message key to the KafkaMessage.
func (m KafkaMessage) WithKey(key string) KafkaMessage {
	m.Key = key
	m.HasKey = true
	return m
}

// WithHeaders attaches headers to the KafkaMessage (preserving exact header key casing).
func (m KafkaMessage) WithHeaders(headers KV) KafkaMessage {
	m.Headers = mergeKafkaHeaders([]KV{m.Headers, headers})
	return m
}

// WithTimestamp attaches a record timestamp to the KafkaMessage.
func (m KafkaMessage) WithTimestamp(t time.Time) KafkaMessage {
	m.Timestamp = t
	return m
}

// EncodeKafkaPayload encodes a KafkaMessage payload, distinguishing a nil tombstone
// from raw string/bytes and JSON-marshaled structured values.
func EncodeKafkaPayload(v any) []byte {
	switch payload := v.(type) {
	case nil:
		return nil
	case []byte:
		if payload == nil {
			return nil
		}
		out := make([]byte, len(payload))
		copy(out, payload)
		return out
	case string:
		return []byte(payload)
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			panic(fmt.Errorf("encode Kafka payload: %w", err))
		}
		return raw
	}
}

// Request describes the input trigger for a scenario step.
type Request[Env any] struct {
	Kind        RequestKind
	Method      string
	URI         string
	Headers     KV
	Body        string
	Topic       string
	Messages    []KafkaMessage
	From        string
	OffContract bool
	RunName     string
	RunFn       func(context.Context, *Env) error
}

// WithFrom annotates a Kafka request with its producer repository name for export stitching.
func (r Request[Env]) WithFrom(service string) Request[Env] {
	r.From = service
	return r
}

// WithContract marks whether a Kafka request represents valid contract traffic (true, default)
// or intentionally malformed/off-contract input (false).
func (r Request[Env]) WithContract(inContract bool) Request[Env] {
	r.OffContract = !inContract
	return r
}

// Summary returns a concise single-line description of the request.
func (r Request[Env]) Summary() string {
	switch r.Kind {
	case RequestRun:
		return r.RunName
	case RequestKafka:
		return fmt.Sprintf("KAFKA %s (%d messages)", r.Topic, len(r.Messages))
	default:
		return fmt.Sprintf("%s %s", r.Method, r.URI)
	}
}

// IsZero reports whether the request is unset or incomplete.
func (r Request[Env]) IsZero() bool {
	switch r.Kind {
	case RequestRun:
		return strings.TrimSpace(r.RunName) == "" || r.RunFn == nil
	case RequestKafka:
		return strings.TrimSpace(r.Topic) == ""
	default:
		return strings.TrimSpace(r.Method) == "" || strings.TrimSpace(r.URI) == ""
	}
}

// HTTP builds an HTTP Request. A nil body sends empty; string or []byte bodies are sent as-is;
// any other value is JSON-marshaled (defaulting Content-Type to application/json if unset).
func HTTP[Env any](method, uri string, body any, headers ...KV) Request[Env] {
	merged := mergeHTTPHeaders(headers)
	rawBody, jsonEncoded := encodeHTTPBody(body)
	if jsonEncoded {
		if _, ok := merged["Content-Type"]; !ok {
			merged["Content-Type"] = "application/json"
		}
	}
	return Request[Env]{
		Kind:    RequestHTTP,
		Method:  strings.ToUpper(method),
		URI:     uri,
		Body:    rawBody,
		Headers: merged,
	}
}

// Get builds an HTTP GET Request.
func Get[Env any](uri string, headers ...KV) Request[Env] {
	return HTTP[Env](http.MethodGet, uri, nil, headers...)
}

// Post builds an HTTP POST Request.
func Post[Env any](uri string, body any, headers ...KV) Request[Env] {
	return HTTP[Env](http.MethodPost, uri, body, headers...)
}

// Put builds an HTTP PUT Request.
func Put[Env any](uri string, body any, headers ...KV) Request[Env] {
	return HTTP[Env](http.MethodPut, uri, body, headers...)
}

// Patch builds an HTTP PATCH Request.
func Patch[Env any](uri string, body any, headers ...KV) Request[Env] {
	return HTTP[Env](http.MethodPatch, uri, body, headers...)
}

// Delete builds an HTTP DELETE Request.
func Delete[Env any](uri string, body any, headers ...KV) Request[Env] {
	return HTTP[Env](http.MethodDelete, uri, body, headers...)
}

// KafkaBatch builds a Kafka batch Request for a topic.
func KafkaBatch[Env any](topic string, msgs ...KafkaMessage) Request[Env] {
	return Request[Env]{
		Kind:     RequestKafka,
		Topic:    topic,
		Messages: append([]KafkaMessage(nil), msgs...),
	}
}

// Run builds a generic background/job Request executed via fn.
func Run[Env any](name string, fn func(context.Context, *Env) error) Request[Env] {
	requireDescription("run name", name)
	return Request[Env]{
		Kind:    RequestRun,
		RunName: name,
		RunFn:   fn,
	}
}

func mergeHTTPHeaders(headers []KV) KV {
	out := KV{}
	for _, h := range headers {
		seen := make(map[string]string, len(h))
		for k, v := range h {
			canon := textproto.CanonicalMIMEHeaderKey(k)
			if prev, exists := seen[canon]; exists && prev != v {
				panic(fmt.Sprintf("spectest: conflicting HTTP header %q values in single KV", canon))
			}
			seen[canon] = v
			out[canon] = v
		}
	}
	return out
}

func mergeKafkaHeaders(headers []KV) KV {
	out := KV{}
	for _, h := range headers {
		maps.Copy(out, h)
	}
	return out
}

func encodeHTTPBody(body any) (string, bool) {
	switch v := body.(type) {
	case nil:
		return "", false
	case string:
		return v, false
	case []byte:
		return string(v), false
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			panic(fmt.Errorf("encode HTTP body: %w", err))
		}
		return string(raw), true
	}
}
