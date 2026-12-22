package spectest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"
)

// DependencyFailure configures how stubbed dependencies fail during a scenario.
type DependencyFailure uint8

const (
	FailureNone DependencyFailure = iota
	FailureUnavailable
	FailureTimeout
)

// String returns a human-readable name for the dependency failure mode.
func (f DependencyFailure) String() string {
	switch f {
	case FailureNone:
		return "none"
	case FailureUnavailable:
		return "unavailable"
	case FailureTimeout:
		return "timeout"
	default:
		return fmt.Sprintf("DependencyFailure(%d)", f)
	}
}

// ErrDependencyUnavailable is returned by DependencyError(FailureUnavailable).
var ErrDependencyUnavailable = errors.New("dependency unavailable")

// DependencyError maps a DependencyFailure to a representative error.
func DependencyError(f DependencyFailure) error {
	switch f {
	case FailureTimeout:
		return context.DeadlineExceeded
	case FailureUnavailable:
		return ErrDependencyUnavailable
	default:
		return nil
	}
}

// Clock is a thread-safe injectable clock for deterministic scenarios.
type Clock struct {
	mu    sync.RWMutex
	fixed time.Time
}

// NewClock creates a Clock initialized to t (zero time delegates to time.Now).
func NewClock(t time.Time) *Clock {
	return &Clock{fixed: t}
}

// Now returns the fixed timestamp if set, or time.Now() otherwise.
func (c *Clock) Now() time.Time {
	c.mu.RLock()
	t := c.fixed
	c.mu.RUnlock()
	if t.IsZero() {
		return time.Now()
	}
	return t
}

// Fix sets the clock to a fixed instant (or zero to revert to real wall time).
func (c *Clock) Fix(t time.Time) {
	c.mu.Lock()
	c.fixed = t
	c.mu.Unlock()
}

// ErrNotFound is returned by SessionStore.Get when a key is missing and NotFoundErr is nil.
var ErrNotFound = errors.New("session not found")

// SessionStore is an in-memory KV stub for session Redis lookups.
// Set NotFoundErr to map misses directly to your service adapter's ErrNotFound sentinel.
type SessionStore struct {
	NotFoundErr error

	mu      sync.Mutex
	values  map[string]string
	failure DependencyFailure
	calls   []RedisCall
}

// NewSessionStore returns an initialized empty SessionStore.
func NewSessionStore() *SessionStore {
	return &SessionStore{
		values: make(map[string]string),
		calls:  []RedisCall{},
	}
}

// Seed stores key->val in the session store.
func (s *SessionStore) Seed(key, val string) {
	s.mu.Lock()
	if s.values == nil {
		s.values = make(map[string]string)
	}
	s.values[key] = val
	s.mu.Unlock()
}

// SetFailure configures the failure mode returned by Get and Ping.
func (s *SessionStore) SetFailure(f DependencyFailure) {
	s.mu.Lock()
	s.failure = f
	s.mu.Unlock()
}

// Get records a GET call and returns the seeded value or NotFoundErr/ErrNotFound.
func (s *SessionStore) Get(_ context.Context, key string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, RedisCall{Command: "GET", Key: key})
	if err := DependencyError(s.failure); err != nil {
		return "", err
	}
	val, ok := s.values[key]
	if !ok {
		if s.NotFoundErr != nil {
			return "", s.NotFoundErr
		}
		return "", ErrNotFound
	}
	return val, nil
}

// Ping records a PING call and returns the configured failure error, if any.
func (s *SessionStore) Ping(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, RedisCall{Command: "PING"})
	return DependencyError(s.failure)
}

// Calls returns a non-nil copy of all Redis calls recorded since the last ResetCalls.
func (s *SessionStore) Calls() []RedisCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]RedisCall, len(s.calls))
	copy(out, s.calls)
	return out
}

// ResetCalls clears the recorded call log while preserving seeded data and failure mode.
func (s *SessionStore) ResetCalls() {
	s.mu.Lock()
	s.calls = []RedisCall{}
	s.mu.Unlock()
}

// KafkaOut is an in-memory Kafka producer stub that records published messages.
type KafkaOut struct {
	mu      sync.Mutex
	failure DependencyFailure
	records []PublishedRecord
}

// NewKafkaOut returns an initialized KafkaOut stub.
func NewKafkaOut() *KafkaOut {
	return &KafkaOut{records: []PublishedRecord{}}
}

// SetFailure configures the failure mode returned by Produce.
func (k *KafkaOut) SetFailure(f DependencyFailure) {
	k.mu.Lock()
	k.failure = f
	k.mu.Unlock()
}

// Produce records one outbound Kafka message unless a failure mode is active.
func (k *KafkaOut) Produce(_ context.Context, topic string, key, payload []byte) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if err := DependencyError(k.failure); err != nil {
		return err
	}
	k.records = append(k.records, PublishedRecord{
		Topic:   topic,
		Key:     bytes.Clone(key),
		Payload: bytes.Clone(payload),
	})
	return nil
}

// Records returns a deep-cloned non-nil slice of all published records since the last Reset.
func (k *KafkaOut) Records() []PublishedRecord {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := make([]PublishedRecord, len(k.records))
	for i, rec := range k.records {
		out[i] = PublishedRecord{
			Topic:   rec.Topic,
			Key:     bytes.Clone(rec.Key),
			Payload: bytes.Clone(rec.Payload),
			Headers: maps.Clone(rec.Headers),
		}
	}
	return out
}

// Reset clears recorded messages while preserving the configured failure mode.
func (k *KafkaOut) Reset() {
	k.mu.Lock()
	k.records = []PublishedRecord{}
	k.mu.Unlock()
}
