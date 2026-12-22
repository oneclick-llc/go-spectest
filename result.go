package spectest

import (
	"fmt"
	"net/http"
)

// RedisCall records one Redis command observed on a session store stub.
type RedisCall struct {
	Command string
	Key     string
}

// PublishedRecord records one outbound Kafka message observed during a step.
type PublishedRecord struct {
	Topic   string
	Key     []byte
	Payload []byte
	Headers KV
}

// RecordedHTTPRequest records one outbound HTTP call observed by HTTPStub.
type RecordedHTTPRequest struct {
	Method string
	URL    string
	Path   string
	Header http.Header
	Body   []byte
	To     string
}

// StepResult captures the observable outcomes of executing a single step.
//
// Nil observation pointers indicate an unwired/unobserved boundary and cause
// assertions against that boundary to fail with "<unobserved>". Empty non-nil
// slices or a pointer to 0 indicate an observed step with zero recorded activity.
type StepResult struct {
	StatusCode int
	Header     http.Header
	Body       []byte

	Processed bool
	Err       error

	DBQueryCount *int
	RedisCalls   *[]RedisCall
	Published    *[]PublishedRecord
	HTTPRequests *[]RecordedHTTPRequest
}

// Mismatch keeps compared expectation values structured so CLI output can format them cleanly.
type Mismatch struct {
	Subject string
	Want    string
	Got     string
}

func (m Mismatch) Error() string {
	return fmt.Sprintf("%s\n  want: %s\n   got: %s", m.Subject, m.Want, m.Got)
}

// Difference builds a structured Mismatch error for custom and built-in checks.
func Difference(subject string, want, got any) error {
	return Mismatch{
		Subject: subject,
		Want:    fmt.Sprint(want),
		Got:     fmt.Sprint(got),
	}
}
