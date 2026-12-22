package spectest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
)

// Status asserts the HTTP response status code.
func Status[Env any](code int) Check[Env] {
	return Check[Env]{
		Desc: fmt.Sprintf("HTTP status %d", code),
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.StatusCode != code {
				return Difference("HTTP status",
					fmt.Sprintf("%d %s", code, http.StatusText(code)),
					fmt.Sprintf("%d %s", res.StatusCode, http.StatusText(res.StatusCode)))
			}
			return nil
		},
	}
}

// Header asserts that an HTTP response header is present with the exact value.
func Header[Env any](name, value string) Check[Env] {
	return Check[Env]{
		Desc: fmt.Sprintf("HTTP header %s=%s", name, value),
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if len(res.Header.Values(name)) == 0 {
				return Difference("HTTP header "+name, value, "<unset>")
			}
			got := res.Header.Get(name)
			if got != value {
				return Difference("HTTP header "+name, value, got)
			}
			return nil
		},
	}
}

// HeaderPresent asserts that an HTTP response header is present (any value).
func HeaderPresent[Env any](name string) Check[Env] {
	return Check[Env]{
		Desc: fmt.Sprintf("HTTP header %s present", name),
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if len(res.Header.Values(name)) == 0 {
				return Difference("HTTP header "+name, "<present>", "<unset>")
			}
			return nil
		},
	}
}

// EmptyBody asserts that the HTTP response body is empty.
func EmptyBody[Env any]() Check[Env] {
	return Check[Env]{
		Desc: "empty HTTP body",
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if len(res.Body) != 0 {
				return Difference("HTTP body", "<empty>", string(res.Body))
			}
			return nil
		},
	}
}

// ExactJSON asserts exact JSON equality on the HTTP response body.
func ExactJSON[Env any](expected any) Check[Env] {
	return Check[Env]{
		Desc: "exact HTTP JSON body",
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			return VerifyExactJSON("HTTP JSON body", expected, res.Body)
		},
	}
}

// PartialJSON asserts left-comparison JSON matching on the HTTP response body.
func PartialJSON[Env any](expected any) Check[Env] {
	return Check[Env]{
		Desc: "partial HTTP JSON body",
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			return VerifyPartialJSON("HTTP JSON body", expected, res.Body)
		},
	}
}

// Success asserts that a Kafka/Run step executed and returned nil error.
func Success[Env any]() Check[Env] {
	return Check[Env]{
		Desc: "step succeeds",
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if !res.Processed {
				return Difference("step outcome", "nil error", "<unobserved>")
			}
			if res.Err != nil {
				return Difference("step outcome", "nil error", res.Err)
			}
			return nil
		},
	}
}

// Error asserts that a Kafka/Run step executed and returned a non-nil error.
func Error[Env any]() Check[Env] {
	return Check[Env]{
		Desc: "step returns error",
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if !res.Processed {
				return Difference("step outcome", "non-nil error", "<unobserved>")
			}
			if res.Err == nil {
				return Difference("step outcome", "non-nil error", "<nil>")
			}
			return nil
		},
	}
}

// ErrorIs asserts that a Kafka/Run step executed and returned an error matching target via errors.Is.
func ErrorIs[Env any](target error) Check[Env] {
	return Check[Env]{
		Desc: fmt.Sprintf("step returns error %v", target),
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if !res.Processed {
				return Difference("step error", target, "<unobserved>")
			}
			if !errors.Is(res.Err, target) {
				return Difference("step error", target, res.Err)
			}
			return nil
		},
	}
}

// RedisCommands asserts exact equality of observed session Redis calls.
func RedisCommands[Env any](expected ...RedisCall) Check[Env] {
	return Check[Env]{
		Desc: "Redis commands",
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.RedisCalls == nil {
				return Difference("Redis commands", expected, "<unobserved>")
			}
			if !slices.Equal(*res.RedisCalls, expected) {
				return Difference("Redis commands", expected, *res.RedisCalls)
			}
			return nil
		},
	}
}

// NoRedisCommands asserts that zero session Redis calls were observed.
func NoRedisCommands[Env any]() Check[Env] {
	return RedisCommands[Env]()
}

// DBQueries asserts the exact count of observed database operations.
func DBQueries[Env any](n int) Check[Env] {
	return Check[Env]{
		Desc: fmt.Sprintf("DB queries = %d", n),
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.DBQueryCount == nil {
				return Difference("DB queries", n, "<unobserved>")
			}
			if *res.DBQueryCount != n {
				return Difference("DB queries", n, *res.DBQueryCount)
			}
			return nil
		},
	}
}

// DBQueried asserts that at least one database operation was observed.
func DBQueried[Env any]() Check[Env] {
	return Check[Env]{
		Desc: "at least 1 DB query",
		Fn: func(_ context.Context, _ *Env, res StepResult) error {
			if res.DBQueryCount == nil {
				return Difference("DB queries", "at least 1", "<unobserved>")
			}
			if *res.DBQueryCount < 1 {
				return Difference("DB queries", "at least 1", *res.DBQueryCount)
			}
			return nil
		},
	}
}
