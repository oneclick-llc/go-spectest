package spectest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"
)

const defaultStepTimeout = 15 * time.Second

// Config wires a service under test into the spectest runner and CLI.
type Config[Env any] struct {
	// BehaviorPath defaults to "docs/behavior.md" when empty.
	BehaviorPath string
	Features     []Feature[Env]

	// Replaces lists legacy service names superseded by this service in
	// cross-service contract stitching. When non-empty, -export-use-cases also
	// writes a companion metadata file (use_cases_meta.json next to use_cases.json).
	Replaces []string

	// StepTimeout bounds each scenario execution (default 15s).
	StepTimeout time.Duration

	// BeforeRun and AfterRun execute once around the full suite.
	BeforeRun func(ctx context.Context) error
	AfterRun  func() error

	// NewEnv creates an isolated environment for each scenario.
	// The optional cleanup callback runs after the scenario finishes (even on failure or panic).
	NewEnv func(ctx context.Context) (*Env, func() error, error)

	// HTTP execution: provide HTTPHandler for automatic httptest dispatch,
	// or ExecuteHTTP for custom per-step wiring. ExecuteHTTP takes precedence when set.
	HTTPHandler func(*Env) http.Handler
	ExecuteHTTP func(ctx context.Context, env *Env, req Request[Env]) StepResult

	// Kafka execution: provide ExecuteKafka for a simple (processed, err) return,
	// or ExecuteKafkaStep for a full StepResult. ExecuteKafkaStep takes precedence when set.
	ExecuteKafka     func(ctx context.Context, env *Env, req Request[Env]) (processed bool, err error)
	ExecuteKafkaStep func(ctx context.Context, env *Env, req Request[Env]) StepResult

	// Optional auto-extractors: before each step the runner resets per-step stub buffers,
	// and after each step it fills any nil observation fields on StepResult.
	ClockOf        func(*Env) *Clock
	KafkaOutOf     func(*Env) *KafkaOut
	SessionsOf     func(*Env) *SessionStore
	HTTPStubOf     func(*Env) *HTTPStub
	DBQueryCountOf func(*Env) *int
	ResetDBCounter func(*Env)
}

// RunScenario executes a single isolated scenario using cfg and returns its results and failures.
func RunScenario[Env any](cfg Config[Env], sc Spec[Env]) (failedStep int, results []StepResult, failures []error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			failures = append(failures, fmt.Errorf("scenario panicked: %v", recovered))
		}
	}()

	if len(sc.Steps) == 0 {
		return 0, nil, []error{fmt.Errorf("scenario needs at least one When request")}
	}
	if cfg.NewEnv == nil {
		return 0, nil, []error{fmt.Errorf("Config.NewEnv must not be nil")}
	}

	timeout := cfg.StepTimeout
	if timeout <= 0 {
		timeout = defaultStepTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	env, cleanup, err := cfg.NewEnv(ctx)
	if cleanup != nil {
		defer func() {
			if cerr := cleanup(); cerr != nil {
				failures = append(failures, fmt.Errorf("scenario cleanup: %w", cerr))
			}
		}()
	}
	if err != nil {
		return 0, nil, []error{fmt.Errorf("NewEnv: %w", err)}
	}

	for _, setup := range sc.Setups {
		if setup.fixedTime != nil {
			ctx = withFixedTime(ctx, *setup.fixedTime)
			if cfg.ClockOf != nil {
				clock := cfg.ClockOf(env)
				if clock == nil {
					return 0, nil, []error{fmt.Errorf("Given %q: ClockOf returned nil", setup.Desc)}
				}
				clock.Fix(*setup.fixedTime)
			}
		}
		if setup.Fn != nil {
			if err := setup.Fn(ctx, env); err != nil {
				return 0, nil, []error{fmt.Errorf("Given %q: %w", setup.Desc, err)}
			}
		}
		if ctx.Err() != nil {
			return 0, nil, []error{fmt.Errorf("scenario timed out (%s): %w", timeout, ctx.Err())}
		}
	}

	for failedStep = range sc.Steps {
		step := sc.Steps[failedStep]
		if step.Request.IsZero() || step.Meaning == "" || len(step.Checks) == 0 {
			return failedStep, results, []error{fmt.Errorf("each step needs a When request, a Then promise, and at least one check")}
		}

		resetObservations(cfg, env)
		res, execErr := executeStep(ctx, cfg, env, step.Request)
		if execErr != nil {
			failures = append(failures, execErr)
			if ctx.Err() != nil {
				failures = append(failures, fmt.Errorf("scenario timed out (%s): %w", timeout, ctx.Err()))
			}
			return failedStep, results, failures
		}
		populateObservations(cfg, env, &res)
		results = append(results, res)

		if ctx.Err() != nil {
			failures = append(failures, fmt.Errorf("scenario timed out (%s): %w", timeout, ctx.Err()))
			break
		}

		for _, chk := range step.Checks {
			if chk.Fn == nil {
				failures = append(failures, fmt.Errorf("check %q has nil Fn", chk.Desc))
				continue
			}
			if err := chk.Fn(ctx, env, res); err != nil {
				failures = append(failures, err)
			}
			if ctx.Err() != nil {
				failures = append(failures, fmt.Errorf("scenario timed out (%s): %w", timeout, ctx.Err()))
				break
			}
		}
		if len(failures) != 0 {
			break
		}
	}
	return failedStep, results, failures
}

func resetObservations[Env any](cfg Config[Env], env *Env) {
	if cfg.KafkaOutOf != nil {
		if k := cfg.KafkaOutOf(env); k != nil {
			k.Reset()
		}
	}
	if cfg.SessionsOf != nil {
		if s := cfg.SessionsOf(env); s != nil {
			s.ResetCalls()
		}
	}
	if cfg.HTTPStubOf != nil {
		if h := cfg.HTTPStubOf(env); h != nil {
			h.ResetRequests()
		}
	}
	if cfg.ResetDBCounter != nil {
		cfg.ResetDBCounter(env)
	}
}

func populateObservations[Env any](cfg Config[Env], env *Env, res *StepResult) {
	if res.Published == nil && cfg.KafkaOutOf != nil {
		if k := cfg.KafkaOutOf(env); k != nil {
			recs := k.Records()
			res.Published = &recs
		}
	}
	if res.RedisCalls == nil && cfg.SessionsOf != nil {
		if s := cfg.SessionsOf(env); s != nil {
			calls := s.Calls()
			res.RedisCalls = &calls
		}
	}
	if res.HTTPRequests == nil && cfg.HTTPStubOf != nil {
		if h := cfg.HTTPStubOf(env); h != nil {
			reqs := h.Requests()
			res.HTTPRequests = &reqs
		}
	}
	if res.DBQueryCount == nil && cfg.DBQueryCountOf != nil {
		if cnt := cfg.DBQueryCountOf(env); cnt != nil {
			v := *cnt
			res.DBQueryCount = &v
		}
	}
}

func executeStep[Env any](ctx context.Context, cfg Config[Env], env *Env, req Request[Env]) (StepResult, error) {
	switch req.Kind {
	case RequestHTTP:
		if cfg.ExecuteHTTP != nil {
			return cfg.ExecuteHTTP(ctx, env, req), nil
		}
		if cfg.HTTPHandler == nil {
			return StepResult{}, fmt.Errorf("HTTP step requires Config.HTTPHandler or Config.ExecuteHTTP")
		}
		handler := cfg.HTTPHandler(env)
		if handler == nil {
			return StepResult{}, fmt.Errorf("Config.HTTPHandler returned nil")
		}
		return dispatchHTTP(ctx, handler, req), nil

	case RequestKafka:
		if cfg.ExecuteKafkaStep != nil {
			return cfg.ExecuteKafkaStep(ctx, env, req), nil
		}
		if cfg.ExecuteKafka == nil {
			return StepResult{}, fmt.Errorf("Kafka step requires Config.ExecuteKafka or Config.ExecuteKafkaStep")
		}
		processed, err := cfg.ExecuteKafka(ctx, env, req)
		return StepResult{Processed: processed, Err: err}, nil

	case RequestRun:
		if req.RunFn == nil {
			return StepResult{}, fmt.Errorf("Run step %q has nil function", req.RunName)
		}
		err := req.RunFn(ctx, env)
		return StepResult{Processed: true, Err: err}, nil

	default:
		return StepResult{}, fmt.Errorf("unsupported request kind %d", req.Kind)
	}
}

func dispatchHTTP[Env any](ctx context.Context, handler http.Handler, req Request[Env]) StepResult {
	httpReq := httptest.NewRequestWithContext(ctx, req.Method, req.URI, strings.NewReader(req.Body))
	for k, v := range req.Headers {
		httpReq.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httpReq)
	resp := rec.Result()
	defer resp.Body.Close()
	return StepResult{
		StatusCode: resp.StatusCode,
		Header:     resp.Header.Clone(),
		Body:       append([]byte(nil), rec.Body.Bytes()...),
	}
}

func formatKafkaPayload(v any) string {
	switch payload := v.(type) {
	case nil:
		return "<tombstone nil>"
	case []byte:
		if payload == nil {
			return "<tombstone nil>"
		}
		return string(payload)
	case string:
		return payload
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return fmt.Sprintf("<unmarshalable %T: %v>", v, err)
		}
		return string(raw)
	}
}
