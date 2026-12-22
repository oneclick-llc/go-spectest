// Package spectest provides a lightweight, stdlib-only BDD contract-specification
// framework with requirement traceability and cross-service use-case JSON export.
package spectest

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// RequirementID identifies a numbered behavior clause (e.g. "AUTH-1.2").
type RequirementID string

var requirementIDPattern = regexp.MustCompile(`^[A-Z]+-[0-9]+(?:\.[0-9]+)*$`)

// ParseRequirementID validates and returns a RequirementID.
func ParseRequirementID(value string) (RequirementID, error) {
	if !requirementIDPattern.MatchString(value) {
		return "", fmt.Errorf("invalid requirement ID %q", value)
	}
	return RequirementID(value), nil
}

// Feature groups related scenarios under a single display title and source file.
// Features with Infrastructure=true may contain multi-step scenarios, omit Covers,
// and are excluded from coverage and export by default.
type Feature[Env any] struct {
	Infrastructure bool
	Name           string
	File           string
	Specs          []Spec[Env]
}

// Spec describes one isolated scenario with setups and one or more steps.
type Spec[Env any] struct {
	Name   string
	Setups []Setup[Env]
	Steps  []Step[Env]
}

// CheckCount returns the total number of checks across all steps in the scenario.
func (s Spec[Env]) CheckCount() int {
	total := 0
	for _, step := range s.Steps {
		total += len(step.Checks)
	}
	return total
}

// Specs is a slice builder helper for registering scenarios in a feature file.
type Specs[Env any] []Spec[Env]

// Add appends a new scenario configured by fn to the Specs slice.
func (s *Specs[Env]) Add(name string, configure func(*B[Env])) {
	requireDescription("spec name", name)
	subject := Spec[Env]{Name: name}
	configure(&B[Env]{spec: &subject})
	*s = append(*s, subject)
}

// Setup defines a single Given precondition executed before a scenario's steps.
type Setup[Env any] struct {
	Desc      string
	Fn        func(context.Context, *Env) error
	Export    *ExportedStep
	fixedTime *time.Time
}

// GivenStep constructs a Setup with a human-readable description and setup closure.
func GivenStep[Env any](desc string, fn func(context.Context, *Env) error) Setup[Env] {
	requireDescription("setup description", desc)
	return Setup[Env]{Desc: desc, Fn: fn}
}

type httpOutCheckMeta struct {
	Method     string
	URLPattern string
	Target     string
	Body       any
}

// Check defines a single assertion evaluated against a step's environment and result.
type Check[Env any] struct {
	Desc    string
	Fn      func(context.Context, *Env, StepResult) error
	httpOut *httpOutCheckMeta
}

// ExpectCheck constructs a Check with a description and assertion closure.
func ExpectCheck[Env any](desc string, fn func(context.Context, *Env, StepResult) error) Check[Env] {
	requireDescription("check description", desc)
	return Check[Env]{Desc: desc, Fn: fn}
}

// Step pairs a request trigger with its requirement IDs, business meaning, and checks.
type Step[Env any] struct {
	Requirements []RequirementID
	Request      Request[Env]
	Meaning      string
	Checks       []Check[Env]
}

// B builds a single Spec scenario.
type B[Env any] struct {
	spec *Spec[Env]
}

// Given appends one or more Setup fixtures to the scenario.
func (b *B[Env]) Given(setups ...Setup[Env]) {
	b.spec.Setups = append(b.spec.Setups, setups...)
}

// GivenFunc appends an inline Setup fixture to the scenario.
func (b *B[Env]) GivenFunc(desc string, fn func(context.Context, *Env) error) {
	b.Given(GivenStep(desc, fn))
}

// GivenTime fixes the scenario's clock via Config.ClockOf and stores the timestamp
// in the scenario context for FixedTimeFromContext.
func (b *B[Env]) GivenTime(t time.Time) {
	utc := t.UTC()
	b.spec.Setups = append(b.spec.Setups, Setup[Env]{
		Desc:      fmt.Sprintf("service clock is fixed to %s", utc.Format(time.RFC3339)),
		fixedTime: &utc,
	})
}

// GivenTimeRFC3339 parses an RFC3339 (or RFC3339Nano) timestamp and fixes the scenario clock.
func (b *B[Env]) GivenTimeRFC3339(value string) {
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		panic(fmt.Sprintf("GivenTimeRFC3339: invalid timestamp %q: %v", value, err))
	}
	b.GivenTime(parsed)
}

// When adds a request step to the scenario and returns its StepBuilder.
func (b *B[Env]) When(req Request[Env]) *StepBuilder[Env] {
	b.spec.Steps = append(b.spec.Steps, Step[Env]{Request: req})
	return &StepBuilder[Env]{spec: b.spec, index: len(b.spec.Steps) - 1}
}

// StepBuilder configures expectations and coverage metadata for one step.
type StepBuilder[Env any] struct {
	spec  *Spec[Env]
	index int
}

func (b *StepBuilder[Env]) step() *Step[Env] { return &b.spec.Steps[b.index] }

// Then sets the step's human-readable behavioral promise.
func (b *StepBuilder[Env]) Then(description string) *StepBuilder[Env] {
	requireDescription("expectation description", description)
	if b.step().Meaning != "" {
		panic("expectation description is already set")
	}
	b.step().Meaning = description
	return b
}

// Covers links the step to one or more numbered requirement IDs from behavior.md.
func (b *StepBuilder[Env]) Covers(ids ...string) *StepBuilder[Env] {
	if len(b.step().Requirements) != 0 {
		panic("step requirements are already set")
	}
	if len(ids) == 0 {
		panic("Covers needs at least one requirement")
	}
	seen := make(map[RequirementID]bool, len(ids))
	for _, value := range ids {
		id, err := ParseRequirementID(value)
		if err != nil {
			panic(err)
		}
		if seen[id] {
			panic(fmt.Sprintf("duplicate requirement ID %q", id))
		}
		seen[id] = true
		b.step().Requirements = append(b.step().Requirements, id)
	}
	return b
}

// Expect attaches one or more checks to the step.
func (b *StepBuilder[Env]) Expect(checks ...Check[Env]) *StepBuilder[Env] {
	b.step().Checks = append(b.step().Checks, checks...)
	return b
}

// ExpectFunc attaches an inline assertion closure to the step.
func (b *StepBuilder[Env]) ExpectFunc(desc string, fn func(context.Context, *Env, StepResult) error) *StepBuilder[Env] {
	return b.Expect(ExpectCheck(desc, fn))
}

type fixedTimeKey struct{}

func withFixedTime(ctx context.Context, t time.Time) context.Context {
	return context.WithValue(ctx, fixedTimeKey{}, t)
}

// FixedTimeFromContext returns the timestamp set by GivenTime/GivenTimeRFC3339, if any.
func FixedTimeFromContext(ctx context.Context) (time.Time, bool) {
	t, ok := ctx.Value(fixedTimeKey{}).(time.Time)
	return t, ok
}

func requireDescription(label, value string) {
	if strings.TrimSpace(value) == "" {
		panic(fmt.Sprintf("%s must not be empty", label))
	}
}
