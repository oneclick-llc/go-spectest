package spectest

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

const (
	stepIndent   = "  "
	detailIndent = stepIndent + stepIndent
)

// Main executes the spectest CLI with os.Args[1:] and terminates with its exit code.
func Main[Env any](cfg Config[Env]) {
	os.Exit(RunMain(cfg, os.Args[1:], os.Stdout, os.Stderr))
}

// RunMain parses CLI flags, validates requirements, runs matching scenarios, and returns
// the process exit code (0 = pass, 1 = test/coverage failure, 2 = usage/setup error).
func RunMain[Env any](cfg Config[Env], args []string, stdout, stderr io.Writer) (exitCode int) {
	defaultBehavior := cfg.BehaviorPath
	if defaultBehavior == "" {
		defaultBehavior = "docs/behavior.md"
	}

	flags := flag.NewFlagSet("specs", flag.ContinueOnError)
	flags.SetOutput(stderr)
	behaviorPath := flags.String("behavior", defaultBehavior, "path to numbered behavior.md contract")
	runPattern := flags.String("run", "", "run only scenarios whose 'feature / scenario' matches regexp")
	coverage := flags.Bool("coverage", false, "report requirement coverage after the full run")
	strict := flags.Bool("strict", false, "exit 1 if any requirement has NONE coverage (requires -coverage)")
	exportPath := flags.String("export-use-cases", "", "write use-cases JSON export to path after the full run")
	includeInfra := flags.Bool("include-infrastructure", false, "include Infrastructure features in coverage and JSON export")
	noColor := flags.Bool("no-color", false, "disable ANSI color output")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(stderr, "specs: unexpected arguments: %s\n", strings.Join(flags.Args(), " "))
		return 2
	}
	if *runPattern != "" && *coverage {
		fmt.Fprintln(stderr, "specs: -run cannot be combined with -coverage")
		return 2
	}
	if *runPattern != "" && *strict {
		fmt.Fprintln(stderr, "specs: -run cannot be combined with -strict")
		return 2
	}
	if *runPattern != "" && *exportPath != "" {
		fmt.Fprintln(stderr, "specs: -run cannot be combined with -export-use-cases")
		return 2
	}
	if *strict && !*coverage {
		fmt.Fprintln(stderr, "specs: -strict requires -coverage")
		return 2
	}

	var filter *regexp.Regexp
	if *runPattern != "" {
		var err error
		filter, err = regexp.Compile(*runPattern)
		if err != nil {
			fmt.Fprintf(stderr, "specs: invalid -run regexp %q: %v\n", *runPattern, err)
			return 2
		}
	}

	contract, err := os.Open(*behaviorPath)
	if err != nil {
		fmt.Fprintf(stderr, "specs: requirements: %v\n", err)
		return 2
	}
	requirements, err := ReadRequirements(contract)
	_ = contract.Close()
	if err == nil {
		err = ValidateFeatures(requirements, cfg.Features)
	}
	if err != nil {
		fmt.Fprintf(stderr, "specs: %s: %v\n", *behaviorPath, err)
		return 2
	}

	if cfg.BeforeRun != nil {
		if err := cfg.BeforeRun(context.Background()); err != nil {
			fmt.Fprintf(stderr, "specs: setup: %v\n", err)
			return 2
		}
	}
	if cfg.AfterRun != nil {
		defer func() {
			if err := cfg.AfterRun(); err != nil {
				fmt.Fprintf(stderr, "specs: teardown: %v\n", err)
				if exitCode == 0 {
					exitCode = 2
				}
			}
		}()
	}

	p := newPalette(stdout, *noColor)
	failed := 0
	checks := 0
	var outcomes []ScenarioOutcome[Env]

	for _, feature := range cfg.Features {
		for _, scenario := range feature.Specs {
			if filter != nil && !filter.MatchString(feature.Name+" / "+scenario.Name) {
				continue
			}
			checks += scenario.CheckCount()
			failedStep, results, failures := RunScenario(cfg, scenario)
			oc := ScenarioOutcome[Env]{
				Feature:        feature.Name,
				File:           feature.File,
				Infrastructure: feature.Infrastructure,
				Scenario:       scenario,
				Results:        results,
				Failures:       failures,
				FailedStep:     failedStep,
			}
			outcomes = append(outcomes, oc)
			if len(failures) == 0 {
				continue
			}
			failed++
			printScenarioFailure(stdout, p, oc)
		}
	}

	total := len(outcomes)
	if total == 0 {
		fmt.Fprintln(stdout, p.red("FAIL")+"  No scenarios to run.")
		return 1
	}

	summary := fmt.Sprintf("%d scenarios: %d passed, %d failed · %d checks", total, total-failed, failed, checks)
	if failed == 0 {
		fmt.Fprintln(stdout, p.green(summary))
	} else {
		fmt.Fprintln(stdout, p.red(summary))
	}

	var uncovered []RequirementID
	if *coverage {
		uncovered = printCoverageStyled(stdout, requirements, outcomes, *includeInfra, p)
	}
	if *exportPath != "" {
		if err := WriteUseCasesJSON(*exportPath, outcomes, *includeInfra); err != nil {
			fmt.Fprintf(stderr, "specs: export-use-cases: %v\n", err)
			return 2
		}
		if err := WriteUseCasesMeta(*exportPath, cfg.Replaces); err != nil {
			fmt.Fprintf(stderr, "specs: export-use-cases meta: %v\n", err)
			return 2
		}
	}
	if *strict && len(uncovered) > 0 {
		fmt.Fprintf(stdout, "%s  %d uncovered requirement(s): %s\n",
			p.red("FAIL"), len(uncovered), DescribeRequirements(uncovered))
		return 1
	}
	if failed > 0 {
		return 1
	}
	return 0
}

func printScenarioFailure[Env any](out io.Writer, p palette, oc ScenarioOutcome[Env]) {
	var step Step[Env]
	if oc.FailedStep < len(oc.Scenario.Steps) {
		step = oc.Scenario.Steps[oc.FailedStep]
	}
	reqLabel := DescribeRequirements(step.Requirements)
	if reqLabel != "" {
		fmt.Fprintf(out, "%s  %s · %s / %s\n", p.red("FAIL"), reqLabel, oc.Feature, oc.Scenario.Name)
	} else {
		fmt.Fprintf(out, "%s  %s / %s\n", p.red("FAIL"), oc.Feature, oc.Scenario.Name)
	}

	givenParts := make([]string, 0, len(oc.Scenario.Setups))
	for _, s := range oc.Scenario.Setups {
		if s.Desc != "" {
			givenParts = append(givenParts, s.Desc)
		}
	}
	given := strings.Join(givenParts, "; ")
	if given == "" {
		given = "no fixtures"
	}
	fmt.Fprintf(out, "%sGiven %s\n", stepIndent, given)

	if !step.Request.IsZero() {
		fmt.Fprintf(out, "%sWhen %s\n", stepIndent, step.Request.Summary())
		if step.Request.Body != "" {
			fmt.Fprintf(out, "%sBody %s\n", detailIndent, step.Request.Body)
		}
		if step.Request.Kind == RequestKafka {
			for i, msg := range step.Request.Messages {
				fmt.Fprintf(out, "%sMessage[%d] %s\n", detailIndent, i, formatKafkaPayload(msg.Payload))
			}
		}
		fmt.Fprintf(out, "%sThen %s\n", stepIndent, step.Meaning)
	}
	for _, err := range oc.Failures {
		printMismatch(out, p, err)
	}
	fmt.Fprintln(out)
}

func printMismatch(out io.Writer, p palette, err error) {
	if err == nil {
		return
	}
	if causes, ok := pureJoinCauses(err); ok {
		for _, cause := range causes {
			printMismatch(out, p, cause)
		}
		return
	}
	marker := detailIndent + p.red("✗")
	if !hasMultipleCauses(err) {
		var mismatch Mismatch
		if errors.As(err, &mismatch) {
			fmt.Fprintf(out, "%s %s: %s %s, %s %s\n",
				marker, mismatch.Subject, p.dim("want"), mismatch.Want, p.dim("got"), mismatch.Got)
			return
		}
	}
	fmt.Fprintln(out, marker+" "+strings.ReplaceAll(err.Error(), "\n", "\n"+detailIndent+stepIndent))
}

func pureJoinCauses(err error) ([]error, bool) {
	group, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return nil, false
	}
	causes := group.Unwrap()
	var lines []string
	for _, c := range causes {
		if c != nil {
			lines = append(lines, c.Error())
		}
	}
	if len(lines) == 0 || err.Error() != strings.Join(lines, "\n") {
		return nil, false
	}
	return causes, true
}

func hasMultipleCauses(err error) bool {
	if err == nil {
		return false
	}
	if group, ok := err.(interface{ Unwrap() []error }); ok {
		nonNil := 0
		for _, c := range group.Unwrap() {
			if c != nil {
				nonNil++
				if nonNil > 1 || hasMultipleCauses(c) {
					return true
				}
			}
		}
		return false
	}
	if wrapped := errors.Unwrap(err); wrapped != nil {
		return hasMultipleCauses(wrapped)
	}
	return false
}

type palette struct {
	enabled bool
}

func noPalette() palette { return palette{enabled: false} }

func newPalette(w io.Writer, noColor bool) palette {
	if noColor || os.Getenv("NO_COLOR") != "" || os.Getenv("TERM") == "dumb" {
		return noPalette()
	}
	f, ok := w.(*os.File)
	if !ok {
		return noPalette()
	}
	fi, err := f.Stat()
	if err != nil {
		return noPalette()
	}
	return palette{enabled: fi.Mode()&os.ModeCharDevice != 0}
}

func (p palette) wrap(code, text string) string {
	if !p.enabled {
		return text
	}
	return "\x1b[" + code + "m" + text + "\x1b[0m"
}

func (p palette) red(s string) string    { return p.wrap("31", s) }
func (p palette) green(s string) string  { return p.wrap("32", s) }
func (p palette) yellow(s string) string { return p.wrap("33", s) }
func (p palette) dim(s string) string    { return p.wrap("2", s) }
