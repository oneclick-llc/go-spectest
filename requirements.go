package spectest

import (
	"bufio"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
	"text/tabwriter"
)

// Requirement represents one numbered behavior clause parsed from behavior.md.
type Requirement struct {
	ID   RequirementID
	Text string
}

var requirementLine = regexp.MustCompile(`^([A-Z]+-[0-9][0-9.]*)\.\s+(.+)$`)

// ReadRequirements parses numbered requirements from a behavior.md Markdown stream.
// Section headings ("## PREFIX-1. ...") must use top-level IDs, act as valid parents
// for nested clauses, and are omitted from the returned slice so they do not require
// direct coverage.
func ReadRequirements(r io.Reader) ([]Requirement, error) {
	var requirements []Requirement
	seen := map[RequirementID]int{}
	scanner := bufio.NewScanner(r)
	line := 0
	for scanner.Scan() {
		line++
		text, heading := strings.CutPrefix(scanner.Text(), "## ")
		match := requirementLine.FindStringSubmatch(text)
		if match == nil {
			continue
		}
		id, err := ParseRequirementID(match[1])
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if previous, exists := seen[id]; exists {
			return nil, fmt.Errorf("line %d: duplicate requirement %s (first at line %d)", line, id, previous)
		}
		seen[id] = line
		if heading {
			if strings.Contains(string(id), ".") {
				return nil, fmt.Errorf("line %d: section heading %s needs a top-level ID", line, id)
			}
			continue
		}
		requirements = append(requirements, Requirement{ID: id, Text: match[2]})
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(requirements) == 0 {
		return nil, fmt.Errorf("no numbered requirements found")
	}
	for _, clause := range requirements {
		id := string(clause.ID)
		if dot := strings.LastIndexByte(id, '.'); dot >= 0 {
			parent := RequirementID(id[:dot])
			if _, exists := seen[parent]; !exists {
				return nil, fmt.Errorf("line %d: requirement %s has no parent %s", seen[clause.ID], id, parent)
			}
		}
	}
	return requirements, nil
}

// ValidateFeatures checks scenario structure and Covers references against requirements.
// Business features allow at most one When step per scenario and require non-empty Covers.
// Infrastructure features allow multi-step scenarios and optional Covers (validated if set).
func ValidateFeatures[Env any](reqs []Requirement, features []Feature[Env]) error {
	known := make(map[RequirementID]bool, len(reqs))
	for _, req := range reqs {
		known[req.ID] = true
	}
	for _, feature := range features {
		for _, scenario := range feature.Specs {
			if !feature.Infrastructure && len(scenario.Steps) > 1 {
				return fmt.Errorf("%s / %s: business specs allow one When request, got %d",
					feature.Name, scenario.Name, len(scenario.Steps))
			}
			for _, step := range scenario.Steps {
				if !feature.Infrastructure && len(step.Requirements) == 0 {
					return fmt.Errorf("%s / %s: missing Covers requirements", feature.Name, scenario.Name)
				}
				for _, id := range step.Requirements {
					if !known[id] {
						return fmt.Errorf("%s / %s: unknown requirement %q", feature.Name, scenario.Name, id)
					}
				}
			}
		}
	}
	return nil
}

// ScenarioOutcome holds the execution results and any check failures for one scenario.
type ScenarioOutcome[Env any] struct {
	Feature        string
	File           string
	Infrastructure bool
	Scenario       Spec[Env]
	Results        []StepResult
	Failures       []error
	FailedStep     int
}

// PrintCoverage prints the requirement coverage table and returns uncovered requirement IDs.
// Infrastructure outcomes are excluded unless includeInfrastructure is true.
func PrintCoverage[Env any](out io.Writer, reqs []Requirement, outcomes []ScenarioOutcome[Env], includeInfrastructure bool) []RequirementID {
	return printCoverageStyled(out, reqs, outcomes, includeInfrastructure, noPalette())
}

func printCoverageStyled[Env any](out io.Writer, reqs []Requirement, outcomes []ScenarioOutcome[Env], includeInfrastructure bool, p palette) []RequirementID {
	fmt.Fprintln(out, "\nRequirement coverage (PASS does not establish completeness):")
	writer := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(writer, "REQUIREMENT\tSTATE\tSCENARIO\tTHEN")
	var uncovered []RequirementID
	for _, req := range reqs {
		linked := false
		for _, oc := range outcomes {
			if oc.Infrastructure && !includeInfrastructure {
				continue
			}
			for _, step := range oc.Scenario.Steps {
				if !slices.Contains(step.Requirements, req.ID) {
					continue
				}
				linked = true
				state := p.green("PASS")
				if len(oc.Failures) > 0 {
					state = p.red("FAIL")
				}
				fmt.Fprintf(writer, "%s\t%s\t%s / %s\t%s\n", req.ID, state, oc.Feature, oc.Scenario.Name, step.Meaning)
			}
		}
		if !linked {
			uncovered = append(uncovered, req.ID)
			fmt.Fprintf(writer, "%s\t%s\t(no linked scenario)\t%s\n", req.ID, p.yellow("NONE"), req.Text)
		}
	}
	_ = writer.Flush()
	return uncovered
}

// DescribeRequirements formats requirement IDs as a comma-separated list.
func DescribeRequirements(ids []RequirementID) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = string(id)
	}
	return strings.Join(parts, ", ")
}
