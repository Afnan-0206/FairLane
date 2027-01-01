package main

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"runtime/debug"
	"strings"
)

type acceptanceCriterion struct {
	Name             string `json:"name"`
	ObservedDisplay  string `json:"observed_display"`
	ThresholdDisplay string `json:"threshold_display"`
	Passed           bool   `json:"passed"`
}
type acceptanceReport struct {
	SchemaVersion      int                   `json:"schema_version"`
	MeasurementVersion string                `json:"measurement_version"`
	SourceRevision     string                `json:"source_revision"`
	Seeds              []int64               `json:"seeds"`
	ExecutionCompleted bool                  `json:"execution_completed"`
	Status             string                `json:"status"`
	Criteria           []acceptanceCriterion `json:"criteria"`
}

var nonFiniteDisplay = regexp.MustCompile(`(?i)(\bNaN\b|[+-]?\bInf(?:inity)?\b)`)

func criterionPassed(c CriteriaCheck) bool {
	return c.Passed && strings.TrimSpace(c.Name) != "" &&
		strings.TrimSpace(c.Observed) != "" && strings.TrimSpace(c.Threshold) != "" &&
		!nonFiniteDisplay.MatchString(c.Observed)
}
func newAcceptanceReport(checks []CriteriaCheck, seeds []int64, revision string) acceptanceReport {
	r := acceptanceReport{SchemaVersion: 1, MeasurementVersion: "phase2a-fix3-accounting-v2",
		SourceRevision: revision, Seeds: append([]int64{}, seeds...), ExecutionCompleted: true,
		Status: "passed", Criteria: make([]acceptanceCriterion, 0, len(checks))}
	if len(checks) == 0 {
		r.Status = "failed"
	}
	for _, c := range checks {
		passed := criterionPassed(c)
		if !passed {
			r.Status = "failed"
		}
		r.Criteria = append(r.Criteria, acceptanceCriterion{Name: c.Name, ObservedDisplay: c.Observed, ThresholdDisplay: c.Threshold, Passed: passed})
	}
	return r
}

func sourceRevision() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	rev, dirty := "", false
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" {
			rev = s.Value
		}
		if s.Key == "vcs.modified" && s.Value == "true" {
			dirty = true
		}
	}
	if rev == "" {
		return "unknown"
	}
	if dirty {
		return rev + "+dirty"
	}
	return rev
}

func writeAcceptanceReport(path string, r acceptanceReport) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if err != nil {
		return fmt.Errorf("create %s (existing files are preserved): %w", path, err)
	}
	_, writeErr := f.Write(append(data, '\n'))
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}
func acceptanceExitCode(r acceptanceReport, strict bool) int {
	if strict && r.Status != "passed" {
		return 1
	}
	return 0
}
