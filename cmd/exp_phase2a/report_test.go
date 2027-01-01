package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestAcceptanceReport(t *testing.T) {
	for _, tc := range []struct {
		name   string
		checks []CriteriaCheck
		want   string
	}{
		{"pass", []CriteriaCheck{{"valid", true, "80%", "≥ 70%"}}, "passed"},
		{"fail", []CriteriaCheck{{"threshold", false, "69.9%", "≥ 70%"}}, "failed"},
		{"empty", nil, "failed"},
		{"invalid", []CriteriaCheck{{"NaN", true, "NaN%", "≥ 70%"}}, "failed"},
		{"missing", []CriteriaCheck{{"empty", true, "", "≥ 70%"}}, "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newAcceptanceReport(tc.checks, []int64{200, 201}, "abc")
			if r.Status != tc.want || !r.ExecutionCompleted || r.SchemaVersion != 1 || len(r.Seeds) != 2 || r.SourceRevision != "abc" {
				t.Fatalf("%+v", r)
			}
			if acceptanceExitCode(r, false) != 0 || ((acceptanceExitCode(r, true) == 0) != (tc.want == "passed")) {
				t.Fatal("bad exit status")
			}
			if len(r.Criteria) != len(tc.checks) {
				t.Fatal("missing criteria")
			}
			data, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			var result acceptanceReport
			if err = json.Unmarshal(data, &result); err != nil || result.Status != tc.want {
				t.Fatal(err, result)
			}
		})
	}
}

func TestAcceptanceReportPreservesExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "report.json")
	r := newAcceptanceReport([]CriteriaCheck{{"test", true, "1", "1"}}, []int64{200}, "abc")
	if err := writeAcceptanceReport(path, r); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeAcceptanceReport(path, r); err == nil {
		t.Fatal("overwrote an existing report")
	}
	after, err := os.ReadFile(path)
	if err != nil || string(before) != string(after) {
		t.Fatal("report changed", err)
	}
}
