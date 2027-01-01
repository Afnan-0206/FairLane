package sim

import (
	"fairlane/policy"
	"math"
	"testing"
)

func closeEnough(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func TestStepServiceConservation(t *testing.T) {
	p := policy.NewFIFO()
	server := NewServer(DefaultServerConfig())
	server.Admit(NewRequest("a", "A", 3, 1, 1, 0), p, 0)
	server.Admit(NewRequest("b", "B", 4, 2, 2, 0), p, 0)
	server.Admit(NewRequest("c", "A", 2, 1, 1, 0), p, 0)
	first := server.Step(p, 0)
	if first.TokensInStep != 12 || first.TokensPerTenant["A"] != 7 || first.TokensPerTenant["B"] != 5 ||
		first.WeightedTokensPerTenant["A"] != 9 || first.WeightedTokensPerTenant["B"] != 6 || len(first.Completed) != 2 {
		t.Fatalf("incorrect first-step service: %+v", first)
	}
	second := server.Step(p, first.StepDurationUs)
	if second.TokensInStep != 1 || second.TokensPerTenant["B"] != 1 || second.WeightedTokensPerTenant["B"] != 2 || len(second.Completed) != 1 {
		t.Fatalf("incorrect final decode service: %+v", second)
	}
}

func TestWindowConservationWithWaitingTenant(t *testing.T) {
	cfg := DefaultServerConfig()
	cfg.MaxBatchSize = 1
	s := NewSimulator(cfg, policy.NewFIFO(), 3)
	s.SetTimeWindowUs(1)
	m := s.Run([]*Request{
		NewRequest("a", "A", 8, 1, 1, 0),
		NewRequest("b", "B", 1, 1, 1, 0),
	})
	raw, weighted := map[string]float64{}, map[string]float64{}
	for i, win := range s.windowAllocations {
		sum := 0.0
		for tid, n := range win {
			raw[tid] += n
			weighted[tid] += s.weightedWindowAllocations[i][tid]
			sum += n
		}
		expected := 3.0
		if i == len(s.windowAllocations)-1 {
			expected = 2.0
		}
		if !closeEnough(sum, expected) {
			t.Fatalf("window %d total=%g, want %g", i, sum, expected)
		}
	}
	if !closeEnough(raw["A"], 9) || !closeEnough(raw["B"], 2) || !closeEnough(weighted["A"], 10) || !closeEnough(weighted["B"], 3) {
		t.Fatalf("lost or duplicated service: raw=%v weighted=%v", raw, weighted)
	}
	if _, ok := s.windowAllocations[0]["B"]; !ok || s.windowAllocations[0]["B"] != 0 {
		t.Fatalf("backlogged B missing from first denominator: %v", s.windowAllocations[0])
	}
	if m.TotalTokensServed != 11 || !(m.JainsIndexSliding < 1) || !math.IsInf(m.MaxMinRatioSliding, 1) || !(m.JainsIndexDemandCapped < 1) {
		t.Fatalf("starved tenant incorrectly measured: %+v", m)
	}
	timeTotals := map[string]float64{}
	for _, win := range s.timeWindowAllocs {
		for tid, n := range win {
			timeTotals[tid] += n
		}
	}
	if !closeEnough(timeTotals["A"], 9) || !closeEnough(timeTotals["B"], 2) {
		t.Fatalf("lost time-window service: %v", timeTotals)
	}
}

func TestWindowProportionalBatchSplit(t *testing.T) {
	s := NewSimulator(DefaultServerConfig(), policy.NewFIFO(), 4)
	m := s.Run([]*Request{
		NewRequest("a", "A", 2, 1, 1, 0),
		NewRequest("b", "B", 6, 1, 1, 0),
	})
	if m.TotalTokensServed != 10 || len(s.windowAllocations) != 3 {
		t.Fatalf("bad window count: %+v", m)
	}
	first := s.windowAllocations[0]
	if !closeEnough(first["A"], 1.2) || !closeEnough(first["B"], 2.8) {
		t.Fatalf("nonproportional split %v", first)
	}
	last := s.windowAllocations[2]
	if !closeEnough(last["A"], .6) || !closeEnough(last["B"], 1.4) {
		t.Fatalf("lost overshoot %v", last)
	}
}
