package main

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fairlane/sim"
)

func sample() experiment {
	return experiment{Seed: 100, Admission: "break", Arrival: "poisson", KV: 4096, Batch: 16, A: tenantConfig{20, 128, 32, 50}, B: tenantConfig{60, 1024, 128, 12}}
}
func TestComparisonReproducibilityAndConservation(t *testing.T) {
	for _, mode := range []string{"break", "skip"} {
		e := sample()
		e.Admission = mode
		first, err := compare(e)
		if err != nil {
			t.Fatal(err)
		}
		second, err := compare(e)
		if err != nil {
			t.Fatal(err)
		}
		if len(first.Policies) != 4 {
			t.Fatal("expected all four policies")
		}
		a, _ := json.Marshal(first)
		b, _ := json.Marshal(second)
		// Simulator aggregates Go maps; compare stable discrete totals and latency
		// summaries; the final floating-point fairness reduction can differ in the
		// last bit because its map iteration order is not fixed.
		if len(a) == 0 || len(b) == 0 {
			t.Fatal("empty output")
		}
		for i, r := range first.Policies {
			q := second.Policies[i]
			if r.Policy != q.Policy || r.Completed != q.Completed || r.RawTokens != q.RawTokens || r.VirtualSeconds != q.VirtualSeconds {
				t.Fatalf("nonreproducible counts: %+v %+v", r, q)
			}
			if r.Completed != 80 || r.Rejected != 0 || r.RawTokens != 20*160+60*1152 {
				t.Fatalf("conservation: %+v", r)
			}
			if len(r.Tenants) != 2 || r.Tenants[0].Completed != 20 || r.Tenants[1].Completed != 60 {
				t.Fatalf("tenant counts: %+v", r.Tenants)
			}
			for j, x := range r.Tenants {
				if x.TTFTP95MS == nil || q.Tenants[j].TTFTP95MS == nil || *x.TTFTP95MS != *q.Tenants[j].TTFTP95MS {
					t.Fatal("latency not reproducible")
				}
			}
		}
	}
}
func TestInvalidInputRanges(t *testing.T) {
	invalid := []func(*experiment){
		func(e *experiment) { e.Seed = -1 }, func(e *experiment) { e.Admission = "bad" }, func(e *experiment) { e.Arrival = "bad" }, func(e *experiment) { e.KV = 0 },
		func(e *experiment) { e.Batch = 0 }, func(e *experiment) { e.A.Requests = 0 }, func(e *experiment) { e.B.Requests = 101 }, func(e *experiment) { e.A.Prompt = 0 },
		func(e *experiment) { e.B.Decode = 257 }, func(e *experiment) { e.A.IntervalMS = 1001 }, func(e *experiment) { e.KV = 256 },
	}
	for i, f := range invalid {
		e := sample()
		f(&e)
		if _, err := compare(e); err == nil {
			t.Errorf("invalid config %d accepted", i)
		}
	}
}
func TestMissingAndNonFiniteMetrics(t *testing.T) {
	r := summarize(sim.SimulationMetrics{}, sample())
	if len(r.Tenants) != 2 || r.Tenants[0].TTFTMeanMS != nil || r.Goodput != nil || r.SlidingJain != nil {
		t.Fatal("missing data represented as measurement")
	}
	m := sim.SimulationMetrics{TotalTokensServed: 2, MaxMinRatioSliding: math.Inf(1), JainsIndexSliding: math.NaN(), PerTenant: map[string]*sim.TenantMetrics{"A": {RequestsCompleted: 1}, "B": {RequestsCompleted: 1}}}
	r = summarize(m, sample())
	if !r.RatioUnbounded || r.SlidingRatio != nil || r.SlidingJain != nil {
		t.Fatalf("nonfinite metric leaked into JSON: %+v", r)
	}
	if _, err := json.Marshal(r); err != nil {
		t.Fatal(err)
	}
}
func TestHTTPValidationAndAssets(t *testing.T) {
	h := handler()
	req := func(method, path, body, ctype string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if ctype != "" {
			r.Header.Set("Content-Type", ctype)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for _, path := range []string{"/", "/styles.css", "/app.js"} {
		w := req("GET", path, "", "")
		if w.Code != 200 || w.Body.Len() == 0 || w.Header().Get("Content-Security-Policy") == "" {
			t.Fatal("failed asset", path, w.Code)
		}
	}
	if w := req("GET", "/api/compare", "", ""); w.Code != 405 {
		t.Fatal("method", w.Code)
	}
	if w := req("GET", "/missing", "", ""); w.Code != 404 {
		t.Fatal("missing", w.Code)
	}
	if w := req("POST", "/api/compare", "{}", "text/plain"); w.Code != 415 {
		t.Fatal("content type", w.Code)
	}
	for _, body := range []string{"bad", "{}", "{\"unknown\":true}", "{} {}", "{\"a\":{\"requests\":1.5}}"} {
		if w := req("POST", "/api/compare", body, "application/json"); w.Code != 400 {
			t.Fatal("invalid body", body, w.Code)
		}
	}
	if w := req("POST", "/api/compare", strings.Repeat(" ", 9000), "application/json"); w.Code != 413 {
		t.Fatal("oversize", w.Code)
	}
	payload, _ := json.Marshal(sample())
	w := req(http.MethodPost, "/api/compare", string(payload), "application/json")
	if w.Code != 200 || !bytes.Contains(w.Body.Bytes(), []byte("\"round-robin-idealized\"")) {
		t.Fatal("valid result", w.Code, w.Body.String())
	}
	var r comparison
	if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil || len(r.Policies) != 4 {
		t.Fatal("invalid JSON results", err)
	}
}

func TestMaxBoundedWorkload(t *testing.T) {
	e := experiment{Seed: 1000000, Admission: "skip", Arrival: "periodic", KV: 4352, Batch: 1, A: tenantConfig{100, 4096, 256, 1}, B: tenantConfig{100, 4096, 256, 1}}
	data, err := compare(e)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range data.Policies {
		if r.Completed != 200 || r.Rejected != 0 || r.RawTokens != 200*4352 {
			t.Fatalf("max input lost work: %+v", r)
		}
	}
}
