// FairLane Workbench is a local (loopback only) interactive front end for the
// existing simulator. It does not serve models, contact vendors or persist runs.
package main

import (
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"strconv"
	"time"

	"fairlane/policy"
	"fairlane/sim"
)

//go:embed web/*
var assets embed.FS

type tenantConfig struct {
	Requests   int `json:"requests"`
	Prompt     int `json:"prompt"`
	Decode     int `json:"decode"`
	IntervalMS int `json:"interval_ms"`
}
type experiment struct {
	Seed      int64        `json:"seed"`
	Admission string       `json:"admission"`
	Arrival   string       `json:"arrival"`
	KV        int          `json:"kv"`
	Batch     int          `json:"batch"`
	A         tenantConfig `json:"a"`
	B         tenantConfig `json:"b"`
}
type tenantResult struct {
	Tenant         string   `json:"tenant"`
	Submitted      int      `json:"submitted"`
	Completed      int      `json:"completed"`
	RawTokens      int      `json:"raw_tokens"`
	WeightedTokens int      `json:"weighted_tokens"`
	TTFTMeanMS     *float64 `json:"ttft_mean_ms"`
	TTFTP95MS      *float64 `json:"ttft_p95_ms"`
	LatencyMeanMS  *float64 `json:"latency_mean_ms"`
}
type policyResult struct {
	Policy         string         `json:"policy"`
	Completed      int            `json:"completed"`
	Rejected       int            `json:"rejected"`
	RawTokens      int            `json:"raw_tokens"`
	VirtualSeconds float64        `json:"virtual_seconds"`
	Goodput        *float64       `json:"goodput_tokens_sec"`
	SlidingJain    *float64       `json:"sliding_jain"`
	SlidingRatio   *float64       `json:"sliding_ratio"`
	RatioUnbounded bool           `json:"ratio_unbounded"`
	Tenants        []tenantResult `json:"tenants"`
}
type comparison struct {
	Experiment experiment     `json:"experiment"`
	Policies   []policyResult `json:"policies"`
}

func validRange(v, min, max int) bool { return v >= min && v <= max }
func (e experiment) validate() error {
	if e.Seed < 0 || e.Seed > 1000000 {
		return errors.New("Seed must be an integer from 0 to 1,000,000.")
	}
	if e.Admission != "break" && e.Admission != "skip" {
		return errors.New("Choose break or skip admission.")
	}
	if e.Arrival != "poisson" && e.Arrival != "periodic" {
		return errors.New("Choose Poisson or periodic arrivals.")
	}
	if !validRange(e.KV, 256, 16384) || !validRange(e.Batch, 1, 32) {
		return errors.New("KV capacity must be 256–16,384 and max batch 1–32.")
	}
	for _, r := range []struct {
		label string
		t     tenantConfig
	}{{"A", e.A}, {"B", e.B}} {
		if !validRange(r.t.Requests, 1, 100) || !validRange(r.t.Prompt, 1, 4096) || !validRange(r.t.Decode, 1, 256) || !validRange(r.t.IntervalMS, 1, 1000) {
			return fmt.Errorf("Tenant %s: requests 1–100, prompt tokens 1–4096, decode tokens 1–256, interval 1–1000 ms.", r.label)
		}
		if r.t.Prompt+r.t.Decode > e.KV {
			return fmt.Errorf("Tenant %s: prompt plus decode must fit within selected KV capacity.", r.label)
		}
	}
	return nil
}
func finite(v float64) *float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil
	}
	return &v
}
func metricMS(v float64, n int) *float64 {
	if n == 0 {
		return nil
	}
	return finite(v / 1000)
}
func tenantMetrics(id string, expected int, m *sim.TenantMetrics) tenantResult {
	r := tenantResult{Tenant: id, Submitted: expected}
	if m == nil {
		return r
	}
	r.Completed = m.RequestsCompleted
	r.RawTokens = m.TotalTokensServed
	r.WeightedTokens = m.InputTokensServed + 2*m.OutputTokensServed
	r.TTFTMeanMS = metricMS(m.TTFTUs.Mean, m.TTFTUs.Count)
	r.TTFTP95MS = metricMS(m.TTFTUs.P95, m.TTFTUs.Count)
	r.LatencyMeanMS = metricMS(m.TotalLatencyUs.Mean, m.TotalLatencyUs.Count)
	return r
}
func summarize(m sim.SimulationMetrics, e experiment) policyResult {
	a := tenantMetrics("A", e.A.Requests, m.PerTenant["A"])
	b := tenantMetrics("B", e.B.Requests, m.PerTenant["B"])
	r := policyResult{Policy: m.PolicyName, Completed: m.TotalCompletedReqs, Rejected: m.NeverFitsRejected,
		RawTokens: m.TotalTokensServed, VirtualSeconds: float64(m.TotalVirtualTimeUs) / 1e6, Tenants: []tenantResult{a, b}}
	if m.TotalVirtualTimeUs > 0 {
		r.Goodput = finite(m.GoodputTokensPerSec)
	}
	if a.Completed > 0 && b.Completed > 0 && m.TotalTokensServed > 0 {
		r.SlidingJain = finite(m.JainsIndexSliding)
		r.SlidingRatio = finite(m.MaxMinRatioSliding)
		r.RatioUnbounded = math.IsInf(m.MaxMinRatioSliding, 1)
	}
	return r
}
func compare(e experiment) (comparison, error) {
	if err := e.validate(); err != nil {
		return comparison{}, err
	}
	config := sim.ServerConfig{KVCapacityTokens: e.KV, MaxBatchSize: e.Batch, BaseStepTimeUs: 5000, PerTokenCostUs: 5}
	workloads := []sim.TenantWorkloadConfig{
		{TenantID: "A", RequestCount: e.A.Requests, ArrivalProcess: e.Arrival, MeanIntervalUs: float64(e.A.IntervalMS) * 1000, PromptLengthMin: e.A.Prompt, PromptLengthMax: e.A.Prompt, OutputLengthMin: e.A.Decode, OutputLengthMax: e.A.Decode},
		{TenantID: "B", RequestCount: e.B.Requests, ArrivalProcess: e.Arrival, MeanIntervalUs: float64(e.B.IntervalMS) * 1000, PromptLengthMin: e.B.Prompt, PromptLengthMax: e.B.Prompt, OutputLengthMin: e.B.Decode, OutputLengthMax: e.B.Decode},
	}
	factories := []func() policy.Policy{
		func() policy.Policy { return policy.NewFIFO() },
		func() policy.Policy { return policy.NewRoundRobinUpstream() },
		func() policy.Policy { return policy.NewRoundRobinIdealized() },
		func() policy.Policy { return policy.NewVTC(policy.DefaultVTCConfig()) },
	}
	result := comparison{Experiment: e, Policies: make([]policyResult, 0, len(factories))}
	for _, factory := range factories {
		// Requests are mutated by Run. Generate an independent but identically
		// seeded trace for each policy so comparison never reuses completed objects.
		trace := sim.NewWorkloadGenerator(e.Seed).GenerateTrace(workloads)
		engine := sim.NewSimulator(config, factory(), 1000)
		if e.Admission == "skip" {
			engine.SetAdmissionMode(sim.AdmissionModeSkip)
		}
		result.Policies = append(result.Policies, summarize(engine.Run(trace), e))
	}
	return result, nil
}
func writeJSON(w http.ResponseWriter, status int, data any) {
	// Marshal first: should never emit partial JSON on non-finite values.
	body, err := json.Marshal(data)
	if err != nil {
		status = http.StatusInternalServerError
		body = []byte(`{"error":"Could not encode results."}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
func problem(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
func handler() http.Handler {
	slots := make(chan struct{}, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/compare", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Allow", "POST")
		problem(w, http.StatusMethodNotAllowed, "Use POST.")
	})
	mux.HandleFunc("POST /api/compare", func(w http.ResponseWriter, r *http.Request) {
		media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || media != "application/json" {
			problem(w, http.StatusUnsupportedMediaType, "Send application/json.")
			return
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
		decoder.DisallowUnknownFields()
		var cfg experiment
		if err := decoder.Decode(&cfg); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				problem(w, http.StatusRequestEntityTooLarge, "Request too large.")
				return
			}
			problem(w, http.StatusBadRequest, "Invalid JSON or unsupported fields.")
			return
		}
		var trailing any
		if err := decoder.Decode(&trailing); err != io.EOF {
			problem(w, http.StatusBadRequest, "Only one JSON object is allowed.")
			return
		}
		if err := cfg.validate(); err != nil {
			problem(w, http.StatusBadRequest, err.Error())
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			problem(w, http.StatusTooManyRequests, "A comparison is already running. Try again shortly.")
			return
		}
		data, err := compare(cfg)
		if err != nil {
			problem(w, http.StatusBadRequest, err.Error())
			return
		}
		if r.Context().Err() != nil {
			return
		}
		writeJSON(w, http.StatusOK, data)
	})
	for route, file := range map[string]string{"/": "index.html", "/styles.css": "styles.css", "/app.js": "app.js"} {
		mux.HandleFunc("GET "+route, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != route {
				http.NotFound(w, r)
				return
			}
			content, err := assets.ReadFile("web/" + file)
			if err != nil {
				http.NotFound(w, r)
				return
			}
			switch file {
			case "index.html":
				w.Header().Set("Content-Type", "text/html; charset=utf-8")
			case "styles.css":
				w.Header().Set("Content-Type", "text/css; charset=utf-8")
			case "app.js":
				w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
			}
			_, _ = w.Write(content)
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
		mux.ServeHTTP(w, r)
	})
}
func runLocal() {
	port := flag.Int("port", 8080, "local HTTP port")
	flag.Parse()
	if !validRange(*port, 1024, 65535) {
		log.Fatal("port must be 1024–65535")
	}
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(*port))
	srv := &http.Server{Addr: addr, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 30 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			host, _, err := net.SplitHostPort(r.Host)
			if err != nil {
				host = r.Host
			}
			if host != "localhost" && host != "127.0.0.1" {
				http.Error(w, "Local requests only.", http.StatusForbidden)
				return
			}
			handlerOnce.ServeHTTP(w, r)
		})}
	fmt.Printf("FairLane Workbench · http://%s\n", addr)
	log.Fatal(srv.ListenAndServe())
}

var handlerOnce = handler()
