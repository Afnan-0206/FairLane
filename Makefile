.PHONY: all test exp-noisy-neighbor exp-heterogeneous diagnose clean workbench

GO ?= go
PYTHON ?= python

all: test

test:
	$(GO) test -v ./...

workbench:
	$(GO) run ./cmd/workbench

exp-noisy-neighbor:
	$(GO) run ./cmd/exp_noisy_neighbor
	$(PYTHON) ./analysis/plot_noisy_neighbor.py
	$(PYTHON) ./analysis/plot_counters_over_time.py

exp-heterogeneous:
	$(GO) run ./cmd/exp_heterogeneous
	$(PYTHON) ./analysis/plot_heterogeneous.py

diagnose:
	$(GO) run ./cmd/diagnose

exp-phase2a:
	$(GO) run ./cmd/exp_phase2a

clean:
	rm -rf experiments/results/*.json experiments/results/*.png

