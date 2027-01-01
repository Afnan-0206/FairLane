# Accounting v2 — seeded remeasurement

This is a separate simulated remeasurement following the correction to token
service records and fairness-window denominators. The original README tables,
pre-registration records and methodology disclosures remain unchanged. Do not
compare Jain values across definitions as if they were improvements in scheduling.

## Reproduction

Linux amd64, Go 1.27.0, base master commit 872664c with the proposed accounting-v2
patch; no external LLM or GPU. Build each executable in the source checkout
with `go build -o /path/to/isolated/run/noisy ./cmd/exp_noisy_neighbor` (likewise
`heterogeneous` and `phase2a`); run from an empty disposable output directory.
Each command uses its existing 30-seed configuration (noisy seeds 100–129;
heterogeneous and phase2a start at 200). The files are unedited command output
captured in that directory; JSON and other generated files never overwrite
historical artifacts.

- [Noisy-neighbor stdout](noisy-neighbor.txt): FIFO mean Jain 0.541,
  round robin 0.738, default VTC 0.864, under the new service definition.
- [Heterogeneous stdout](heterogeneous.txt): weighted chat share FIFO 23.2%,
  upstream RR 33.9%, idealized RR 5.7%, VTC 50.0% (rounded).
- [Phase 2a stdout](phase2a.txt): **one or more pre-existing acceptance criteria
  failed**. The no-lift returning-tenant first-5s share was 69.9%, below the 70.0%
  threshold. No threshold or hypothesis was changed. The process exited
  successfully, not the entire acceptance matrix.

The changes correct observed service accounting, not policy decisions in the
simulator. The tests verify raw and weighted conservation, simultaneous
completion, proportional boundary splitting, final partial windows, and
including unserved-but-backlogged tenants. Benchmark results do not establish
production fairness or GPU performance.
