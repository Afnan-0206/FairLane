# Phase 2a acceptance reports

The default command prints the existing 30-seed research matrix. Completing execution does not mean every acceptance check passed. The final line now displays the acceptance status explicitly.

From the repository root, to save an additional acceptance report without overwriting prior artifacts:

```sh
go run ./cmd/exp_phase2a --report ./phase2a-new.json
go run ./cmd/exp_phase2a --strict --report ./phase2a-strict-new.json
```

Use new filenames; existing report files are never modified. Strict mode returns exit status 1 for failed acceptance (the report is still written). Invalid arguments or report write failure return 2. With `go run`, Go may wrap a child process's exit code; build the executable directly for exact exit-code handling.

JSON includes the schema and measurement label, source revision when available, seeds, execution completion, acceptance status, criteria and the existing formatted observed/threshold strings. These strings are display values, not full-precision measurements. Empty or nonfinite observed metrics cannot count as passed.

This is a reporting change only: no hypotheses, thresholds, workload, scheduling semantics or historical artifacts were changed. The existing accounting-v2 result can legitimately fail a preregistered criterion.
