# Architecture

Each small data-processing task owns one business module. The shared CLI only
selects a task; it contains no market-data rules. This keeps future tasks out of
the adjustment-factor implementation without splitting every task into scripts.

```text
src/modules/
  __main__.py                 python -m modules
  cli.py                      explicit task registry and dispatch
  data_source/
    adjustment_factor/
      pipeline.py            read, merge, validate and publish this data product
tests/
  test_adjustment_factors.py  data-quality regressions
  test_cli.py                 task dispatch and compatibility
config/
  quant_etl.json              one local configuration (Git-ignored)
  quant_etl.example.json      same structure, empty credentials
```

Register each new task in `cli.TASKS`, add its directory and focused tests, and put
its configuration under `tasks.<task_name>` in the same JSON. Shared credentials
stay at the root. Extract common helpers only when multiple real tasks need
them. Each task exposes `main(argv)` and callable build/validation functions.

The adjustment-factor task reads paths, date boundaries, encodings, file patterns
and execution limits from `tasks.adjustment_factors`. The loader and CLI retain
compatibility with the previously documented layout and commands. Code
reorganization does not require regenerating data.

Sources remain immutable. Staging exists only during a build, is renamed on
success and removed on failure. No permanent intermediate dataset is required.
The manifest records input hashes and per-security coverage. Credentials are
excluded from Git and the manifest.

## Issue-to-code traceability

1. Develop issue #N on `codex/issue-N-<description>`, not `main`.
2. Include `Refs #N` in commits so GitHub links the commits to the issue.
3. Open a PR against the default branch. Describe the solution and verification,
   and put `Closes #N` in the body for a complete solution. Use `Refs #N` for
   partial work.
4. GitHub closes the issue through that closing keyword when the PR is merged
   into the default branch. Pushing a branch alone does not close it.

The issue defines requirements and acceptance. The PR presents changes and
verification evidence; the manifest records the actual data run.
