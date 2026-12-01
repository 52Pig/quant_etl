# Repository Instructions

- Put each task in its own directory under `src/modules/<domain>/<task>/` and register
  it in `cli.TASKS`. Keep business rules out of the shared CLI. Extract common
  helpers only after multiple tasks actually need them.
- Use one local configuration, with task sections under `tasks.<task_name>` and
  shared credentials at the root. Commit only its sanitized example.
- Develop on a task branch and reference its issue with `Refs #N` in commits.
  Include verification in PRs; use `Closes #N` only for a complete solution.

- Treat all configured market-data inputs as immutable.
- Never publish partial output. Use staging, complete validation, then atomic rename.
- Reject conflicting duplicate facts; do not silently choose a value.
- Preserve decimal factor text unless a documented normalization requires otherwise.
- Add focused tests for every new data-quality or source-selection rule.
- Long-running jobs require bounded progress reporting and cleanup on failure.
- Do not commit market datasets, credentials, generated manifests or local paths
  beyond the checked-in example configuration.
