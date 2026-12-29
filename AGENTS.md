# Repository Instructions

## Layout and configuration

- Put each task under `src/modules/<domain>/<task>/`, with one main business
  script for small tasks. Register its `main(argv)` in `modules.cli.TASKS`.
  Keep business rules out of the shared CLI. Extract helpers only when multiple
  actual tasks need them.
- Maintain one local `config/quant_etl.toml`: task settings under `tasks.<name>`
  and shared credentials at the root. Commit only the structurally matching
  `config/quant_etl.example.toml`, with secrets empty.
- Declare runtime dependencies once in `pyproject.toml`; `requirements.txt`
  installs this project. Do not add unused third-party libraries.
- Configuration is TOML-only. Do not restore JSON configuration templates or
  JSON fallback loaders. JSON manifests and command output are data contracts,
  not configuration files.

## Data integrity and operations

- Keep new generated ranking artifacts under this repository’s ignored `output/rank/`. Read other projects’ versioned inputs without modifying them. See [handoff rules](docs/architecture/project-boundaries.md).

- Treat configured inputs as immutable. Preserve decimal factor text, compare
  conflicting facts precisely, and never silently choose a conflicting value.
- Use temporary staging, complete validation and atomic publication. Do not
  create permanent intermediate datasets or automatic backups.
- Reject existing output rather than overwriting it without a defined strategy.
- Add focused tests for new data-quality and source-selection rules.
- Bound loops, retries and waits. Long tasks need a timeout strategy, progress
  logging and known process ownership. On failure/cancellation, verify whether
  the actual process stopped; clean up only confirmed task-owned resources.
- Do not commit datasets, credentials, generated manifests or local paths beyond
  the checked-in example configuration.

## Changes, issues and documentation

- Never modify main directly. Use a task branch and `Refs #N` in commits.
  Include solution and verification evidence in PRs; `Closes #N` is only for
  complete solutions and closes the issue after merging to the default branch.
- Every code change must update `CHANGELOG.md` and its task record at
  `docs/changes/issue-N.md` in the same commit. Record motivation, affected
  modules, config/interface/data impact, actual verification and open limits.
  Reference earlier commits where useful; do not fabricate the current
  commit's self-referential hash before it exists.
- Put shared architecture under `docs/architecture/`, task manuals/contracts
  under `docs/tasks/<domain>/<task>/`, and each execution plan under that
  task's `plans/issue-N-<purpose>.md`. Use descriptive lowercase kebab-case
  filenames; domain/task directory names mirror source module names.
- Do not overwrite one task's plan for a different issue. Maintain the shared
  `docs/README.md` index and update links when adding or moving documents.
- Keep README deployment steps, task runbooks/contracts/plans and architecture
  consistent with implementation. Update data flow and call graphs when
  relationships change.
- Verify documented installation with a clean virtual environment when changing
  packaging/setup. Distinguish configured CI coverage from observed results.
- Do not claim CSV structure checks prove trading-calendar completeness or
  external-provider parity. Record remaining business checks explicitly.
