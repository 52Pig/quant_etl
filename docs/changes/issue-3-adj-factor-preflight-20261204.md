# Issue 3: Preflight Adjustment-Factor Coverage

## Problem

Annual parsing found missing exact adjustment factors only when it reached a security. That delayed factor downloads and interrupted parsing late in the run.

## Change

- Added a per-year preflight that streams the actual minute dates from every security member in the source ZIP and checks local factor CSV coverage before parsing.
- Groups missing factors by trade date so one market-wide Tushare `adj_factor` response can serve every affected security for that date.
- Reuses the existing exact-row validation, atomic factor CSV update, response cache, and append-only repair audit.
- Rejects preflight if the year already has staging/checkpoint state or if an affected factor would invalidate an unfinished year's checkpoint.
- No persistent intermediate minute data is created.

## Verification

- `python -m unittest tests.test_minute_history -v`
- `git diff --check`

## Execution Scope

2023 was already in metadata preparation when this preflight was added; it continues with the existing exact on-demand factor repair. The queued 2022–2000 builds will run preflight before each annual parser.
