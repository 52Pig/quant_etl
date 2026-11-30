# Execution Plan

## Objective

Build `D:\BaiduNetdiskDownload\复权\历史全量复权因子` as an independent,
validated per-symbol dataset. Preserve historical rows through 2025-08-22 and
append market snapshots after that date through 2026-11-30.
Symbols first appearing after the cutoff receive newly created per-symbol CSV
files beginning on their first snapshot date.

## Inputs

- Baseline: `复权因子-8月24\复权因子\*.csv`
- Daily snapshots: dated ZIP archives below `复权因子`
- Local configuration: `config/quant_etl.json` (Git-ignored)
- Sanitized template: `config/quant_etl.example.json` (committed)

## Controls

1. Treat sources as read-only.
2. Validate archive CRC, schema, row date, positive factor, code format and
   per-snapshot code uniqueness.
3. Derive symbol ownership from each row's `code`, never from a baseline file
   name alone.
4. Merge identical duplicate code/date rows; fail on conflicting values.
5. Resolve duplicate archive dates only when exactly one archive resides in the
   year-month directory matching its own date. Record rejected paths.
6. Write a PID-scoped staging directory, validate all output, then atomically
   publish. Remove staging on failure.
7. Write input hashes, coverage and per-symbol statistics to `manifest.json`.

## Acceptance

- Every output CSV has exactly `code,date,adj_factor`.
- Filename equals every row's code.
- Dates are unique and strictly increasing.
- Factors are finite and positive.
- At least one active symbol reaches 2026-11-30.
- No source file is changed.
