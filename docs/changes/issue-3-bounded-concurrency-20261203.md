# Issue 3 Change Record: Bounded Request Concurrency

Date: 2026-12-03

## Changes

- Added configurable `market_daily_workers` (default 2) for independent date-batched `daily`, `daily_basic`, and supplemental valuation requests.
- Use a bounded submission window so completed responses are validated and merged as work finishes instead of retaining a full year's unprocessed payloads.
- Keep row identity, trade-date, response-limit, coverage, cache provenance, and progress checks in the owning thread. Existing request hashes and successful cache files are reused.
- Enabled independent annual builds through `allow_parallel_years`; each year retains its own disk reserve and acceptance report.
- Raised Decimal computation precision from 40 to 80 after the independent price replay caught a half-tick rounding error in `003009.SZ` on `2025-10-31 09:49` (`53.57125` must round to `53.5713`). Added a regression test; the stopped 2025 build must be rerun with the corrected precision.
- Added annual minute-build checkpoints every 10 completed securities. The fixed `.YEAR.staging` directory and `build-checkpoint.json` record committed output/report offsets, completed-code prefix, counters, and source dependency signature. A restart verifies the signature and truncates uncommitted tails before continuing.
- Failed builds preserve their checkpointed staging output. Existing published year directories are still rejected rather than modified.
- Canonicalized dependency and supplemental-status ordering in the resume signature. Bounded parallel requests can finish in different orders on a retry even when their cached responses are identical; ordering no longer causes a false input-change rejection.

## Verification

- Python compile passed.
- 61 unit tests passed, including checkpoint tail truncation, stable signatures across parallel completion orders, configured decimal caps, and half-tick price rounding/replay bounds.
- `git diff --check` passed.

## Runtime

The 2025 progress report is in its annual report directory. Run logs are build-resume-20261203.stdout.log and build-resume-20261203.stderr.log.
