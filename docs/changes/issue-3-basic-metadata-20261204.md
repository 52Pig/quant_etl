# Issue 3: Require Basic Security Metadata Before Annual Release

## Problem

The annual acceptance check verified minute bars, source arithmetic, hashes, and coverage, but did not reject records missing the security name, SW level-one industry, or industry classification list. The 2024 output was published with those fields incomplete.

## Change

- The annual validator counts missing `name`, `industry_name`, and non-empty `sector_list` values and fails strict validation when any are missing.
- Annual builds apply the existing local snapshot and dated Tushare metadata repair to the staging directory before publication. Incomplete metadata leaves the year in staging with its checkpoint.
- Tushare 429/5xx and proxy-pool failures from `namechange`, `stock_basic`, and `index_member_all` are recorded as provider-unavailable states so they do not abort minute parsing. Failed responses are never cached as valid empty results.
- The request layer opens a per-API cooldown after bounded transient retries, preventing repeated calls to an exhausted proxy pool. The duration is configured by `provider_cooldown_seconds`.
- Schema-valid successful empty history responses are reused from the request-hash cache across years, reducing repeated requests for securities with no name-change or industry-membership rows.
- Metadata repair checkpoints every 250 records in the active daily JSONL file, resumes the validated temporary prefix, and skips already complete files by hash. Published output files are still replaced atomically per day.
- The runbook and field contract now identify all three values as required for annual acceptance.

## Verification

- `python -m unittest tests.test_minute_history -v`
- `python -m compileall -q src/modules/data_source/minute_history`
- `git diff --check`

## Existing 2024 Output

The published 2024 year is being repaired with the same local-reference and dated Tushare workflow. Acceptance is valid only after strict read-back validation reports all three metadata fields complete.
