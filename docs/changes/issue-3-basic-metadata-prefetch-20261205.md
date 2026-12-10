# Basic Metadata Prefetch

## Goal

Collect and audit dated security names, industry names, and sector memberships for the 2000-2022 source universe independently of minute-bar parsing. Preserve successful raw Tushare responses in the configured request cache so later annual builds can reuse them.

## Execution

Run `minute-history prefetch-basic-metadata --start-year 2000 --end-year 2022 --supervise` with the local TOML configuration. Annual tasks run with the configured bounded worker count. The command reads symbol membership from each source ZIP and resumes from per-year JSONL records. A record is complete only when name, industry, and sector list are all present.

## Outputs

- `report_dir/basic_metadata_prefetch/progress.json` reports overall year progress.
- `report_dir/basic_metadata_prefetch/YEAR/progress.json` reports per-year security counts.
- `report_dir/basic_metadata_prefetch/YEAR/records.jsonl` stores the resolved metadata and raw-cache dependencies by security.
- `report_dir/basic_metadata_prefetch/YEAR/manifest.json` lists missing symbols and completion status.
- Successful raw API responses remain in `annual_cache_dir`.

## Verification

Run the unit suite and verify each annual manifest reports `status=complete` with `securities_missing=0`. Compare every `records.jsonl` security set against the included security members in that year's ZIP. Annual minute output still runs its own date-effective metadata validation before publication.

## Change Record

- Added a resumable independent prefetch command with bounded cross-year concurrency.
- Added request-hash locking for concurrent requests in the same process and unique temporary files for atomic cache writes.
- Added tests for completion, retrying partial records, and preserving the requested security set.
- Switched the local ignored TOML to the user's previously supplied legacy SDK credentials after the new endpoint returned token-expired error 40101. Updated the tracked example URL and kept its token empty.
- Verified the legacy endpoint with one bounded `stock_basic` request before resuming.
- Increased the configured year-level prefetch concurrency from three to four. The supported maximum remains four to limit pressure on the data proxy.
- Verified BaoStock `query_stock_industry(date=...)` coverage for exact historical trading dates and downloaded missing 2006-2015 annual-end snapshots into the shared local archive. The prefetch now reads only a same-date snapshot, checks that `source_update_date <= asof_date`, emits its source classification explicitly, and includes the snapshot hash in each record's dependencies.
- BaoStock returned no rows for sampled 2000-2005 dates. Those years remain incomplete where Tushare also has no dated industry record. No later-year industry is copied backward.
