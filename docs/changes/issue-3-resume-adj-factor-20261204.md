# Issue 3: Resume After Exact Adjustment-Factor Repairs

## Problem

When an exact Tushare `adj_factor` response repaired a missing date for a security that had not yet been committed, the response cache was added to the annual metadata manifest. That changed the annual resume signature and rejected an otherwise valid committed prefix. The 2024 run had committed 5,420 securities before this happened.

## Change

- Exclude only `adj_factor` response-cache dependencies from the annual global resume signature. Daily market and feature responses remain part of the signature.
- Validate the exact historical-factor CSV hash for every committed security before resuming. A changed factor for a completed security still blocks resume.
- Permit a signature migration only when its audit record matches the old and new signatures and the exact committed prefix. Update the checkpoint signature only after committed factor hashes pass.
- Added tests for mutable adjustment-factor cache responses, migration validation, and rejection when a committed factor changes.

## Verification

- `python -m unittest tests.test_minute_history -v`
- `git diff --check`

## 2024 Checkpoint

The preserved checkpoint contains 5,420 committed securities through `873806.BJ`. All 5,420 current factor CSV hashes match the checkpoint. The uncommitted suffix will be resumed from this checkpoint; no staging data is deleted.
