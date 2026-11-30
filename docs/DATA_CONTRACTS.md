# Data Contracts

## Baseline CSV

Required columns: `code`, `date`, `adj_factor`. Extra columns are ignored.
Dates must be `YYYYMMDD` and no later than the configured cutoff. Codes are six
digits plus `.SZ`, `.SH` or `.BJ`. Factors must be positive finite numbers.
Short numeric portions with a valid exchange suffix are left-padded to six
digits and recorded in the run manifest; no other code repair is permitted.
If such a repaired short code collides with a canonical six-digit code in the
same snapshot, the canonical row wins and both values are recorded in the
manifest. Two conflicting canonical rows fail the run.

The row `code` is authoritative. A misleading filename does not reassign rows.
Legacy `T` plus five-digit exchange codes are retained as separate historical
securities; they are never guessed or merged into a later six-digit code.

## Snapshot ZIP

The ZIP filename is `YYYY-MM-DD.zip`; it contains exactly one GB18030 CSV. Each
row's `date` must equal the archive date. A code may occur once per snapshot.

## Output CSV

UTF-8, LF line endings, columns `code,date,adj_factor`. One file per code. Dates
are sorted and unique. Original decimal text is retained to avoid needless
precision churn.
