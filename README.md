# quant_etl

Audited ETL pipelines for quantitative market data. The first pipeline builds
per-symbol full-history adjustment-factor CSV files from a historical baseline
and dated market-wide snapshots.

The project never edits source data. It writes to a staging directory, validates
the complete result, records source hashes and statistics, and atomically
publishes only after all checks pass.

```powershell
python -m quant_etl build-adjustment-factors --config config/adjustment_factors.json
python -m quant_etl validate-adjustment-factors --output "D:\BaiduNetdiskDownload\复权\历史全量复权因子"
```

See `docs/RUNBOOK.md` for operational details.
