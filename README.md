# quant_etl

Audited ETL pipelines for quantitative market data. The first pipeline builds
per-symbol full-history adjustment-factor CSV files from a historical baseline
and dated market-wide snapshots.

The project never edits source data. It writes to a staging directory, validates
the complete result, records source hashes and statistics, and atomically
publishes only after all checks pass.

```powershell
python -m quant_etl build-adjustment-factors --config config\quant_etl.json
python -m quant_etl validate-adjustment-factors --config config\quant_etl.json
```

See `docs/RUNBOOK.md` for operational details.

`config/quant_etl.json` is the local-only configuration and is ignored by Git.
`config/quant_etl.example.json` is the sanitized template committed to the
repository. Copy the example locally and fill in credentials only when needed.
