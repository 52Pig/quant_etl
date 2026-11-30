# Runbook

## Build

From the repository root:

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m quant_etl build-adjustment-factors --config config\adjustment_factors.json
```

The command refuses to overwrite an existing output directory. Rename or
archive an old published output before intentionally rebuilding it.

## Validate

```powershell
python -m quant_etl validate-adjustment-factors `
  --output "D:\BaiduNetdiskDownload\复权\历史全量复权因子" `
  --expected-end 20261130
```

## Failure handling

Input conflicts fail the run. The final output remains absent and the staging
directory is removed. Inspect the exception, correct or replace the source, and
rerun. Never edit a published output in place.
