# Runbook

## Build

From the repository root:

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m quant_etl build-adjustment-factors
```

The command reads `config/quant_etl.json` by default. For a separate config,
pass `--config path\to\file.json`. To initialize a workstation, copy
`config/quant_etl.example.json` to `config/quant_etl.json` and edit the local
paths/credentials. The local file is ignored by Git.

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
