# Runbook

## Build

From the repository root:

```powershell
$env:PYTHONPATH = "$PWD\src"
python -m modules adjustment-factors build --config config\quant_etl.json
```

The command reads `config/quant_etl.json` by default. For a separate config,
pass `--config path\to\file.json`. To initialize a workstation, copy
`config/quant_etl.example.json` to `config/quant_etl.json` and edit the local
paths/credentials. The local file is ignored by Git.

Task parameters are under `tasks.adjustment_factors` in this JSON: `paths` defines both inputs and
the output, `adjustment_factors` defines cutoff/end dates, filename patterns and
baseline/snapshot/output encodings, and `execution.max_runtime_seconds` bounds
the build. Root-level credentials are optional for this offline pipeline and are never
included in the generated manifest. Edit configuration rather than Python code.

The same business script can also be run directly without package installation:

```powershell
python src\modules\data_source\adjustment_factor\pipeline.py build --config config\quant_etl.json
python src\modules\data_source\adjustment_factor\pipeline.py validate --config config\quant_etl.json
```

The command refuses to overwrite an existing output directory. Rename or
archive an old published output before intentionally rebuilding it.

## Validate

```powershell
python -m modules adjustment-factors validate --config config\quant_etl.json
```

The validation command reads `output_dir` and `snapshot_end` from the same
configuration. Use `--output` or `--expected-end` only for an intentional,
one-off override.

## Failure handling

Input conflicts fail the run. The final output remains absent and the staging
directory is removed. Inspect the exception, correct or replace the source, and
rerun. Never edit a published output in place.
