# Architecture

The project uses one business script, `src/quant_etl/adjustment_factors.py`,
containing configuration, CSV/ZIP reading, merge rules, validation and the CLI.
The small package entrypoint supports `python -m quant_etl` without duplicating
any processing logic. Tests remain separate from production code.

- `adjustment_factors.py`: the complete configurable processing pipeline.
- `tests/`: behavioral tests for corruption, conflicts and archive selection.

The pipeline follows immutable-source and data-product principles: source data
is never changed; every published result is a versioned schema with lineage,
quality assertions and reproducible configuration. A manifest captures hashes
and statistics, making a run auditable without relying on an external service.

One local configuration contains paths, cutoff/end dates, source/output
encodings, filename patterns, runtime limit and optional credentials. Only its
sanitized example is tracked. Dataset values, credentials and local paths are
not embedded in production Python code.
