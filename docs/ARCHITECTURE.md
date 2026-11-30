# Architecture

The project uses a small `src`-layout package with explicit domain models,
format-aware I/O adapters, pipeline orchestration and a CLI boundary.

- `models.py`: immutable pipeline contracts.
- `io.py`: encoding, ZIP, CSV, hashing and atomic-file primitives.
- `adjustment_factors.py`: selection, merge, validation and atomic publication.
- `cli.py`: stable operational interface.
- `tests/`: behavioral tests for corruption, conflicts and archive selection.

The pipeline follows immutable-source and data-product principles: source data
is never changed; every published result is a versioned schema with lineage,
quality assertions and reproducible configuration. A manifest captures hashes
and statistics, making a run auditable without relying on an external service.
