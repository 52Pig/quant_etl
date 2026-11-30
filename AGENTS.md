# Repository Instructions

- Treat all configured market-data inputs as immutable.
- Never publish partial output. Use staging, complete validation, then atomic rename.
- Reject conflicting duplicate facts; do not silently choose a value.
- Preserve decimal factor text unless a documented normalization requires otherwise.
- Add focused tests for every new data-quality or source-selection rule.
- Long-running jobs require bounded progress reporting and cleanup on failure.
- Do not commit market datasets, credentials, generated manifests or local paths
  beyond the checked-in example configuration.
