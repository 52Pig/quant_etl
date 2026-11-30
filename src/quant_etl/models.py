from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class AdjustmentFactorConfig:
    baseline_dir: Path
    snapshot_root: Path
    output_dir: Path
    baseline_cutoff: str
    snapshot_end: str
    encoding: str = "utf-8"
    tushare_token: str = ""


@dataclass(frozen=True)
class FactorRow:
    code: str
    date: str
    adj_factor: str
