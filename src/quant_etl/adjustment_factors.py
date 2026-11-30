import json
import os
import shutil
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

from .io import (
    atomic_write_json,
    read_baseline,
    read_snapshot,
    select_snapshot_archives,
    sha256_file,
    write_factor_csv,
)
from .models import AdjustmentFactorConfig, FactorRow


def load_config(path: Path) -> AdjustmentFactorConfig:
    raw = json.loads(path.read_text(encoding="utf-8"))
    paths = raw["paths"]
    factor_settings = raw["adjustment_factors"]
    credentials = raw.get("credentials", {})
    return AdjustmentFactorConfig(
        baseline_dir=Path(paths["baseline_dir"]),
        snapshot_root=Path(paths["snapshot_root"]),
        output_dir=Path(paths["output_dir"]),
        baseline_cutoff=str(factor_settings["baseline_cutoff"]),
        snapshot_end=str(factor_settings["snapshot_end"]),
        encoding=str(factor_settings.get("encoding", "utf-8")),
        tushare_token=str(credentials.get("tushare_token", "")),
    )


def _insert(values: Dict[str, str], date: str, factor: str, context: str) -> None:
    existing = values.get(date)
    if existing is not None and float(existing) != float(factor):
        raise ValueError("{}: conflicting factor on {}: {} != {}".format(context, date, existing, factor))
    values[date] = factor


def build(config: AdjustmentFactorConfig) -> dict:
    started = time.monotonic()
    if not config.baseline_dir.is_dir() or not config.snapshot_root.is_dir():
        raise FileNotFoundError("baseline or snapshot input directory does not exist")
    if config.output_dir.exists():
        raise FileExistsError("output already exists: {}".format(config.output_dir))
    staging = config.output_dir.with_name(config.output_dir.name + ".staging-{}".format(os.getpid()))
    if staging.exists():
        raise FileExistsError("staging directory already exists: {}".format(staging))
    staging.mkdir(parents=True)
    try:
        archives, rejected_archives = select_snapshot_archives(
            config.snapshot_root, config.baseline_cutoff, config.snapshot_end
        )
        if not archives or archives[-1].stem != "{}-{}-{}".format(
            config.snapshot_end[:4], config.snapshot_end[4:6], config.snapshot_end[6:]
        ):
            raise ValueError("snapshot end date {} is unavailable".format(config.snapshot_end))

        updates: Dict[str, List[FactorRow]] = defaultdict(list)
        snapshot_manifest = []
        code_corrections: List[dict] = []
        previous_date = ""
        for index, archive in enumerate(archives, 1):
            date, rows, digest = read_snapshot(archive, code_corrections)
            if date <= previous_date:
                raise ValueError("snapshot dates are not strictly increasing")
            previous_date = date
            for row in rows:
                updates[row.code].append(row)
            snapshot_manifest.append(
                {"path": str(archive), "sha256": digest, "date": date, "rows": len(rows)}
            )
            if index % 50 == 0 or index == len(archives):
                print("Loaded {}/{} snapshots ({})".format(index, len(archives), date), flush=True)

        baseline_sources: Dict[str, List[Path]] = defaultdict(list)
        baseline_hashes = []
        baseline_paths = sorted(config.baseline_dir.glob("*.csv"))
        for index, path in enumerate(baseline_paths, 1):
            seen = set()
            for row in read_baseline(path):
                if row.date > config.baseline_cutoff:
                    raise ValueError("{} contains date after cutoff: {}".format(path, row.date))
                seen.add(row.code)
            for code in seen:
                baseline_sources[code].append(path)
            baseline_hashes.append({"path": str(path), "sha256": sha256_file(path)})
            if index % 500 == 0 or index == len(baseline_paths):
                print("Audited {}/{} baseline files".format(index, len(baseline_paths)), flush=True)

        codes = sorted(set(baseline_sources) | set(updates))
        symbols = []
        total_rows = 0
        conflict_free_duplicates = 0
        for index, code in enumerate(codes, 1):
            values: Dict[str, str] = {}
            for source in baseline_sources.get(code, []):
                for row in read_baseline(source, code_corrections):
                    if row.code != code:
                        continue
                    if row.date in values:
                        conflict_free_duplicates += 1
                    _insert(values, row.date, row.adj_factor, "{} {}".format(source, code))
            for row in updates.get(code, []):
                _insert(values, row.date, row.adj_factor, "snapshots {}".format(code))
            ordered = [FactorRow(code, date, values[date]) for date in sorted(values)]
            count, first, last = write_factor_csv(staging / (code + ".csv"), ordered, config.encoding)
            total_rows += count
            symbols.append({"code": code, "rows": count, "first_date": first, "last_date": last})
            if index % 500 == 0 or index == len(codes):
                print("Built {}/{} symbols".format(index, len(codes)), flush=True)

        report = {
            "schema_version": 1,
            "pipeline": "adjustment_factor_full_history",
            "created_at": datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds"),
            "config": {
                "baseline_dir": str(config.baseline_dir),
                "snapshot_root": str(config.snapshot_root),
                "output_dir": str(config.output_dir),
                "baseline_cutoff": config.baseline_cutoff,
                "snapshot_end": config.snapshot_end,
            },
            "statistics": {
                "baseline_files": len(baseline_hashes),
                "snapshots": len(snapshot_manifest),
                "symbols": len(codes),
                "rows": total_rows,
                "identical_duplicate_rows_merged": conflict_free_duplicates,
                "elapsed_seconds": round(time.monotonic() - started, 3),
            },
            "rejected_snapshot_archives": rejected_archives,
            "code_corrections": code_corrections,
            "snapshot_manifest": snapshot_manifest,
            "baseline_manifest": baseline_hashes,
            "symbols": symbols,
        }
        atomic_write_json(staging / "manifest.json", report)
        validation = validate(staging, config.snapshot_end)
        report["validation"] = validation
        atomic_write_json(staging / "manifest.json", report)
        os.replace(str(staging), str(config.output_dir))
        return report
    except BaseException:
        if staging.exists():
            shutil.rmtree(str(staging))
        raise


def validate(output: Path, expected_end: str = "") -> dict:
    files = sorted(output.glob("*.csv"))
    if not files:
        raise ValueError("no factor CSV files in {}".format(output))
    total_rows = 0
    latest_counts: Dict[str, int] = defaultdict(int)
    for path in files:
        previous = ""
        count = 0
        for row in read_baseline(path):
            if row.code != path.stem:
                raise ValueError("{} contains code {}".format(path, row.code))
            if row.date <= previous:
                raise ValueError("{} has duplicate or unsorted date {}".format(path, row.date))
            previous = row.date
            count += 1
        if not count:
            raise ValueError("empty factor file: {}".format(path))
        latest_counts[previous] += 1
        total_rows += count
    if expected_end and latest_counts.get(expected_end, 0) == 0:
        raise ValueError("no symbol reaches expected end date {}".format(expected_end))
    return {
        "files": len(files),
        "rows": total_rows,
        "latest_date_counts": dict(sorted(latest_counts.items())),
        "manifest_present": (output / "manifest.json").is_file(),
    }
