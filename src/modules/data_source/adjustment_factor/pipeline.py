"""Build and validate per-security adjustment factors from one TOML configuration."""

import argparse
import csv
import hashlib
import io
import json
import os
import re
import shutil
import time
import zipfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional, Tuple

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.9/3.10
    import tomli as tomllib


@dataclass(frozen=True)
class AdjustmentFactorConfig:
    baseline_dir: Path
    snapshot_root: Path
    output_dir: Path
    baseline_cutoff: str
    snapshot_end: str
    encoding: str = "utf-8"
    tushare_token: str = ""
    baseline_encoding: str = "utf-8-sig"
    snapshot_encoding: str = "gb18030"
    baseline_pattern: str = "*.csv"
    snapshot_pattern: str = "*.zip"
    max_runtime_seconds: int = 3600
    progress_every_snapshots: int = 50
    progress_every_files: int = 500


@dataclass(frozen=True)
class FactorRow:
    code: str
    date: str
    adj_factor: str


CODE_RE = re.compile(r"^\d{6}\.(?:SZ|SH|BJ)$")
LEGACY_CODE_RE = re.compile(r"^T\d{5}\.(?:SZ|SH|BJ)$")
SHORT_CODE_RE = re.compile(r"^(\d{1,5})\.(SZ|SH|BJ)$")
DATE_RE = re.compile(r"^\d{8}$")
ARCHIVE_RE = re.compile(r"^(20\d{2})-(\d{2})-(\d{2})\.zip$")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def atomic_write_json(path: Path, value: object) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    os.replace(str(temporary), str(path))


def normalize_factor(value: str) -> str:
    text = str(value).strip()
    try:
        number = Decimal(text)
    except InvalidOperation:
        raise ValueError("invalid adjustment factor: {!r}".format(value))
    if not number.is_finite() or number <= 0:
        raise ValueError("adjustment factor must be positive: {!r}".format(value))
    return text


def validate_row(
    row: Dict[str, str], context: str, corrections: List[dict] = None
) -> FactorRow:
    code = str(row.get("code") or "").strip().upper()
    date = str(row.get("date") or "").strip().replace("-", "")
    if not (CODE_RE.fullmatch(code) or LEGACY_CODE_RE.fullmatch(code)):
        raise ValueError("{}: invalid code {!r}".format(context, code))
    if not DATE_RE.fullmatch(date):
        raise ValueError("{}: invalid date {!r}".format(context, date))
    datetime.strptime(date, "%Y%m%d")
    return FactorRow(code, date, normalize_factor(row.get("adj_factor", "")))


def read_baseline(path: Path, corrections: List[dict] = None,
                  encoding: str = "utf-8-sig", strict: bool = False) -> Iterator[FactorRow]:
    with path.open("r", encoding=encoding, newline="") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames or not {"code", "date", "adj_factor"}.issubset(reader.fieldnames):
            raise ValueError("{}: invalid columns".format(path))
        if strict and reader.fieldnames != ["code", "date", "adj_factor"]:
            raise ValueError("{}: output columns must be code,date,adj_factor".format(path))
        for line, row in enumerate(reader, 2):
            source_code = str(row.get("code") or "").strip().upper()
            short = SHORT_CODE_RE.fullmatch(source_code)
            if short and not strict:
                if corrections is not None:
                    corrections.append(
                        {
                            "context": "{}:{}".format(path, line),
                            "source_code": source_code,
                            "candidate_left_padded_code": "{}.{}".format(
                                short.group(1).zfill(6), short.group(2)
                            ),
                            "resolution": "discarded_malformed_short_code",
                            "discarded_factor": str(row.get("adj_factor") or "").strip(),
                        }
                    )
                continue
            yield validate_row(row, "{}:{}".format(path, line))


def read_snapshot(
    path: Path, corrections: List[dict] = None, encoding: str = "gb18030"
) -> Tuple[str, List[FactorRow], str]:
    match = ARCHIVE_RE.fullmatch(path.name)
    if not match:
        raise ValueError("invalid snapshot archive name: {}".format(path))
    date = "".join(match.groups())
    datetime.strptime(date, "%Y%m%d")
    with zipfile.ZipFile(str(path)) as archive:
        bad = archive.testzip()
        if bad:
            raise ValueError("{}: CRC failure in {}".format(path, bad))
        names = [name for name in archive.namelist() if not name.endswith("/")]
        if len(names) != 1:
            raise ValueError("{}: expected one CSV member".format(path))
        payload = archive.read(names[0]).decode(encoding)
    rows_by_code = {}
    reader = csv.DictReader(io.StringIO(payload))
    if not reader.fieldnames or not {"code", "date", "adj_factor"}.issubset(reader.fieldnames):
        raise ValueError("{}: invalid snapshot columns".format(path))
    for line, row in enumerate(reader, 2):
        context = "{}:{}".format(path, line)
        source_code = str(row.get("code") or "").strip().upper()
        if SHORT_CODE_RE.fullmatch(source_code):
            short = SHORT_CODE_RE.fullmatch(source_code)
            corrected = "{}.{}".format(short.group(1).zfill(6), short.group(2))
            if corrections is not None:
                corrections.append({
                    "context": context,
                    "source_code": source_code,
                    "candidate_left_padded_code": corrected,
                    "resolution": "discarded_malformed_short_code",
                    "discarded_factor": str(row.get("adj_factor") or "").strip(),
                })
            continue
        item = validate_row(row, context, corrections)
        if item.date != date:
            raise ValueError("{}: row date {} differs from archive date {}".format(path, item.date, date))
        existing = rows_by_code.get(item.code)
        if existing is not None:
            if Decimal(existing.adj_factor) == Decimal(item.adj_factor):
                continue
            raise ValueError("{}: conflicting duplicate code {}".format(path, item.code))
        rows_by_code[item.code] = item
    rows = list(rows_by_code.values())
    if not rows:
        raise ValueError("{}: snapshot has no valid securities".format(path))
    return date, rows, sha256_file(path)


def select_snapshot_archives(root: Path, cutoff: str, end: str,
                             pattern: str = "*.zip") -> Tuple[List[Path], List[dict]]:
    candidates: Dict[str, List[Path]] = defaultdict(list)
    selected: Dict[str, Path] = {}
    rejected: List[dict] = []
    for path in sorted(root.rglob(pattern)):
        match = ARCHIVE_RE.fullmatch(path.name)
        if not match:
            continue
        date = "".join(match.groups())
        if not cutoff < date <= end:
            continue
        datetime.strptime(date, "%Y%m%d")
        candidates[date].append(path)
    for date, paths in sorted(candidates.items()):
        if len(paths) == 1:
            selected[date] = paths[0]
            continue
        expected_month = "{}-{}".format(date[:4], date[4:6])
        matching = [path for path in paths if path.parent.name == expected_month]
        if len(matching) != 1:
            raise ValueError("ambiguous snapshots for {}: {}".format(date, paths))
        selected[date] = matching[0]
        for path in paths:
            if path != matching[0]:
                rejected.append({"path": str(path), "reason": "directory month does not match snapshot date"})
    paths = [selected[date] for date in sorted(selected)]
    return paths, rejected


def write_factor_csv(path: Path, rows: Iterable[FactorRow], encoding: str) -> Tuple[int, str, str]:
    first = ""
    last = ""
    count = 0
    with path.open("x", encoding=encoding, newline="") as target:
        writer = csv.writer(target, lineterminator="\n")
        writer.writerow(["code", "date", "adj_factor"])
        for row in rows:
            writer.writerow([row.code, row.date, row.adj_factor])
            first = first or row.date
            last = row.date
            count += 1
    return count, first, last


def load_config(path: Path) -> AdjustmentFactorConfig:
    with path.open("rb") as source:
        raw = tomllib.load(source)
    task = raw["tasks"]["adjustment_factors"]
    paths = task["paths"]
    factor_settings = task["adjustment_factors"]
    credentials = raw.get("credentials", {})
    return AdjustmentFactorConfig(
        baseline_dir=Path(paths["baseline_dir"]),
        snapshot_root=Path(paths["snapshot_root"]),
        output_dir=Path(paths["output_dir"]),
        baseline_cutoff=str(factor_settings["baseline_cutoff"]),
        snapshot_end=str(factor_settings["snapshot_end"]),
        encoding=str(factor_settings["encoding"]),
        tushare_token=str(credentials.get("tushare_token", "")),
        baseline_encoding=str(factor_settings["baseline_encoding"]),
        snapshot_encoding=str(factor_settings["snapshot_encoding"]),
        baseline_pattern=str(factor_settings["baseline_pattern"]),
        snapshot_pattern=str(factor_settings["snapshot_pattern"]),
        max_runtime_seconds=int(task["execution"]["max_runtime_seconds"]),
        progress_every_snapshots=int(task["execution"]["progress_every_snapshots"]),
        progress_every_files=int(task["execution"]["progress_every_files"]),
    )


def _insert(values: Dict[str, str], date: str, factor: str, context: str) -> None:
    existing = values.get(date)
    if existing is not None and Decimal(existing) != Decimal(factor):
        raise ValueError("{}: conflicting factor on {}: {} != {}".format(context, date, existing, factor))
    values[date] = factor


def build(config: AdjustmentFactorConfig) -> dict:
    started = time.monotonic()
    if config.max_runtime_seconds <= 0:
        raise ValueError("max_runtime_seconds must be positive")
    if min(config.progress_every_snapshots, config.progress_every_files) <= 0:
        raise ValueError("progress intervals must be positive")
    for date in (config.baseline_cutoff, config.snapshot_end):
        datetime.strptime(date, "%Y%m%d")
    if config.baseline_cutoff >= config.snapshot_end:
        raise ValueError("baseline_cutoff must precede snapshot_end")
    def check_deadline():
        if time.monotonic() - started > config.max_runtime_seconds:
            raise TimeoutError("build exceeded configured max_runtime_seconds")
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
            config.snapshot_root, config.baseline_cutoff, config.snapshot_end,
            config.snapshot_pattern,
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
            check_deadline()
            date, rows, digest = read_snapshot(archive, code_corrections, config.snapshot_encoding)
            if date <= previous_date:
                raise ValueError("snapshot dates are not strictly increasing")
            previous_date = date
            for row in rows:
                updates[row.code].append(row)
            snapshot_manifest.append(
                {"path": str(archive), "sha256": digest, "date": date, "rows": len(rows)}
            )
            if index % config.progress_every_snapshots == 0 or index == len(archives):
                print("Loaded {}/{} snapshots ({})".format(index, len(archives), date), flush=True)

        baseline_sources: Dict[str, List[Path]] = defaultdict(list)
        baseline_hashes = []
        baseline_paths = sorted(config.baseline_dir.glob(config.baseline_pattern))
        if not baseline_paths:
            raise ValueError("no baseline CSV files matched configuration")
        for index, path in enumerate(baseline_paths, 1):
            check_deadline()
            seen = set()
            for row in read_baseline(path, code_corrections, config.baseline_encoding):
                if row.date > config.baseline_cutoff:
                    raise ValueError("{} contains date after cutoff: {}".format(path, row.date))
                seen.add(row.code)
            for code in seen:
                baseline_sources[code].append(path)
            baseline_hashes.append({"path": str(path), "sha256": sha256_file(path)})
            if index % config.progress_every_files == 0 or index == len(baseline_paths):
                print("Audited {}/{} baseline files".format(index, len(baseline_paths)), flush=True)

        codes = sorted(set(baseline_sources) | set(updates))
        symbols = []
        total_rows = 0
        conflict_free_duplicates = 0
        for index, code in enumerate(codes, 1):
            check_deadline()
            values: Dict[str, str] = {}
            for source in baseline_sources.get(code, []):
                for row in read_baseline(source, encoding=config.baseline_encoding):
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
            if index % config.progress_every_files == 0 or index == len(codes):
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
                "encoding": config.encoding,
                "baseline_encoding": config.baseline_encoding,
                "snapshot_encoding": config.snapshot_encoding,
                "baseline_pattern": config.baseline_pattern,
                "snapshot_pattern": config.snapshot_pattern,
                "max_runtime_seconds": config.max_runtime_seconds,
                "progress_every_snapshots": config.progress_every_snapshots,
                "progress_every_files": config.progress_every_files,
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
        validation = validate(staging, config.snapshot_end, config.encoding)
        report["validation"] = validation
        atomic_write_json(staging / "manifest.json", report)
        os.replace(str(staging), str(config.output_dir))
        return report
    except BaseException:
        if staging.exists():
            shutil.rmtree(str(staging))
        raise


def validate(output: Path, expected_end: str = "", encoding: str = "utf-8") -> dict:
    files = sorted(output.glob("*.csv"))
    if not files:
        raise ValueError("no factor CSV files in {}".format(output))
    total_rows = 0
    latest_counts: Dict[str, int] = defaultdict(int)
    manifest_path = output / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.is_file() else None
    expected_symbols = {item["code"]: item for item in manifest["symbols"]} if manifest else None
    if expected_symbols is not None and {path.stem for path in files} != set(expected_symbols):
        raise ValueError("output securities differ from manifest")
    for path in files:
        previous = ""
        first = ""
        count = 0
        for row in read_baseline(path, encoding=encoding, strict=True):
            if row.code != path.stem:
                raise ValueError("{} contains code {}".format(path, row.code))
            if row.date <= previous:
                raise ValueError("{} has duplicate or unsorted date {}".format(path, row.date))
            previous = row.date
            first = first or row.date
            count += 1
        if not count:
            raise ValueError("empty factor file: {}".format(path))
        if expected_symbols is not None:
            expected = expected_symbols[path.stem]
            if (count, first, previous) != (expected["rows"], expected["first_date"], expected["last_date"]):
                raise ValueError("{}: row coverage differs from manifest".format(path))
        latest_counts[previous] += 1
        total_rows += count
    if expected_end and latest_counts.get(expected_end, 0) == 0:
        raise ValueError("no symbol reaches expected end date {}".format(expected_end))
    if manifest and (len(files), total_rows) != (manifest["statistics"]["symbols"], manifest["statistics"]["rows"]):
        raise ValueError("output totals differ from manifest")
    return {
        "files": len(files),
        "rows": total_rows,
        "latest_date_counts": dict(sorted(latest_counts.items())),
        "manifest_present": (output / "manifest.json").is_file(),
    }


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="quant-etl adjustment-factors")
    commands = root.add_subparsers(dest="command", required=True)
    default_config = Path(__file__).resolve().parents[4] / "config" / "quant_etl.toml"
    build_command = commands.add_parser("build")
    build_command.add_argument("--config", type=Path, default=default_config)
    validate_command = commands.add_parser("validate")
    validate_command.add_argument("--config", type=Path, default=default_config)
    validate_command.add_argument("--output", type=Path)
    validate_command.add_argument("--expected-end", default="")
    return root


def main(argv: Optional[List[str]] = None) -> int:
    args = parser().parse_args(argv)
    if args.command == "build":
        result = build(load_config(args.config))
        result = {
            "pipeline": result["pipeline"],
            "output_dir": result["config"]["output_dir"],
            "statistics": result["statistics"],
            "validation": result["validation"],
            "manifest": str(Path(result["config"]["output_dir"]) / "manifest.json"),
        }
    else:
        config = load_config(args.config)
        result = validate(
            args.output or config.output_dir,
            args.expected_end or config.snapshot_end,
            config.encoding,
        )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
