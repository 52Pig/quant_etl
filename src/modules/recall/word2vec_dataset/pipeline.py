"""Build daily SW2 stock sequences from point-in-time minute JSONL files."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Iterable, Optional


DEFAULT_SOURCE_ROOT = Path(r"D:\tool\dataset\source_data\quant_data\point-in-time")
DEFAULT_OUTPUT_ROOT = Path("output") / "word2vec_dataset"
TIMESTAMP_RE = re.compile(r"^\d{14}$")


@dataclass(frozen=True)
class Hit:
    trade_date: str
    sw2_name: str
    code: str
    limit_up_time: str


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def decimal(value: object) -> Optional[Decimal]:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
    except Exception:
        return None
    return result if result.is_finite() else None


def round_price(value: Decimal, tick: Decimal = Decimal("0.01")) -> Decimal:
    return (value / tick).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * tick


def sw2_name(sector_list: object) -> Optional[str]:
    if not isinstance(sector_list, list):
        return None
    values = []
    for item in sector_list:
        if isinstance(item, str) and item.startswith("SW2:"):
            name = item[4:].strip()
            if name:
                values.append(name)
    values = sorted(set(values))
    return values[0] if len(values) == 1 else None


def limit_ratio(record: dict) -> Optional[Decimal]:
    info = record.get("i") or {}
    name = str(info.get("name") or record.get("name") or "")
    market = str(info.get("market") or "").upper()
    if name.upper().startswith("ST") or "*ST" in name.upper():
        return Decimal("0.05")
    if market in {"STAR", "科创板", "CYB", "创业板"}:
        return Decimal("0.20")
    if market in {"BSE", "BJ", "北交所"}:
        return Decimal("0.30")
    return Decimal("0.10")


def first_limit_up(record: dict) -> Optional[str]:
    info = record.get("i") or {}
    post_close = info.get("post_close") or {}
    pre_close = decimal(post_close.get("pre_close"))
    if pre_close is None or pre_close <= 0:
        return None
    ratio = limit_ratio(record)
    if ratio is None:
        return None
    limit_price = round_price(pre_close * (Decimal("1") + ratio))
    rows = record.get("d")
    if not isinstance(rows, list):
        return None
    for row in rows:
        if not isinstance(row, list) or len(row) < 3:
            continue
        timestamp = str(row[0])
        close = decimal(row[2])
        if not TIMESTAMP_RE.match(timestamp) or close is None:
            continue
        if close >= limit_price:
            return timestamp
    return None


def iter_records(path: Path) -> Iterable[dict]:
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                value = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"invalid JSON at {path}:{line_number}") from exc
            if not isinstance(value, dict) or len(value) != 1:
                raise ValueError(f"expected one security object at {path}:{line_number}")
            record = next(iter(value.values()))
            if isinstance(record, dict):
                yield record


def build_day(path: Path) -> tuple[list[Hit], dict[str, int]]:
    hits: list[Hit] = []
    stats = defaultdict(int)
    for record in iter_records(path):
        stats["input_security_count"] += 1
        info = record.get("i") or {}
        trade_date = str(info.get("trade_date") or path.stem[-8:])
        industry = sw2_name(info.get("sector_list"))
        if industry is None:
            stats["missing_sw2_count"] += 1
            continue
        stats["mapped_security_count"] += 1
        hit_time = first_limit_up(record)
        if hit_time is None:
            stats["no_limit_up_count"] += 1
            continue
        code = str(record.get("code") or "").strip()
        if not code:
            stats["missing_code_count"] += 1
            continue
        hits.append(Hit(trade_date, industry, code, hit_time))
        stats["limit_up_security_count"] += 1
    return hits, dict(stats)


def write_day(path: Path, output_dir: Path) -> dict:
    hits, stats = build_day(path)
    rows, corpus, short_sequence_count = rows_from_hits(hits)
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "stock_relation.tsv").write_text("\n".join(rows) + ("\n" if rows else ""), encoding="utf-8")
    (output_dir / "word2vec_corpus.txt").write_text("\n".join(corpus) + ("\n" if corpus else ""), encoding="utf-8")
    report = {
        "source_file": str(path),
        "source_sha256": sha256_file(path),
        "sample_count": len(rows),
        "short_sequence_count": short_sequence_count,
        **stats,
    }
    (output_dir / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return report


def rows_from_hits(hits: list[Hit]) -> tuple[list[str], list[str], int]:
    groups: dict[tuple[str, str], list[Hit]] = defaultdict(list)
    for hit in hits:
        groups[(hit.trade_date, hit.sw2_name)].append(hit)
    rows = []
    corpus = []
    short_sequence_count = 0
    for (trade_date, industry), values in sorted(groups.items()):
        if len(values) < 2:
            short_sequence_count += 1
            continue
        ordered = sorted(values, key=lambda item: (item.limit_up_time, item.code))
        codes = [item.code for item in ordered]
        rows.append(f"{trade_date}_SW2_{industry}\t{','.join(codes)}")
        corpus.append(" ".join(codes))
    return rows, corpus, short_sequence_count


def source_files(source_root: Path, start_date: str, end_date: str) -> list[Path]:
    paths = []
    for year in range(int(start_date[:4]), int(end_date[:4]) + 1):
        year_dir = source_root / str(year)
        for path in sorted(year_dir.glob("hs_quant_base_*.json")):
            date = path.stem[-8:]
            if start_date <= date <= end_date:
                paths.append(path)
    return paths


def build_range(source_root: Path, output_root: Path, start_date: str, end_date: str) -> dict:
    files = source_files(source_root, start_date, end_date)
    if not files:
        raise ValueError(f"no source files in range {start_date}..{end_date}")
    target = output_root / f"{start_date[:4]}_{end_date[:4]}"
    stage = output_root / f".{target.name}.staging-{os.getpid()}"
    if target.exists() or stage.exists():
        raise FileExistsError(f"output directory already exists: {target}")
    stage.mkdir(parents=True, exist_ok=False)
    all_rows: list[str] = []
    all_corpus: list[str] = []
    totals = defaultdict(int)
    fingerprints = []
    try:
        for index, path in enumerate(files, 1):
            hits, stats = build_day(path)
            rows, corpus, short_count = rows_from_hits(hits)
            all_rows.extend(rows)
            all_corpus.extend(corpus)
            fingerprints.append({"file": str(path), "sha256": sha256_file(path)})
            totals["input_file_count"] += 1
            totals["sample_count"] += len(rows)
            totals["token_count"] += sum(len(line.split()) for line in corpus)
            totals["short_sequence_count"] += short_count
            for key, value in stats.items():
                totals[key] += value
            if index == 1 or index % 250 == 0 or index == len(files):
                print(f"processed {index}/{len(files)} files", flush=True)
        (stage / "stock_relation.tsv").write_text("\n".join(all_rows) + "\n", encoding="utf-8")
        (stage / "word2vec_corpus.txt").write_text("\n".join(all_corpus) + "\n", encoding="utf-8")
        report = {"start_date": start_date, "end_date": end_date, **dict(totals)}
        (stage / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        manifest = {
            "dataset_version": f"{start_date}_{end_date}",
            "start_date": start_date,
            "end_date": end_date,
            "source_file_count": len(fingerprints),
            "source_fingerprints": fingerprints,
            "sample_count": totals["sample_count"],
            "token_count": totals["token_count"],
        }
        (stage / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(stage, target)
        return report
    except Exception:
        import shutil

        shutil.rmtree(stage, ignore_errors=True)
        raise


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "build-range", "audit", "validate"))
    parser.add_argument("--date", help="交易日，例如 20000104")
    parser.add_argument("--start-date", help="区间起始交易日，例如 20000101")
    parser.add_argument("--end-date", help="区间结束交易日，例如 20251231")
    parser.add_argument("--source-root", type=Path, default=DEFAULT_SOURCE_ROOT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_ROOT)
    args = parser.parse_args(argv)
    if args.action == "build-range":
        if not args.start_date or not args.end_date:
            raise SystemExit("build-range requires --start-date and --end-date")
        report = build_range(args.source_root, args.output_dir, args.start_date, args.end_date)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        return 0
    if not args.date:
        raise SystemExit("this action requires --date")
    source = args.source_root / args.date[:4] / f"hs_quant_base_{args.date}.json"
    if not source.is_file():
        raise SystemExit(f"source file not found: {source}")
    target = args.output_dir / args.date
    if target.exists() and args.action == "build":
        raise SystemExit(f"output directory already exists: {target}")
    if args.action == "build":
        report = write_day(source, target)
    else:
        _, stats = build_day(source)
        report = {"source_file": str(source), **stats}
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
