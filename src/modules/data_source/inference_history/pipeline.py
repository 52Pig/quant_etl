"""Publish inference-schema files from accepted PIT minute history."""

import argparse
import hashlib
import json
import os
import re
import tempfile
import time
from decimal import Decimal
from pathlib import Path

from ..minute_history.pipeline import json_text, tomllib


BASIS = "daily_adj_divided_by_first_adj"
IDENTITY = re.compile(rb'^\s*\{"(\d{6})":\{"i":')
POST_CLOSE = ("total_mv", "circ_mv", "pe_ttm", "pb_mrq", "turnover_pct")
ADJUSTMENT = ("adj_factor", "adjustment_anchor_factor", "adjustment_anchor_date",
              "adjustment_basis", "adjustment_weight", "adjustment_offset",
              "adjustment_basis_uses_future_actions", "front_adjusted")


def record_parts(line):
    identity = IDENTITY.match(line)
    if identity is None:
        raise ValueError("Unexpected stock JSONL layout")
    metadata, split, remainder = line[identity.end():].partition(b',"d":[')
    bars, end, tail = remainder.rpartition(b'],"code":')
    if not split or not end or not tail.rstrip().endswith(b"}}"):
        raise ValueError("Unexpected minute JSONL layout")
    return identity[1].decode("ascii"), metadata, b"[" + bars + b"]", tail.rstrip()[:-2]


def status(file):
    with file.open("rb") as source:
        _, metadata, _, _ = record_parts(source.readline())
    return json.loads(metadata).get("adjustment_basis") == BASIS


def metadata_for(info, name, historical):
    daily = info["post_close"] if historical else info
    metadata = {"name": info.get("name") or name, "industry_name": info.get("industry_name")}
    for key in POST_CLOSE:
        value = daily.get(key)
        if not historical and value is not None and key in ("total_mv", "circ_mv"):
            value = (Decimal(value) / 100_000_000).quantize(Decimal("0.0001"))
        metadata[key] = value
    metadata.update(schema_version=2, metadata_source=daily.get("metadata_source"),
                    sector_list=info.get("sector_list") or [],
                    sector_list_source=info.get("sector_list_source"),
                    sector_list_as_of_date=info.get("sector_list_as_of_date"))
    if not historical:
        metadata["turnover_pct"] = None
    metadata.update({key: info[key] if historical else None for key in ADJUSTMENT})
    if historical and (metadata["adjustment_basis"] != BASIS
                       or metadata["adjustment_basis_uses_future_actions"] is not False
                       or metadata["front_adjusted"] is not False):
        raise ValueError("Historical prices do not have an accepted PIT basis")
    if not historical and metadata["industry_name"] and not metadata["sector_list"]:
        metadata["sector_list"] = [metadata["industry_name"]]
        metadata["sector_list_source"] = "legacy_industry_fallback"
    return metadata


def convert(target, historical, expected, deadline, publish):
    original = target.stat()
    remaining = {}
    with target.open("rb") as old:
        for line in old:
            code, metadata, bars, tail = record_parts(line)
            if code in remaining:
                raise ValueError(f"Duplicate legacy code {code}")
            remaining[code] = (metadata, bars, tail)

    temp = None
    historical_count = 0
    historical_codes = set()
    digest = hashlib.sha256()
    output_digest = hashlib.sha256()
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent, prefix=target.name + ".",
                                         suffix=".inference.tmp", delete=False) as output:
            temp = Path(output.name)

            def emit(code, info, bars, tail, from_history):
                name = json.loads(b"[" + tail.split(b',"name":', 1)[1] + b"]")[0]
                meta = json_text(metadata_for(info, name, from_history)).encode("utf-8")
                row = (b'{"' + code.encode("ascii") + b'":{"i":' + meta
                       + b',"d":' + bars + b',"code":' + tail + b"}}\n")
                output.write(row)
                output_digest.update(row)

            with historical.open("rb") as source:
                for line in source:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("Inference-history runtime limit reached")
                    digest.update(line)
                    code, metadata, bars, tail = record_parts(line)
                    if code in historical_codes:
                        raise ValueError(f"Duplicate historical code {code}")
                    historical_codes.add(code)
                    emit(code, json.loads(metadata, parse_float=Decimal), bars, tail, True)
                    remaining.pop(code, None)
                    historical_count += 1
            if digest.hexdigest() != expected["sha256"] or historical_count != expected["security_days"]:
                raise ValueError("Historical file differs from the accepted manifest")
            for code, (metadata, bars, tail) in remaining.items():
                if any(row[5] or row[6] for row in json.loads(bars, parse_float=Decimal)):
                    raise ValueError(f"Historical input lacks traded legacy stock {code}")
                emit(code, json.loads(metadata, parse_float=Decimal), b"[]", tail, False)
            output.flush()
            if publish:
                os.fsync(output.fileno())
        readback = hashlib.sha256()
        with temp.open("rb") as staged:
            for chunk in iter(lambda: staged.read(1024 * 1024), b""):
                readback.update(chunk)
        if readback.digest() != output_digest.digest():
            raise ValueError("Output readback failed")
        if publish:
            current = target.stat()
            if (current.st_size, current.st_mtime_ns) != (original.st_size, original.st_mtime_ns):
                raise ValueError("Legacy target changed during conversion")
            os.replace(temp, target)
        return historical_count, len(remaining)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path,
                        default=Path(__file__).resolve().parents[4] / "config/quant_etl.toml")
    parser.add_argument("--date", action="append", help="Trading date YYYYMMDD")
    parser.add_argument("--apply", action="store_true", help="Atomically replace validated files")
    args = parser.parse_args(argv)
    with args.config.open("rb") as config:
        settings = tomllib.load(config)["tasks"]["inference_history"]
    target_dir = Path(settings["target_dir"])
    source_dir = Path(settings["pit_dir"])
    report_dir = Path(settings["pit_report_dir"])
    deadline = time.monotonic() + settings["max_runtime_seconds"]
    dates = set(args.date or ())
    if any(not re.fullmatch(r"\d{8}", date) for date in dates):
        parser.error("--date requires YYYYMMDD")
    files = sorted(target_dir.glob("hs_quant_base_????????.json"), reverse=True)
    if dates - {target.stem[-8:] for target in files}:
        parser.error("Selected target file is missing")
    manifests = {}
    counts = dict(converted=0, current=0, missing_source=0, failed=0)
    for target in files:
        date = target.stem[-8:]
        if dates and date not in dates:
            continue
        if time.monotonic() >= deadline:
            raise TimeoutError("Inference-history runtime limit reached")
        year = date[:4]
        historical = source_dir / year / target.name
        try:
            if status(target):
                counts["current"] += 1
                continue
            if not historical.is_file():
                counts["missing_source"] += 1
                continue
            if year not in manifests:
                acceptance = json.loads((report_dir / year / "acceptance.json").read_text(encoding="utf-8"))
                if acceptance["status"] != "full_year_source_pass" or not acceptance["output_readback_hashes_pass"]:
                    raise ValueError("Historical year lacks completed acceptance")
                manifests[year] = json.loads((report_dir / year / "manifest.json").read_text(encoding="utf-8"))["outputs"]
            stocks, placeholders = convert(target, historical, manifests[year][target.name],
                                           deadline, args.apply)
            counts["converted"] += 1
            print(f"{date} {'published' if args.apply else 'validated'} stocks={stocks} placeholders={placeholders}", flush=True)
        except (OSError, ValueError, KeyError) as error:
            counts["failed"] += 1
            print(f"{date} failed: {error}", flush=True)
    print(json.dumps(counts), flush=True)
    return int(bool(counts["failed"] or counts["missing_source"]))
