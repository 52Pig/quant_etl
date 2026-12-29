"""Compare historical and inference minute inputs for a single signal session."""
import argparse
import hashlib
import json
import os
import re
import shutil
import tempfile
import time
import uuid
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from modules.data_source.inference_history.pipeline import (
    BASIS,
    _unique_object,
    convert,
    tomllib,
)


def minute_input(record, day, schema):
    info = record["i"]
    if info["schema_version"] != schema:
        raise ValueError("Unexpected schema")
    if schema == 3 and info["trade_date"] != day:
        raise ValueError("Wrong PIT session")
    if (info.get("adjustment_basis") != BASIS
            or info.get("front_adjusted") is not False
            or info.get("adjustment_basis_uses_future_actions") is not False):
        raise ValueError("Unsafe adjustment basis")
    anchor = info.get("adjustment_anchor_date")
    if not isinstance(anchor, str) or not re.fullmatch(r"[0-9]{8}", anchor) or anchor > day:
        raise ValueError("Missing or future anchor")
    weight = info["adjustment_weight"]
    if not isinstance(weight, (Decimal, int)) or weight <= 0 or info["adjustment_offset"] != 0:
        raise ValueError("Invalid scale")
    previous = ""
    rows = []
    for bar in record["d"]:
        stamp = bar[0]
        if (not re.fullmatch(day + r"(?:[01][0-9]|2[0-3])[0-5][0-9][0-5][0-9]", stamp)
                or stamp <= previous or stamp[8:] > "150000"):
            raise ValueError("Minute outside signal session or out of order")
        previous = stamp
        values = bar[1:7]
        if len(values) != 6 or any(type(v) not in (int, Decimal) or v < 0 for v in values):
            raise ValueError("Invalid minute")
        rows.append((stamp, *values[:4], values[4] * 100, values[5] * 10000))
    if not rows:
        raise ValueError("Empty minute input")
    return rows, weight


def fingerprint(rows):
    # Exact numeric equality independent of trailing zeroes.
    def token(v):
        if isinstance(v, Decimal):
            whole, _, frac = format(v, "f").partition(".")
            return (whole + "." + frac.rstrip("0")).rstrip(".") if v else "0"
        return str(v)
    return hashlib.sha256("\n".join(",".join(map(token, row)) for row in rows).encode()).hexdigest()


def scan(path, day, schema, deadline, expected=None):
    seen, result = set(), {}
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for line in source:
            if time.monotonic() >= deadline:
                raise TimeoutError("Rank input audit timed out")
            digest.update(line)
            obj = json.loads(line, parse_float=Decimal, object_pairs_hook=_unique_object)
            (symbol, record), = obj.items()
            code = record["code"]
            if symbol in seen or not re.fullmatch(r"[0-9]{6}", symbol) or code.split(".")[0] != symbol:
                raise ValueError("Duplicate or inconsistent identity: " + symbol)
            seen.add(symbol)
            if schema == 2 and record["d"] == [] and record["i"]["schema_version"] == 2:
                continue
            rows, weight = minute_input(record, day, schema)
            result[code] = (fingerprint(rows), weight)
    if not result:
        raise ValueError("No usable records")
    if expected is not None and (digest.hexdigest() != expected["sha256"] or len(result) != expected["security_days"]):
        raise ValueError("PIT manifest mismatch")
    return result, digest.hexdigest(), len(seen) - len(result)


def audit(settings, day, deadline, replay=False):
    year = day[:4]
    name = f"hs_quant_base_{day}.json"
    root = Path(settings["pit_report_dir"]) / year
    acceptance = json.loads((root / "acceptance.json").read_bytes())
    if acceptance["status"] != "full_year_source_pass" or not acceptance["output_readback_hashes_pass"]:
        raise ValueError("Unaccepted PIT year")
    expected = json.loads((root / "manifest.json").read_bytes())["outputs"][name]
    historical = Path(settings["pit_dir"]) / year / name
    target = Path(settings["target_dir"]) / name
    hist, hsha, _ = scan(historical, day, 3, deadline, expected)
    live, lsha, empty = scan(target, day, 2, deadline)
    report = compare(hist, live)
    report.update(day=day, pit_sha256=hsha, inference_sha256=lsha, empty_placeholders=empty)
    if replay:
        with tempfile.TemporaryDirectory(prefix="rank-replay-") as tmp:
            staged = Path(tmp) / name
            shutil.copyfile(target, staged)
            with staged.open("rb") as snapshot:
                copied = hashlib.sha256()
                for chunk in iter(lambda: snapshot.read(1024 * 1024), b""):
                    if time.monotonic() >= deadline:
                        raise TimeoutError("Replay timeout")
                    copied.update(chunk)
                if copied.hexdigest() != lsha:
                    raise ValueError("Inference file changed during audit")
            convert(staged, historical, expected, deadline, publish=True)
            rebuilt, sha, placeholders = scan(staged, day, 2, deadline)
            report["offline_replay"] = dict(compare(hist, rebuilt), sha256=sha,
                                            empty_placeholders=placeholders)
    return report


def compare(hist, live):
    common = sorted(hist.keys() & live.keys())
    return {"compared": len(common), "missing": sorted(hist.keys() - live.keys()),
                "extra": sorted(live.keys() - hist.keys()),
                "minute_diff": [k for k in common if hist[k][0] != live[k][0]],
                "weight_diff": [k for k in common if hist[k][1] != live[k][1]]}


def publish_report(root, result):
    """Expose only complete reports. Each audit owns a new run directory."""
    day = result["day"]
    if not re.fullmatch(r"[0-9]{8}", day):
        raise ValueError("Invalid audit day")
    base = root / "output" / "rank" / "temp" / "audits" / "ranker_inputs" / day
    base.mkdir(parents=True, exist_ok=True)
    run = base / uuid.uuid4().hex
    with tempfile.TemporaryDirectory(dir=base) as tmp:
        staged = Path(tmp) / "run"
        staged.mkdir()
        with (staged / "audit.json").open("w", encoding="utf-8") as report:
            json.dump(result, report, sort_keys=True, allow_nan=False)
            report.flush()
            os.fsync(report.fileno())
        staged.rename(run)
    return run / "audit.json"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path,
                        default=Path(__file__).resolve().parents[4] / "config/quant_etl.toml")
    parser.add_argument("--date", required=True)
    parser.add_argument("--replay", action="store_true", help="Also test PIT projection on a temporary copy")
    args = parser.parse_args(argv)
    if datetime.strptime(args.date, "%Y%m%d").strftime("%Y%m%d") != args.date:
        parser.error("Expected YYYYMMDD")
    with args.config.open("rb") as source:
        settings = tomllib.load(source)["tasks"]["inference_history"]
    result = audit(settings, args.date, time.monotonic() + min(180, settings["max_runtime_seconds"]),
                   args.replay)
    failed = any(section[k] for section in (result, result.get("offline_replay", result))
                 for k in ("missing", "extra", "minute_diff", "weight_diff"))
    result["status"] = "mismatch" if failed else "matched"
    root = Path(__file__).resolve().parents[4]
    path = publish_report(root, result)
    print(json.dumps(dict(result, report_path=str(path)), sort_keys=True))
    return int(failed)
