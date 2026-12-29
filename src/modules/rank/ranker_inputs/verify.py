"""Independent read-back. Never trust relative paths or missing masks."""

import csv
import json
from pathlib import PurePosixPath

import pyarrow.parquet as pq

from .shards import digest, dump, fingerprint


def resolve_input(root, name):
    p = PurePosixPath(name)
    if p.is_absolute() or not p.parts or ".." in p.parts or ":" in name or "\\" in name:
        raise ValueError("Unsafe input path")
    if p.parts[0] not in ("shared", "universe", "views", "inference"):
        raise ValueError("Forbidden input")
    origin = root.parent if p.parts[0] == "shared" else root
    path = (origin / p).resolve()
    if not path.is_relative_to((origin / p.parts[0]).absolute()):
        raise ValueError("Link escape")
    return path


def verify_sw2(work, signals):
    """Read actual training columns. Distinguish unavailable SW2 from lost values."""
    view = json.loads((work / "pilot/views/H.json").read_bytes())["groups"]["daily"]
    fields = [name.removeprefix("daily.") for name in view["feature_ids"]]
    columns = [
        k for k in fields if k.startswith("sw2_") or k.endswith(("_industry", "_joint"))
    ]
    if len(set(columns)) != 29 or len(columns) != 29:
        raise ValueError("Missing or duplicated SW2 training fields")
    totals = dict.fromkeys(columns, 0)
    expected = set(signals)
    with (work / "pilot/audit/sources.jsonl").open(encoding="utf8") as f:
        for line in f:
            item = json.loads(line)
            d = item["day"]
            if d not in expected:
                continue
            expected.remove(d)
            path = work / "shared/f003/features" / d[:6] / d / "daily.parquet"
            data = pq.read_table(path, columns=columns, use_threads=False)
            if len(data) != item["count"]:
                raise ValueError("SW2 row drift")
            evidence = item["exposures"]
            for k in columns:
                valid = len(data) - data[k].null_count
                if (
                    k.startswith("sw2_")
                    and valid != evidence["training_features"][k]["count"]
                ):
                    raise ValueError(f"SW2 coverage mismatch {d} {k}")
                if valid > evidence["sw2_admitted"]:
                    raise ValueError(f"Excess industry coverage {d} {k}")
                totals[k] += valid
    if expected:
        raise ValueError("Missing SW2 audit days")
    return totals


def verify(work, src):
    root = work / "pilot"
    stats = {
        "days": 0,
        "matched": 0,
        "missing_from_universe": 0,
        "positive": 0,
        "rank_hits": 0,
        "compared": 0,
    }
    manifest = json.loads((root / "train/manifest.json").read_bytes())
    expected = manifest.pop("dataset_fingerprint")
    if (
        fingerprint(manifest) != expected
        or digest(root / "train/files.jsonl") != manifest["files_sha256"]
    ):
        raise ValueError("Manifest mismatch")
    with (root / "train/groups.csv").open(encoding="utf8") as f:
        signals = [x["signal_date"] for x in csv.DictReader(f)]
    hashes = {}
    source = json.loads((src / "manifest.json").read_bytes())["outputs"]
    month = None
    for d in signals:
        entrance = root / "inference" / d
        item = json.loads((entrance / "manifest.json").read_bytes())
        h = item.pop("input_fingerprint")
        if (
            fingerprint(item) != h
            or item["signal_date"] != d
            or digest(entrance / "files.jsonl") != item["files_sha256"]
        ):
            raise ValueError("Bad inference fingerprint")
        for line in (entrance / "files.jsonl").read_bytes().splitlines():
            record = json.loads(line)
            name = record["path"]
            if any(len(x) == 8 and x.isdigit() and x > d for x in name.split("/")):
                raise ValueError("Future shard")
            if name not in hashes:
                path = resolve_input(root, name)
                hashes[name] = digest(path)
                if name.endswith("calendar.csv"):
                    with path.open(encoding="utf8") as f:
                        if any(r["trade_date"] > d for r in csv.DictReader(f)):
                            raise ValueError("Calendar overrun")
            if hashes[name] != record["sha256"]:
                raise ValueError("Bad input hash")
        if d[:6] != month:
            month = d[:6]
            path = "labels/" + month + ".csv"
            if digest(src / path) != source[path]:
                raise ValueError("v2 hash")
            records = {}
            with (src / path).open(encoding="utf-8-sig") as f:
                for x in csv.DictReader(f):
                    date = x["signal_date"].replace("-", "")
                    if date in signals:
                        records.setdefault(date, {})[x["security_id"]] = (
                            x["recall_target"],
                            x["rank_target"],
                            x["forward_return_5d"],
                        )
        data = pq.read_table(
            root / "targets/y003" / d / "labels.parquet",
            columns=[
                "security_id",
                "recall_target",
                "rank_target",
                "forward_return_5d",
            ],
        )
        lookup = records.pop(d)
        with (root / "universe/u002" / d / "securities.csv").open(encoding="utf8") as f:
            eligible = {
                r["security_id"] for r in csv.DictReader(f) if r["eligible_t"] == "1"
            }
        if eligible != lookup.keys():
            raise ValueError(f"Eligibility mismatch {d}")
        for sid, y, r, ret in zip(*(col.to_pylist() for col in data.columns)):
            if sid not in lookup:
                if (y, r, ret) != (None, None, None):
                    raise ValueError("Spurious label")
                continue
            a, b, c = lookup.pop(sid)
            if (a, b) != (
                str(y).lower() if y is not None else "",
                str(r).lower() if r is not None else "",
            ) or (float(c) if c else None) != ret:
                raise ValueError("Direct v2 mismatch")
            stats["matched"] += 1
            stats["positive"] += int(y is True)
            stats["rank_hits"] += int(r is True)
        stats["missing_from_universe"] += len(lookup)
        stats["days"] += 1
        stats["compared"] += len(data)
        if stats["days"] % 20 == 0:
            print(d, stats["matched"], flush=True)
    stats["input_files"] = len(hashes)
    stats["sw2_valid_by_feature"] = verify_sw2(work, signals)
    dump(root / "audit/readback.json", stats)
    return stats
