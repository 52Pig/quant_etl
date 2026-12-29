"""Read-only diagnostics for two independently anchored minute histories."""

import hashlib
import time
from pathlib import Path

import orjson

from .bars import check_info
from .pipeline import BASIS


def project(obj, day, schema):
    info = obj["i"]
    if schema == 3:
        check_info(info, day)
    w = info["adjustment_weight"]
    anchor = info["adjustment_anchor_date"]
    if (
        info["schema_version"] != schema
        or info["adjustment_basis"] != BASIS
        or info["adjustment_basis_uses_future_actions"] is not False
        or info["front_adjusted"] is not False
        or info["adjustment_offset"] != 0
        or w <= 0
        or not anchor
        or anchor > day
    ):
        raise ValueError("Invalid scale")
    rows = [x[:7] for x in obj["d"]]
    return w, anchor, rows


def compare(a, b):
    w, anchor, x = a
    z, other, y = b
    if x == y and w == z:
        return "identical"
    if [r[0] for r in x] != [r[0] for r in y]:
        return "timestamps"
    if any(r[5:] != s[5:] for r, s in zip(x, y)):
        return "volume_or_amount"
    for r, s in zip(x, y):
        for u, v in zip(r[1:5], s[1:5]):
            if round(100 * u / w) != round(100 * v / z):
                return "raw_price"
    return "different_anchor_same_ticks" if anchor != other else "same_ticks"


def diagnose(settings, days, path):
    start = time.monotonic()
    path.mkdir(parents=True)
    with (path / "summary.jsonl").open("xb") as out:
        for day in days:
            name = f"hs_quant_base_{day}.json"
            live = Path(settings["target_dir"]) / name
            if not live.is_file():
                continue
            if time.monotonic() - start > 540:
                raise TimeoutError(day)
            annual = Path(settings["pit_report_dir"]) / day[:4]
            expected = orjson.loads((annual / "manifest.json").read_bytes())["outputs"][
                name
            ]
            facts = {}
            hist_path = Path(settings["pit_dir"]) / day[:4] / name
            hashes = []
            counts = {}

            def count(key, counts=counts):
                counts[key] = counts.get(key, 0) + 1

            mismatches = {}
            for schema, file in [(3, hist_path), (2, live)]:
                h = hashlib.sha256()
                seen = set()
                with file.open("rb") as f:
                    for line in f:
                        h.update(line)
                        ((sym, obj),) = orjson.loads(line).items()
                        code = obj["code"]
                        if code in seen or code.split(".")[0] != sym:
                            raise ValueError(code)
                        seen.add(code)
                        if not obj["d"]:
                            count("empty")
                            continue
                        if schema == 3:
                            facts[code] = (
                                hashlib.sha256(orjson.dumps(obj["d"])).digest(),
                                obj["i"]["adjustment_weight"],
                            )
                            check_info(obj["i"], day)
                        elif code not in facts:
                            count("extra")
                        else:
                            prev = facts.pop(code)
                            if prev == (
                                hashlib.sha256(orjson.dumps(obj["d"])).digest(),
                                obj["i"]["adjustment_weight"],
                            ):
                                count("identical")
                            else:
                                mismatches[code] = project(obj, day, 2)
                hashes.append(h.hexdigest())
                if schema == 3 and (
                    hashes[0] != expected["sha256"]
                    or len(seen) != expected["security_days"]
                ):
                    raise ValueError(day)
            if mismatches:
                keys = {k.split(".")[0] for k in mismatches}
                with hist_path.open("rb") as f:
                    for line in f:
                        if line.split(b'"', 2)[1].decode() not in keys:
                            continue
                        obj = next(iter(orjson.loads(line).values()))
                        code = obj["code"]
                        if code in mismatches:
                            count(compare(project(obj, day, 3), mismatches.pop(code)))
            if mismatches:
                raise ValueError("unpaired")
            counts["missing"] = len(facts)
            r = {"day": day, "counts": counts, "hashes": hashes}
            out.write(orjson.dumps(r) + b"\n")
            out.flush()
            print(day, counts, round(time.monotonic() - start, 1), flush=True)
