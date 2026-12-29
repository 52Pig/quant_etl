"""Replay a fixed session with the next partition withheld or perturbed."""

import hashlib
import shutil
import tempfile
from pathlib import Path

import numpy as np
import orjson

from .shards import Builder, digest, read_summary


def snapshot(folder):
    return {
        p.relative_to(folder).as_posix(): digest(p)
        for p in sorted(folder.rglob("*"))
        if p.is_file()
    }


def perturbation_test(
    master, calendar, dates, stage, settings, work, status, *, offset=260
):
    target = dates[offset]
    future = dates[offset + 1]
    bars, _ = read_summary(stage, future, settings)
    original = bars["close"].copy()
    modified = original.copy()
    modified[np.isfinite(modified)] *= 1.25

    def sha(x):
        return hashlib.sha256(x.tobytes()).hexdigest()

    if sha(original) == sha(modified):
        raise ValueError("No intervention")
    expected = work / "shared/f003/features" / target[:6] / target
    frozen = snapshot(expected)
    frozen.update(
        {
            "u/" + k: v
            for k, v in snapshot(work / "pilot/universe/u002" / target).items()
        }
    )
    result = []
    for name, values in (("truncate", None), ("mutate_future_close", modified)):
        b = Builder(master, calendar, status)
        with tempfile.TemporaryDirectory(dir=work) as temp:
            folder = Path(temp) / "replay"
            local = Path(temp) / "stage"
            for day in dates[: offset + 1]:
                (local / day).mkdir(parents=True)
                for file in ("summary.npz", "source.json", "intraday.parquet"):
                    if day >= dates[max(0, offset - 59)] or file != "intraday.parquet":
                        shutil.copyfile(stage / day / file, local / day / file)
            if values is not None:
                (local / future).mkdir()
                np.savez(local / future / "summary.npz", **{**bars, "close": values})
            for day in dates[: offset + 1]:
                # Rebuild each referenced SW2 day, including dated membership lineage.
                prior = (
                    Path(temp) / day
                    if dates[max(0, offset - 59)] <= day < target
                    else None
                )
                b.process(
                    local,
                    day,
                    settings,
                    folder if day == target else prior,
                    folder / "u" if day == target else None,
                )
                if prior is not None:
                    saved = work / "shared/f003/features" / day[:6] / day
                    if snapshot(prior) != snapshot(saved):
                        raise ValueError(f"Window replay mismatch {day}")
                    for part in prior.iterdir():
                        part.unlink()
                    prior.rmdir()
                    if day in dates[201:260:15]:
                        print(name, "window", day, flush=True)
            if values is not None:
                with np.load(local / future / "summary.npz") as z:
                    values = z["close"]
                # Exercise the same rolling state with the modified next-day bar.
                row = {
                    k: np.full(len(b.axis), np.nan)
                    for k in ("open", "high", "low", "close", "volume", "amount")
                }
                for j, sid in enumerate(bars["ids"]):
                    if sid in b.axis:
                        for k, x in row.items():
                            x[b.axis[sid]] = values[j] if k == "close" else bars[k][j]
                b.rolling.daily(row)
            actual = snapshot(folder)
            mismatch = next(
                (
                    k
                    for k in sorted(set(actual) | set(frozen))
                    if actual.get(k) != frozen.get(k)
                ),
                None,
            )
            result.append(
                {
                    "case": name,
                    "date": target,
                    "before_hash": sha(
                        np.frombuffer(
                            orjson.dumps(frozen, option=orjson.OPT_SORT_KEYS),
                            dtype="u1",
                        )
                    ),
                    "perturbed_hash": sha(values) if values is not None else None,
                    "future_before_hash": sha(original),
                    "after_hash": sha(
                        np.frombuffer(
                            orjson.dumps(actual, option=orjson.OPT_SORT_KEYS),
                            dtype="u1",
                        )
                    ),
                    "first_difference": mismatch,
                    "status": "pass" if mismatch is None else "fail",
                }
            )
            print(name, target, mismatch, flush=True)
    with (work / "pilot/audit/leakage_tests.jsonl").open("xb") as f:
        for r in result:
            f.write(orjson.dumps(r) + b"\n")
    if any(x["status"] != "pass" for x in result):
        raise ValueError("Replay mismatch")
