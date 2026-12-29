"""Sequential, label-free feature extraction and bounded session references."""

import csv
import hashlib
import json
import shutil
from collections import deque
from pathlib import Path

import numpy as np
import orjson
import pyarrow.parquet as pq

from .bars import FIELDS, MINUTES, write_table
from .exposures import derive, recover_legacy
from .features import Rolling, cross_section, intraday


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(2**20), b""):
            h.update(chunk)
    return h.hexdigest()


def fingerprint(obj):
    return hashlib.sha256(orjson.dumps(obj, option=orjson.OPT_SORT_KEYS)).hexdigest()


def dump(path, obj):
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_bytes(orjson.dumps(obj, option=orjson.OPT_SORT_KEYS) + b"\n")


def table(path, header, rows):
    path.parent.mkdir(exist_ok=True, parents=True)
    with path.open("w", encoding="utf8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header.split())
        w.writerows(rows)


def budget(root, required, *, sample=False):
    disk = shutil.disk_usage(root)
    reserve = 20 * 2**30 if sample else max(20 * 2**30, disk.total // 20)
    if disk.free < required + reserve:
        raise OSError(f"Disk reserve: need {required} bytes above reserve")


def asof(d):
    return f"{d[:4]}-{d[4:6]}-{d[6:]}T18:00:00+08:00"


def refs(history, ids, n):
    arr = np.full((len(ids), n, 2), -1, dtype="<i4")
    for j, (i, m) in enumerate(list(history)[-n:], start=max(0, n - len(history))):
        rows = np.array([m.get(k, -1) for k in ids], dtype=int)
        valid = rows >= 0
        arr[valid, j, 0] = i
        arr[valid, j, 1] = rows[valid]
    return arr


def read_summary(stage, d, settings, full=True):
    src = json.loads((stage / d / "source.json").read_bytes())
    name = f"hs_quant_base_{d}.json"
    report = Path(settings["pit_report_dir"]) / d[:4]
    expected = json.loads((report / "manifest.json").read_bytes())["outputs"][name]
    if src["day"] != d or src["sha256"] != expected["sha256"]:
        raise ValueError("Source mismatch")
    for file in ("summary.npz", "intraday.parquet") if full else ("summary.npz",):
        if src["files"][file] != digest(stage / d / file):
            raise ValueError("Damaged stage")
    with np.load(stage / d / "summary.npz", allow_pickle=False) as z:
        return dict(z), src


class Builder:
    def __init__(self, master, calendar, status=None):
        self.status = status
        self.master = master
        self.calendar = calendar
        self.axis = {k: i for i, k in enumerate(sorted(master))}
        self.rolling = Rolling()
        self.history = deque(maxlen=60)
        self.chain = ""
        self.last = -1

    def process(self, stage, d, settings, folder=None, universe=None):
        import bisect

        i = self.calendar.index(d)
        if self.last >= 0 and i != self.last + 1:
            raise ValueError("Session gap")
        self.last = i
        raw, src = read_summary(stage, d, settings, folder is not None)
        obs = {str(k): j for j, k in enumerate(raw["ids"])}
        if len(obs) != len(raw["ids"]):
            raise ValueError("Duplicate stable ID")
        ids = [k for k in self.axis if self.master[k][0] <= d < self.master[k][1]]
        n = len(ids)
        active = {k: j for j, k in enumerate(ids)}
        src["unlisted"] = sorted(obs.keys() - active.keys())
        src["absent"] = len(active.keys() - obs.keys())
        if folder is not None:
            recovered = recover_legacy(raw, d, settings["sw2_dependencies"])
            src["sw2_recovered"] = len(recovered)
            if recovered:
                src["sw2_membership_sha256"] = fingerprint(
                    [[str(raw["legacy_sw2"][j]), name] for j, name in recovered.items()]
                )
                self.chain = fingerprint([self.chain, src["sw2_membership_sha256"]])
        self.chain = fingerprint([self.chain, src["sha256"], ids])
        ix = np.array([self.axis[k] for k in ids])
        dst = np.array([j for j, k in enumerate(ids) if k in obs], int)
        idx = np.array([obs[k] for k in ids if k in obs], int)
        daily = {}
        for k in FIELDS:
            x = np.full(len(self.axis), np.nan)
            x[ix[dst]] = raw[k][idx]
            daily[k] = x
        with np.errstate(invalid="ignore", divide="ignore"):
            values = self.rolling.daily(daily)
        self.history.append((i, active))
        if folder is None:
            return src
        folder.mkdir(parents=True)
        daily = {k: v[ix] for k, v in {**daily, **values}.items()}
        symbols = [str(raw["symbols"][obs[k]]) if k in obs else "" for k in ids]
        reasons = []
        for k in ids:
            j = obs.get(k)
            st = self.status.get(k, d) if self.status else -1
            if j is not None and d < "20200101":
                st = int(raw["st"][j])
            if j is None:
                r = "no_bar"
            elif st < 0:
                r = "unknown_status"
            elif st:
                r = "st"
            elif raw["minutes"][j] != 240:
                r = "partial"
            elif raw["volume"][j] <= 0:
                r = "zero_volume"
            elif (
                self.status.age(k, d)
                if self.status
                else i - bisect.bisect_left(self.calendar, self.master[k][0])
            ) < 20:
                r = "young"
            else:
                r = ""
            reasons.append(r)
        table(
            folder / "rows.csv",
            "row_idx trade_date security_id symbol feature_as_of",
            ((j, d, k, symbols[j], asof(d)) for j, k in enumerate(ids)),
        )
        if universe:
            table(
                universe / "securities.csv",
                "row_idx signal_date security_id symbol as_of eligible_t reason",
                (
                    (j, d, k, symbols[j], asof(d), int(not reasons[j]), reasons[j])
                    for j, k in enumerate(ids)
                ),
            )
            ref = refs(self.history, ids, 60)
            for name, x in {
                "daily": ref,
                "intraday": ref[:, -5:],
                "liquidity": ref[:, -1],
                "market": np.array(
                    [[-1, -1]] * max(0, 20 - len(self.history))
                    + [[t, 0] for t, _ in list(self.history)[-20:]],
                    dtype="<i4",
                ),
            }.items():
                np.savez_compressed(
                    universe / (name + "_ref.npz"), ref=np.ascontiguousarray(x)
                )
        bars = {}
        data = pq.read_table(
            stage / d / "intraday.parquet", columns=list(FIELDS), use_threads=False
        )
        for k in FIELDS:
            x = np.full((n, 48), np.nan)
            x[dst] = data[k].to_numpy().reshape(-1, 48)[idx]
            bars[k] = x
        weights = np.full(n, np.nan)
        weights[dst] = raw["weight"][idx]
        with np.errstate(invalid="ignore", divide="ignore"):
            intra, liq = intraday(bars, weights)
        liq["zero_fraction"] = np.where(
            np.isfinite(bars["volume"]).all(1), liq["zero_fraction"], np.nan
        )
        industry, cap, src["exposures"] = derive(
            raw, idx, dst, self.calendar[i - 1] if i else None, daily, weights
        )
        for name in (
            "ret1",
            "ret5",
            "ret20",
            "ret60",
            "volatility20",
            "ma20_gap",
            "rsi14",
            "amount",
            "range20",
            "amihud20",
        ):
            for suffix, x in cross_section(daily[name], industry, cap).items():
                daily[name + "_" + suffix] = x
        ret = daily["ret1"]
        valid = ret[np.isfinite(ret)]
        market = {
            "mean_return": [valid.mean() if valid.size else np.nan],
            "breadth": [(valid > 0).mean() if valid.size else np.nan],
            "dispersion": [valid.std() if valid.size else np.nan],
            "amount": [
                np.nansum(daily["amount"])
                if np.isfinite(daily["amount"]).any()
                else np.nan
            ],
        }
        groups = {
            "daily": daily,
            "intraday": {**bars, **intra},
            "liquidity": liq,
            "market": market,
        }
        missing = []
        for name, cols in groups.items():
            step = 48 if name == "intraday" else 1
            count = 1 if name == "market" else n
            keys = {
                "trade_date": np.full(count * step, d),
                "row_idx": np.repeat(np.arange(count, dtype="<i4"), step),
            }
            if name != "market":
                keys.update(security_id=np.repeat(ids, step))
            if step == 48:
                keys.update(bucket_idx=np.tile(np.arange(48, dtype="uint8"), n))
            for k, x in cols.items():
                arr = np.asarray(x, dtype="float32").ravel()
                if arr.size != count * step:
                    raise ValueError(k)
                keys[k] = arr
                good = int(np.isfinite(arr).sum())
                missing.append(
                    [
                        d,
                        name + "." + k,
                        arr.size,
                        good,
                        arr.size - good,
                        "missing_or_warmup" if good < arr.size else "",
                    ]
                )
            write_table(
                folder / (name + ".parquet"), keys, 256 * 48 if step == 48 else 1024
            )
        table(
            folder / "missing.csv",
            "date feature_id eligible valid missing reason",
            missing,
        )
        dump(
            folder / "lineage.jsonl",
            {
                "trade_date": d,
                "source_id": d,
                "source_hash": src["sha256"],
                "dependency_hash": self.chain,
                "row_idx": [0, n - 1],
                "groups": list(groups),
                "published_at": None,
                "first_seen_at": None,
                "available_at": None,
                "revision": None,
            },
        )
        src.update(
            groups={k: list(v) for k, v in groups.items()},
            count=n,
            eligible=reasons.count(""),
            unknown=reasons.count("unknown_status"),
        )
        return src


def schema(groups):
    return {
        "version": "f003",
        "groups": groups,
        "reason_codes": ["missing_or_warmup"],
        "session_buckets": [
            {"start": MINUTES[i], "end": MINUTES[i + 4], "auction": "as_supplied"}
            for i in range(0, 240, 5)
        ],
        "features": [
            {
                "feature_id": g + "." + k,
                "family": g,
                "column_index": i,
                "storage_column": k,
                "dtype": "float32",
                "formula_version": "f003",
                "source_fields": list(FIELDS)
                + (
                    ["i.minute_turnover_reference", "i.adjustment_weight"]
                    if k == "float_cap_est_yi" or k.endswith(("_size", "_joint"))
                    else []
                )
                + (
                    [
                        "i.sector_list",
                        "i.sector_list_as_of_date",
                        "i.sector_list_available_date",
                    ]
                    if k.startswith("sw2_") or k.endswith(("_industry", "_joint"))
                    else []
                ),
                "missing_policy": "null",
                "available_at_rule": "unverified",
                "train_inference_parity": "unverified",
            }
            for g, cols in groups.items()
            for i, k in enumerate(cols)
        ],
    }
