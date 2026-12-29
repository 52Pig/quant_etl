"""Supervision only. Never imported by the feature builder."""

import csv
import json
from collections import Counter
from decimal import Decimal
from itertools import groupby

import pyarrow as pa
import pyarrow.parquet as pq

from .shards import digest


def read_v2(src, dates):
    manifest = json.loads((src / "manifest.json").read_bytes())
    byday = {}
    for month, days in groupby(dates, lambda d: d[:6]):
        name = "labels/" + month + ".csv"
        if digest(src / name) != manifest["outputs"][name]:
            raise ValueError("v2 checksum")
        selected = set(days)
        with (src / name).open(encoding="utf-8-sig", newline="") as f:
            for r in csv.DictReader(f):
                day = r["signal_date"].replace("-", "")
                if day not in selected:
                    continue
                key = r["security_id"]
                group = byday.setdefault(day, {})
                if key in group:
                    raise ValueError("Duplicate v2 ID")
                group[key] = {
                    k: r[k]
                    for k in (
                        "entry_date",
                        "entry_high",
                        "entry_factor",
                        "entry_state",
                        "forward_end_date",
                        "exit_state",
                        "exit_close",
                        "exit_factor",
                        "recall_target",
                        "rank_target",
                        "label_status",
                        "forward_return_5d",
                        "reason",
                    )
                }
        for d in sorted(selected):
            yield d, byday.pop(d)


def trade(a, b):
    buy, sell = a.get("entry_state"), b.get("exit_state")
    if buy in ("open_limit_up", "suspended") or sell in (
        "close_limit_down",
        "suspended",
    ):
        return (
            False,
            None,
            "valid",
            buy if buy in ("open_limit_up", "suspended") else sell,
        )
    if buy != "ok" or sell != "ok":
        return None, None, "unknown", "no_state"
    start = Decimal(a["entry_high"]) * Decimal(a["entry_factor"])
    end = Decimal(b["exit_close"]) * Decimal(b["exit_factor"])
    if min(start, end) <= 0:
        raise ValueError("Invalid trade")
    hit = end * 100 > start * 103
    return (
        hit,
        float(end / start - 1),
        "valid",
        "hit" if hit else "below_or_equal_threshold",
    )


def boolean(x):
    return {"true": True, "false": False, "": None}[x.lower()]


def maturity(day):
    """A-share calendar maturity; independent of file creation time."""
    return f"{day[:4]}-{day[4:6]}-{day[6:]}T15:00:00+08:00" if day else None


def supervise(root, src, dates, signals, evidence):
    if (
        dates != sorted(set(dates))
        or not signals
        or signals[0] not in dates
        or dates[dates.index(signals[0]) :][: len(signals)] != signals
    ):
        raise ValueError("Expected consecutive exchange sessions")

    # Price and execution evidence are independent of the v2 target membership.
    records = {}
    stream = iter(read_v2(src, signals))
    next_i = dates.index(signals[0])
    for day in signals:
        i = dates.index(day)
        while next_i <= i:
            d, rows = next(stream)
            if d != dates[next_i]:
                raise ValueError("Wrong day")
            for r in rows.values():
                for field, n in (("entry_date", 1), ("forward_end_date", 5)):
                    if r[field] and (
                        next_i + n >= len(dates)
                        or r[field].replace("-", "") != dates[next_i + n]
                    ):
                        raise ValueError("v2 offset")
            records[next_i] = rows
            next_i += 1
        records.pop(i - 1, None)
        dest = root / "targets/y003" / day
        dest.mkdir(parents=True)
        out = []
        counts = Counter()
        with (root / "universe/u002" / day / "securities.csv").open(
            encoding="utf8"
        ) as f:
            for item in csv.DictReader(f):
                sid = item["security_id"]
                r = records[i].get(sid, {})
                row = {
                    "row_idx": int(item["row_idx"]),
                    "signal_date": day,
                    "security_id": sid,
                    "symbol": item["symbol"],
                    "label_version": "y003",
                    "entry_date": dates[i + 1] if i + 1 < len(dates) else None,
                    "label_available_at": None,
                    "rank_target_available_at": None,
                    "rank_target_valid": False,
                    "rank_target": boolean(r.get("rank_target", "")),
                    "rank_snapshot_id": "v2",
                }
                entry = evidence.facts(sid, dates[i + 1]) if i + 1 < len(dates) else {}
                price = r.get("entry_high") or entry.get("entry_high")
                row["entry_high"] = float(price) if price else None
                row["entry_state"] = entry.get("entry_state")
                row["entry_factor"] = entry.get("entry_factor")
                for name, n in (("1d", 2), ("5d", 5), ("10d", 10)):
                    end = dates[i + n] if i + n < len(dates) else None
                    hit, ret, status, why = None, None, "not_matured", "not_matured"
                    sell = evidence.facts(sid, end) if end else {}
                    row["exit_state_" + name] = sell.get("exit_state")
                    row["exit_close_" + name] = sell.get("exit_close")
                    row["exit_factor_" + name] = sell.get("exit_factor")
                    if end and not r:
                        status = why = "outside_v2"
                    elif end and n == 5:
                        if (
                            entry.get("entry_state") != r["entry_state"]
                            or sell.get("exit_state") != r["exit_state"]
                        ):
                            raise ValueError(f"v2 execution mismatch {day} {sid}")
                        status, why = r["label_status"], r["reason"]
                        hit = boolean(r["recall_target"])
                        ret = (
                            float(r["forward_return_5d"])
                            if r["forward_return_5d"]
                            else None
                        )
                    elif end:
                        hit, ret, status, why = trade(entry, sell)
                    at = maturity(end)
                    valid = at is not None and status == "valid" and hit is not None
                    counts[name, "usable"] += int(valid)
                    counts[name, "usable_hits"] += int(valid and hit)
                    for k, v in {
                        "y": hit,
                        "exit_date": end,
                        "return_value": ret,
                        "status": status,
                        "valid": valid,
                        "available_at": at if valid else None,
                        "reason": why,
                    }.items():
                        row[("return" if k == "return_value" else k) + "_" + name] = v
                    counts[name, status] += 1
                    counts[name, "hits"] += int(hit is True)
                row.update(
                    forward_end_date=row["exit_date_5d"],
                    forward_return_5d=row["return_5d"],
                    label_status=row["status_5d"],
                    recall_target=row["y_5d"],
                )
                row["label_available_at"] = row["available_at_5d"]
                rank_at = row["available_at_5d"]
                if rank_at and row["valid_5d"] and row["rank_target"] is not None:
                    row["rank_target_valid"] = True
                    row["rank_target_available_at"] = rank_at
                    counts["rank", "usable"] += 1
                    counts["rank", "usable_hits"] += int(row["rank_target"])
                counts["rank", "valid"] += int(row["rank_target"] is not None)
                counts["rank", "hits"] += int(row["rank_target"] is True)
                counts["rank", "not_matured"] += int(not row["forward_end_date"])
                out.append(row)
        fields = []
        for k in out[0]:
            typ = pa.string()
            if k == "row_idx":
                typ = pa.int32()
            if k.startswith(("return_", "forward_return_")) or k == "entry_high":
                typ = pa.float64()
            if k.startswith(("y_", "valid_")) or k in (
                "rank_target",
                "recall_target",
                "rank_target_valid",
            ):
                typ = pa.bool_()
            fields.append((k, typ))
        pq.write_table(
            pa.Table.from_pylist(out, schema=pa.schema(fields)),
            dest / "labels.parquet",
            compression="zstd",
            row_group_size=1024,
        )
        for name in ("1d", "5d", "10d", "rank"):
            missing = counts[name, "not_matured"]
            yield [
                day,
                "y_" + name if name != "rank" else "rank_target",
                counts[name, "usable"],
                counts[name, "usable_hits"],
                len(out) - missing - counts[name, "usable"],
                missing,
                counts[name, "hits"],
                counts[name, "valid"],
            ]
