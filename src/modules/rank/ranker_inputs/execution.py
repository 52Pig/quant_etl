"""Immutable, dated execution facts. No future label is used to infer a trade."""

import csv
import json
import time
from bisect import bisect_left, bisect_right
from collections import defaultdict
from pathlib import Path

import numpy as np

from .shards import digest
from .sources import calendar, mapping, records, roster


class Status:
    def __init__(self, cfg, aliases):
        import gzip
        import hashlib

        with gzip.open(cfg["listing_calendar"]) as f:
            previous = [
                json.loads(line)["data"]["datetime"].replace("-", "") for line in f
            ]
        previous = [d for d in previous if d < "20000101"]
        if previous != sorted(set(previous)) or len(previous) < 20:
            raise ValueError("Invalid listing calendar")
        if (
            hashlib.sha256("\n".join(previous).encode()).hexdigest()
            != cfg["listing_days_sha256"]
        ):
            raise ValueError("Listing calendar dates changed")
        sessions = previous + calendar(cfg["dependencies"])
        self.positions = {d: i for i, d in enumerate(sessions)}
        self.listings = {
            s: bisect_left(sessions, r[0])
            for s, r in roster(cfg["dependencies"], aliases).items()
        }
        path = Path(cfg["market_snapshot"]) / "point_in_time_status.csv"
        if digest(path) != cfg["status_sha256"]:
            raise ValueError("Status snapshot changed")
        values = defaultdict(dict)
        with path.open(encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):
                s = aliases.get(r["symbol"], r["symbol"])
                d = r["date"].replace("-", "")
                v = {"true": 1, "false": 0}.get(r["is_st"].lower(), -1)
                if values[s].setdefault(d, v) != v:
                    raise ValueError("Conflicting status")
        self.timeline = {s: sorted(t.items()) for s, t in values.items()}

    def age(self, s, d):
        return self.positions[d] - self.listings[s]

    def get(self, s, d):
        t = self.timeline.get(s, ())
        i = bisect_right(t, (d, 2))
        return t[i - 1][1] if i else -1


def states(s, d, prices, volume, factor, ref, age, st, limits):
    if volume == 0:
        return "suspended", "suspended"
    unknown = ("unknown", "unknown")
    o, h, l, c = prices
    if volume < 0 or factor <= 0 or l <= 0 or l > min(o, c) or h < max(o, c):
        return unknown
    if limits:
        up, down = limits
    else:
        bj = s.startswith(("4", "8", "92"))
        if ref <= 0 or age < 5 or st < 0 or (bj and d < "20211115"):
            return unknown
        growth = s.startswith("688") or (
            s.startswith(("300", "301")) and d >= "20200824"
        )
        rate = 30 if bj else 20 if growth else 5 if st else 10
        up = max(ref + 1, (ref * (100 + rate) + 50) // 100)
        down = max(1, min(ref - 1, (ref * (100 - rate) + 50) // 100))
    if h > up or l < down:
        return unknown
    return (
        "open_limit_up" if o >= up else "ok",
        "close_limit_down" if c <= down else "ok",
    )


class Execution:
    def __init__(self, cfg, signals):
        dep = cfg["dependencies"]
        aliases = mapping(dep)
        timeline = Status(cfg, aliases)
        master = roster(dep, aliases)
        sessions = calendar(dep)
        self.dates = {d: i for i, d in enumerate(signals)}
        self.ids = {s: i for i, s in enumerate(sorted(master))}
        self.raw = np.zeros((len(signals), len(master), 8), dtype="float64")
        self.codes = np.zeros((len(signals), len(master), 2), dtype="int8")
        self.names = ["unknown", "ok", "open_limit_up", "close_limit_down", "suspended"]
        root = Path(cfg["market_snapshot"])
        src = Path(cfg["targets"])
        expected = json.loads((src / "manifest.json").read_bytes())["input_sha256"]
        limits = {}
        for _, rows in records(dep, "stk_limit"):
            for r in rows:
                d = r["trade_date"]
                if d not in self.dates:
                    continue
                s = r["ts_code"][:6]
                if (
                    r["up_limit"]
                    and r["down_limit"]
                    and r["up_limit"] > r["down_limit"] > 0
                ):
                    limits[aliases.get(s, s), d] = (
                        round(r["up_limit"] * 100),
                        round(r["down_limit"] * 100),
                    )
        if signals[0] < "20200101":
            from .historical_execution import historical

            historical(self, cfg, expected, aliases, timeline, limits)
            if signals[-1] < "20200101":
                return
        positions = {d: i for i, d in enumerate(sessions)}
        start = time.monotonic()
        files = [
            (Path(k).name, v)
            for k, v in expected.items()
            if Path(k).parent.name == "daily_market"
        ]
        if not files:
            raise ValueError("No frozen daily files")
        for index, (name, sha) in enumerate(sorted(files)):
            if time.monotonic() - start > 300:
                raise TimeoutError("Execution snapshot read")
            if index % 1000 == 0:
                print("daily evidence", index, len(files), flush=True)
            path = root / "daily_market" / name
            if digest(path) != sha:
                raise ValueError(f"Daily snapshot changed {name}")
            s = aliases.get(path.stem, path.stem)
            if s not in self.ids:
                continue
            j = self.ids[s]
            last = None
            with path.open(encoding="utf-8-sig") as f:
                rows = csv.reader(f)
                if next(rows) != [
                    "date",
                    "open",
                    "high",
                    "low",
                    "close",
                    "volume",
                    "amount",
                    "adj_factor",
                    "prev_close",
                ]:
                    raise ValueError("Daily schema")
                for row in rows:
                    d = row[0].replace("-", "")
                    if d not in self.dates or d < "20200101":
                        continue
                    i = self.dates[d]
                    data = np.array([float(v) if v else np.nan for v in row[1:]])
                    if self.raw[i, j, 6] > 0 and not np.allclose(
                        data[:7], self.raw[i, j, :7], atol=1e-6, rtol=0
                    ):
                        raise ValueError(f"Conflicting daily alias {s} {d}")
                    self.raw[i, j] = data
                    if not np.isfinite(data[:7]).all():
                        continue
                    px = [round(v * 100) for v in data[:4]]
                    ref = round(data[7] * 100) if np.isfinite(data[7]) else 0
                    if ref <= 0 and last and last[:2] == (positions[d] - 1, data[6]):
                        ref = last[2]
                    last = (positions[d], data[6], px[3])
                    pair = states(
                        s,
                        d,
                        px,
                        data[4],
                        data[6],
                        ref,
                        timeline.age(s, d),
                        timeline.get(s, d),
                        limits.get((s, d)),
                    )
                    self.codes[i, j] = [self.names.index(v) for v in pair]

    def facts(self, s, d):
        i, j = self.dates[d], self.ids[s]
        v = self.raw[i, j]
        a, b = self.codes[i, j]
        result = {"entry_state": self.names[a], "exit_state": self.names[b]}
        if v[6] > 0 and np.isfinite(v[:7]).all():
            result.update(
                entry_high=str(round(v[1] * 100) / 100),
                entry_factor=str(v[6]),
                exit_close=str(round(v[3] * 100) / 100),
                exit_factor=str(v[6]),
            )
        return result
