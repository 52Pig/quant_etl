"""Historical supervision only, using the v2 frozen PIT files."""

import hashlib
from pathlib import Path

import orjson

from .bars import check_info, dated_st
from .execution import states
from .shards import digest


def historical(evidence, cfg, expected, aliases, timeline, limits):
    path = Path(cfg["listing_calendar"])
    evidence.calendar_evidence = {
        "pre2000_dates_sha256": cfg["listing_days_sha256"],
        "v2_file": expected[str(path)],
        "actual_file": digest(path),
    }
    names = (
        "bar_open",
        "bar_high",
        "bar_low",
        "bar_close",
        "daily_volume",
        "daily_amount",
        "pre_close",
    )
    for d, i in evidence.dates.items():
        if d >= "20200101":
            continue
        path = Path(cfg["pit_dir"]) / d[:4] / f"hs_quant_base_{d}.json"
        sha = hashlib.sha256()
        seen = set()
        with path.open("rb") as f:
            for line in f:
                sha.update(line)
                ((sym, item),) = orjson.loads(line).items()
                sid = aliases.get(sym, sym)
                if sid not in evidence.ids:
                    continue
                if sid in seen:
                    raise ValueError("Duplicate historical ID")
                seen.add(sid)
                j = evidence.ids[sid]
                info = item["i"]
                check_info(info, d)
                weight = info["adjustment_weight"]
                post = info["post_close"]
                prices = [post.get(k) for k in names]
                if prices[4] == 0:
                    evidence.codes[i, j] = 4
                if any(v is None for v in prices[:5]):
                    continue
                px = [round(v / weight * 100) for v in prices[:4]]
                ref = round((prices[6] or 0) / weight * 100)
                if ref <= 0 and i > 0 and evidence.raw[i - 1, j, 6] == weight:
                    ref = round(evidence.raw[i - 1, j, 3] * 100)
                evidence.raw[i, j] = [
                    *(v / 100 for v in px),
                    prices[4],
                    prices[5] or 0,
                    weight,
                    ref / 100,
                ]
                pair = states(
                    sid,
                    d,
                    px,
                    prices[4],
                    weight,
                    ref,
                    timeline.age(sid, d),
                    dated_st(info, d),
                    limits.get((sid, d)),
                )
                evidence.codes[i, j] = [evidence.names.index(v) for v in pair]
        if sha.hexdigest() != expected[str(path)]:
            raise ValueError("Historical evidence changed")
        if i % 10 == 0:
            print("historical evidence", d, flush=True)
