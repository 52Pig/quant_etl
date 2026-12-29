import gzip
import json
from pathlib import Path


def records(root, table):
    for path in sorted((Path(root) / table).glob("*.json.gz")):
        with gzip.open(path) as f:
            obj = json.load(f)
        data = obj["response"]["data"]
        yield (
            obj["request"]["params"],
            [dict(zip(data["fields"], row)) for row in data["items"]],
        )


def calendar(root):
    days = [
        r["cal_date"]
        for p, rows in records(root, "trade_cal")
        if p["exchange"] == "SSE"
        for r in rows
        if int(r["is_open"])
    ]
    if not days or len(set(days)) != len(days):
        raise ValueError("Missing or duplicate sessions")
    return sorted(days)


def mapping(root):
    return {
        r["o_code"][:6]: r["n_code"][:6]
        for _, rows in records(root, "bse_mapping")
        for r in rows
    }


def roster(root, aliases):
    data = {}
    for params, rows in records(root, "stock_basic"):
        if params.get("list_status") not in ("L", "D"):
            continue
        for r in rows:
            s = r["symbol"]
            if (
                len(s) != 6
                or not s.isdigit()
                or s.startswith(("2", "9"))
                and not s.startswith("92")
            ):
                continue
            sid = aliases.get(s, s)
            a, b = r["list_date"], r.get("delist_date") or "99991231"
            if not a or sid in data:
                raise ValueError(f"Conflicting roster {s}")
            data[sid] = (a, b)
    if not data:
        raise ValueError("No roster")
    return data
