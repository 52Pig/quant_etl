"""Dated exposures from the PIT minute record. Never use post-close daily_basic."""

from datetime import date
from functools import lru_cache

import numpy as np


@lru_cache(maxsize=8192)
def valid_day(value):
    if (
        not isinstance(value, str)
        or len(value) != 8
        or not value.isascii()
        or not value.isdigit()
    ):
        return False
    try:
        date(int(value[:4]), int(value[4:6]), int(value[6:]))
    except ValueError:
        return False
    return True


def member_at(rows, day):
    """Match the upstream inclusive SW membership interval, never a year-end snapshot."""
    matches = set()
    for start, end, code, name in rows:
        if (
            valid_day(start)
            and start <= day
            and (not end or (valid_day(end) and day <= end))
            and name
        ):
            matches.add((code, name))
    names = {name for _, name in matches}
    codes = {code for code, _ in matches if code}
    return next(iter(names)) if len(names) == 1 and len(codes) <= 1 else ""


@lru_cache(maxsize=1)
def membership(root):
    from .sources import records

    result = {}
    for params, rows in records(root, "index_member_all"):
        for r in rows:
            if (
                not r.get("ts_code")
                or ("ts_code" in params and r["ts_code"] != params["ts_code"])
                or not r.get("l2_name")
            ):
                continue
            result.setdefault(r["ts_code"], []).append(
                (
                    r.get("in_date"),
                    r.get("out_date"),
                    r.get("l2_code"),
                    r["l2_name"],
                )
            )
    return result


def recover_legacy(raw, day, root):
    """Ignore retrospective snapshots. Reconstruct only the affected rows."""
    legacy = raw["legacy_sw2"]
    matches = {}
    for i in np.flatnonzero(legacy != ""):
        code = str(legacy[i])
        name = member_at(membership(root).get(code, ()), day)
        if name:
            matches[int(i)] = name
    if matches:
        names = raw["sw2"].tolist()
        for i, name in matches.items():
            names[i] = name
            raw["allowed"][i] = True
        raw["sw2"] = np.asarray(names)
    return matches


def same_security(code, ref_code, aliases):
    if code == ref_code:
        return True
    if not (
        aliases
        and isinstance(ref_code, str)
        and code.endswith(".BJ")
        and ref_code.endswith(".BJ")
        and len(code) == len(ref_code) == 9
    ):
        return False
    a, b = code[:6], ref_code[:6]
    return aliases.get(a, a) == aliases.get(b, b)


def metadata(info, code, day, aliases=None):
    ref = info.get("minute_turnover_reference") or {}
    shares = ref.get("float_share")
    ok = (
        info.get("minute_turnover_status") == "estimated_prior_session_float_share"
        and ref.get("source") == "tushare.daily_basic"
        and same_security(code, ref.get("ts_code"), aliases)
        and isinstance(shares, (int, float))
        and not isinstance(shares, bool)
        and np.isfinite(shares)
        and shares > 0
    )
    names = {
        s[4:].strip()
        for s in info.get("sector_list") or []
        if isinstance(s, str) and s.startswith("SW2:") and s[4:].strip()
    }
    effective = info.get("sector_list_as_of_date") or ""
    name = (
        next(iter(names))
        if (
            len(names) == 1
            and isinstance(effective, str)
            and valid_day(effective)
            and effective <= day
            and info.get("sector_list_source") == "tushare.index_member_all:SW"
            and info.get("sector_list_scope") == "dated_SW_industry_only"
        )
        else ""
    )
    # Historical training accepts dated SW2 references. Explicit late dates still veto.
    available = info.get("sector_list_available_date")
    allowed = available in (None, "") or (
        isinstance(available, str) and valid_day(available) and available < day
    )
    return (
        shares if ok else np.nan,
        str(ref.get("trade_date") or ""),
        name,
        bool(name and allowed),
    )


def float_cap(shares, dates, previous, close, weights):
    with np.errstate(invalid="ignore", divide="ignore", over="ignore"):
        cap = np.round(close / weights, 2) * shares / 10000
    return np.where(
        (dates == previous) & (weights > 0) & (cap > 0) & np.isfinite(cap), cap, np.nan
    )


def peers(daily, groups):
    """Equal-weight same-day SW2 peers excluding self. At least ten valid others."""
    _, ids = np.unique(groups, return_inverse=True)
    out = {}
    for k in ("ret1", "ret5", "ret20", "volatility20", "amount", "breadth"):
        x = daily["ret1" if k == "breadth" else k]
        good = (groups != "") & np.isfinite(x) & (daily["amount"] > 0)
        v = np.where(good, x > 0 if k == "breadth" else x, 0.0)
        count = np.bincount(ids, weights=good)[ids] - good
        total = np.bincount(ids, weights=v)[ids] - v
        y = total if k == "amount" else total / np.maximum(count, 1)
        out["sw2_" + k] = np.where(good & (count >= 10), y, np.nan)
        if k.startswith("ret"):
            out["sw2_excess_" + k] = x - out["sw2_" + k]
    return out


def derive(raw, idx, dst, previous, daily, weights):
    names = np.full(len(weights), "", dtype=raw["sw2"].dtype)
    names[dst] = raw["sw2"][idx]
    groups = names.copy()
    groups[dst[~raw["allowed"][idx]]] = ""
    cap = np.full(len(weights), np.nan)
    cap[dst] = float_cap(
        raw["shares"][idx],
        raw["share_date"][idx],
        previous,
        daily["close"][dst],
        weights[dst],
    )
    active = peers(daily, groups)
    report = {
        "float_cap_valid": int(np.isfinite(cap).sum()),
        "sw2_dated": int(np.count_nonzero(names != "")),
        "sw2_admitted": int(np.count_nonzero(groups != "")),
        "sw2_peer_valid": int(np.isfinite(active["sw2_ret1"]).sum()),
        "training_features": {},
    }
    for key, v in active.items():
        valid = v[np.isfinite(v)]
        report["training_features"][key] = {
            "count": len(valid),
            "mean": float(valid.mean()) if valid.size else None,
        }
    daily.update(float_cap_est_yi=cap, **active)
    return groups, cap, report
