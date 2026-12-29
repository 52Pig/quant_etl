"""Causal price features. Axis zero is time, columns are stable securities."""

from collections import deque

import numpy as np


def ratio(a, b):
    return np.divide(a, b, out=np.full(np.broadcast(a, b).shape, np.nan), where=b != 0)


def cross_section(x, industry=None, cap=None):
    """Robust cross section. Unknown controls never become a zero exposure."""
    x = np.asarray(x, float)
    good = np.isfinite(x)
    out = {k: np.full_like(x, np.nan) for k in ("center", "z", "pct")}
    if industry is not None:
        out["industry"] = np.full_like(x, np.nan)
    if cap is not None:
        out["size"] = np.full_like(x, np.nan)
        if industry is not None:
            out["joint"] = np.full_like(x, np.nan)
    if good.sum() < 30:
        return out
    y = x[good]
    med = np.median(y)
    radius = 5 * 1.4826 * np.median(abs(y - med))
    w = np.clip(y, med - radius, med + radius) if radius else y
    c = w - w.mean()
    out["center"][good] = c
    out["z"][good] = c / max(w.std(), 1e-12)
    _, idx, n = np.unique(y, return_inverse=True, return_counts=True)
    out["pct"][good] = (np.cumsum(n) - (n + 1) / 2)[idx] / (len(y) - 1)
    clipped = np.full_like(x, np.nan)
    clipped[good] = w
    if industry is not None:
        industry = np.asarray(industry)
        out["industry"] = demean(clipped, industry)
    if cap is not None:
        size = np.log(np.where(np.asarray(cap) > 0, cap, np.nan))
        mask = good & np.isfinite(size)
        for key in ["size", "joint"] if industry is not None else ["size"]:
            a = np.where(mask, clipped, np.nan)
            b = np.where(mask, size, np.nan)
            if key == "joint":
                a, b = demean(a, industry), demean(b, industry)
            elif mask.any():
                a[mask] -= a[mask].mean()
                b[mask] -= b[mask].mean()
            v = np.nansum(b * b)
            out[key] = (
                a - b * np.nansum(a * b) / v
                if v and np.isfinite(b).sum() >= 30
                else np.full_like(x, np.nan)
            )
    return out


def demean(x, groups):
    result = np.full_like(x, np.nan)
    for k in np.unique(groups):
        if not k:
            continue
        mask = (groups == k) & np.isfinite(x)
        if mask.sum() >= 10:
            result[mask] = x[mask] - x[mask].mean()
    return result


class Rolling:
    def __init__(self):
        self.state = {}
        self.windows = {}

    def lag(self, key, x, n=1):
        q = self.windows.setdefault(key, deque(maxlen=n))
        prev = q[0] if len(q) == n else np.full_like(x, np.nan)
        q.append(x)
        return prev

    def ema(self, key, x, n, alpha=None):
        count, old = self.state.get(key, (0, 0))
        count = np.where(np.isfinite(x), count + 1, 0)
        k = 2 / (n + 1) if alpha is None else alpha
        y = np.where(
            count == 1,
            x,
            np.where(
                count <= n, old + (x - old) / np.maximum(count, 1), old + k * (x - old)
            ),
        )
        self.state[key] = count, y
        return np.where(count >= n, y, np.nan)

    def momentum(self, close, high, low, intraday=False):
        out = {}
        prev = self.lag("previous", close)
        delta = close - prev
        tr = np.maximum(high, prev) - np.minimum(low, prev)
        up = high - self.lag("high", high)
        down = self.lag("low", low) - low
        for n in (6, 14) if intraday else (2, 6, 12, 14, 24):
            gain = self.ema(f"g{n}", np.maximum(delta, 0), n, 1 / n)
            change = self.ema(f"d{n}", abs(delta), n, 1 / n)
            out[f"rsi{n}"] = np.where(change == 0, 50, 100 * ratio(gain, change))
        for n in (14,) if intraday else (7, 10, 14, 20, 28):
            atr = self.ema(f"atr{n}", tr, n, 1 / n)
            out[f"atr{n}"] = atr
            if intraday:
                continue
            valid = np.isfinite(up + down)
            pos = self.ema(
                f"pos{n}",
                np.where(valid, np.where(up > down, np.maximum(up, 0), 0), np.nan),
                n,
                1 / n,
            )
            neg = self.ema(
                f"neg{n}",
                np.where(valid, np.where(down > up, np.maximum(down, 0), 0), np.nan),
                n,
                1 / n,
            )
            out[f"adx{n}"] = self.ema(
                f"adx{n}", 100 * ratio(abs(pos - neg), pos + neg), n, 1 / n
            )
        for fast, slow, signal in (
            [(12, 26, 9)] if intraday else [(12, 26, 9), (6, 13, 5)]
        ):
            a = self.ema(f"fast{fast}", close, fast)
            b = self.ema(f"slow{slow}", close, slow)
            key = f"macd{fast}_{slow}_{signal}"
            out[key] = a - b
            out[key + "_signal"] = self.ema(key, a - b, signal)
            out[key + "_hist"] = 2 * (a - b - out[key + "_signal"])
            if intraday:
                out.update(ema12=a, ema26=b)
        return out, tr

    def daily(self, row):
        c, h, l, o, v, a = [
            row[k] for k in ("close", "high", "low", "open", "volume", "amount")
        ]
        out, tr = self.momentum(c, h, l)
        prev = self.lag("pd", c)
        ret = ratio(c, prev) - 1
        out.update(
            gap=ratio(o, prev) - 1,
            body=ratio(c - o, h - l),
            location=ratio(c - l, h - l),
            shadow_up=ratio(h - np.maximum(c, o), h - l),
            shadow_down=ratio(np.minimum(c, o) - l, h - l),
            open_return=ratio(c, o) - 1,
            obv_change=np.sign(c - prev) * v,
            pdh=self.lag("pdh", h),
            pdl=self.lag("pdl", l),
        )
        for k, x in {
            "c": c,
            "h": h,
            "l": l,
            "v": v,
            "a": a,
            "r": ret,
            "tr": tr,
            "obv": out["obv_change"],
        }.items():
            self.windows.setdefault(k, deque(maxlen=251)).append(x)

        def window(k, n):
            q = self.windows[k]
            if len(q) < n:
                return np.full((1, len(c)), np.nan)
            return np.stack(list(q)[-n:])

        for n in (1, 2, 3, 5, 10, 20, 40, 60, 120, 250):
            start = self.windows["c"][-1 - n] if len(self.windows["c"]) > n else np.nan
            out[f"ret{n}"] = ratio(c, start) - 1
        for n in (5, 10, 20, 30, 50, 60, 120, 200, 250):
            x = window("c", n)
            ma = x.mean(0)
            ema = self.ema(f"ema{n}", c, n)
            for name, z in [("ma", ma), ("ema", ema)]:
                key = name + str(n)
                out[key] = z
                out[key + "_gap"] = ratio(c, z) - 1
                out[key + "_slope5"] = ratio(z, self.lag(key, z, 5)) - 1
            if n in (10, 20, 60):
                std = x.std(0)
                out[f"boll_pos{n}"] = 0.5 + ratio(c - ma, 4 * std)
                out[f"boll_width{n}"] = ratio(4 * std, ma)
                out[f"z_time{n}"] = ratio(c - ma, std)
                out[f"ker{n}"] = ratio(
                    abs(c - window("c", n + 1)[0]),
                    abs(np.diff(window("c", n + 1), axis=0)).sum(0),
                )
        for n in (5, 10, 14, 20, 60, 120):
            high, low = window("h", n).max(0), window("l", n).min(0)
            x, r = window("c", n), window("r", n)
            out[f"volatility{n}"] = r.std(0)
            out[f"downside{n}"] = (np.minimum(r, 0) ** 2).mean(0)
            out[f"drawdown{n}"] = (ratio(x, np.maximum.accumulate(x, axis=0)) - 1).min(
                0
            )
            out[f"range{n}"] = ratio(high, low) - 1
            out[f"high_gap{n}"] = ratio(c, high) - 1
            out[f"low_gap{n}"] = ratio(c, low) - 1
            if n in (14, 20):
                out[f"chop{n}"] = (
                    100 * np.log(ratio(window("tr", n).sum(0), high - low)) / np.log(n)
                )
            if n == 14:
                out["rsv14"] = 100 * ratio(c - low, high - low)
                out["k"] = self.ema("k", out["rsv14"], 1, 1 / 3)
                out["d"] = self.ema("d", out["k"], 1, 1 / 3)
                out["j"] = 3 * out["k"] - 2 * out["d"]
            if n in (5, 10, 20, 60):
                adv = window("a", n)
                vol = window("v", n)
                out[f"volume_ratio{n}"] = ratio(v, vol.mean(0))
                out[f"amount_ratio{n}"] = ratio(a, adv.mean(0))
                out[f"amount_cv{n}"] = ratio(adv.std(0), adv.mean(0))
                out[f"amihud{n}"] = ratio(abs(r) * 1e8, adv).mean(0)
                out[f"net_volume{n}"] = ratio(window("obv", n).sum(0), vol.sum(0))
        for n in (10, 20):
            er = out[f"ker{n}"]
            k = (er * (2 / 3 - 2 / 31) + 2 / 31) ** 2
            key = f"kama{n}"
            last = self.state.get(key, np.full_like(c, np.nan))
            seed = np.where(np.isfinite(last), last, window("c", n).mean(0))
            self.state[key] = out[key] = seed + k * (c - seed)
        atr = out["atr10"]
        top, bottom = (h + l) / 2 + 3 * atr, (h + l) / 2 - 3 * atr
        oldtop, oldbot, trend = self.state.get("super", (top, bottom, 1))
        top = np.where((prev <= oldtop) & (top > oldtop), oldtop, top)
        bottom = np.where((prev >= oldbot) & (bottom < oldbot), oldbot, bottom)
        trend = np.where(c > top, 1, np.where(c < bottom, -1, trend))
        trend = np.where(
            np.isfinite(atr), np.where(np.isfinite(trend), trend, 1), np.nan
        )
        self.state["super"] = top, bottom, trend
        out["supertrend_direction"] = trend
        out["atr_pct"] = ratio(out["atr14"], c)
        out["squeeze_ratio"] = ratio(2 * window("c", 20).std(0), 1.5 * out["atr20"])
        level, var = self.state.get(
            "kalman", (np.full_like(c, np.nan), np.ones_like(c))
        )
        price = np.log(np.where(c > 0, c, np.nan))
        new = ~np.isfinite(level)
        var = np.where(new, 1.0, var + 0.01)
        innovation = price - level
        level = np.where(new, price, level + var / (1 + var) * innovation)
        self.state["kalman"] = level, np.where(new, 1.0, var / (1 + var))
        out.update(kalman_innovation=innovation, kalman_gap=price - level)
        return out


def intraday(bars, weights):
    o, c, h, l, v, a = (
        bars[k] for k in ("open", "close", "high", "low", "volume", "amount")
    )
    roll = Rolling()
    seq = []
    for t in range(48):
        item, _ = roll.momentum(c[:, t], h[:, t], l[:, t], True)
        seq.append(item)
    features = {k: np.stack([item[k] for item in seq], 1) for k in seq[0]}
    features["vwap"] = ratio(a, v) * weights[:, None]
    features["return"] = ratio(c, o) - 1
    features["amount_fraction"] = ratio(a, a.sum(1)[:, None])
    features["volume_fraction"] = ratio(v, v.sum(1)[:, None])
    ret = np.diff(np.log(np.column_stack((o[:, 0], c))), axis=1)
    liq = {
        "realized_var": (ret**2).sum(1),
        "rv_up": (np.maximum(ret, 0) ** 2).sum(1),
        "rv_down": (np.minimum(ret, 0) ** 2).sum(1),
        "concentration": (features["amount_fraction"] ** 2).sum(1),
        "zero_fraction": (v == 0).mean(1),
        "vwap_gap": ratio(c[:, -1], ratio(a.sum(1), v.sum(1)) * weights) - 1,
    }
    for n in (3, 6, 12, 24):
        for label, part in [("first", slice(None, n)), ("last", slice(-n, None))]:
            key = f"{label}{5 * n}"
            liq[key + "_return"] = ratio(c[:, part][:, -1], o[:, part][:, 0]) - 1
            liq[key + "_amount"] = features["amount_fraction"][:, part].sum(1)
            liq[key + "_volume"] = features["volume_fraction"][:, part].sum(1)
    return features, liq
