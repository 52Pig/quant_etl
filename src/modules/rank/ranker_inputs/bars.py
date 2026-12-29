"""Read one immutable PIT file. No label or candidate inputs."""

import hashlib
import json
from pathlib import Path

import numpy as np
import orjson
import pyarrow as pa
import pyarrow.parquet as pq

from .exposures import metadata
from .pipeline import BASIS

MINUTES = tuple(
    f"{m // 60:02d}{m % 60:02d}00"
    for base in (570, 780)
    for m in range(base + 1, base + 121)
)
SLOT = {key: i for i, key in enumerate(MINUTES)}
FIELDS = ("open", "close", "high", "low", "volume", "amount")


def write_table(path, columns, group=1024):
    arrays = {}
    for k, v in columns.items():
        v = np.asarray(v)
        if v.dtype.kind == "f":
            v = v.astype("float32")
            arrays[k] = pa.array(v, mask=~np.isfinite(v))
        else:
            arrays[k] = pa.array(v)
    # Keep OHLC together: repeated adjacent prices compress better as plain values.
    split = [
        k
        for k, a in arrays.items()
        if pa.types.is_float32(a.type) and k not in {"open", "high", "low", "close"}
    ]
    pq.write_table(
        pa.table(arrays),
        path,
        compression="zstd",
        row_group_size=group,
        use_dictionary=False,
        compression_level=7 if "row_idx" in arrays else 3,
        use_byte_stream_split=split,
        write_statistics=["row_idx"] if "row_idx" in arrays else False,
    )


def check_info(info, day):
    anchor = info.get("adjustment_anchor_date", "")
    if (
        info["schema_version"] != 3
        or info["trade_date"] != day
        or info["adjustment_basis"] != BASIS
        or info["front_adjusted"] is not False
        or info["adjustment_basis_uses_future_actions"] is not False
        or not anchor
        or len(anchor) != 8
        or not anchor.isdigit()
        or anchor > day
        or info["adjustment_weight"] <= 0
        or info["adjustment_offset"] != 0
    ):
        raise ValueError(f"Invalid PIT metadata on {day}")


def dated_st(info, day):
    from .exposures import valid_day

    if info.get("historical_name_status") != "available" or not info.get("name"):
        return -1
    for key in ("name_as_of_date", "name_available_date"):
        if not valid_day(info.get(key)) or info[key] > day:
            return -1
    return int("ST" in info["name"].upper())


def read_pit(settings, day, aliases):
    name = f"hs_quant_base_{day}.json"
    reports = Path(settings["pit_report_dir"]) / day[:4]
    annual = json.loads((reports / "acceptance.json").read_bytes())
    if (
        annual["status"] != "full_year_source_pass"
        or not annual["output_readback_hashes_pass"]
    ):
        raise ValueError("Unaccepted year")
    expected = json.loads((reports / "manifest.json").read_bytes())["outputs"][name]
    size = int(expected["security_days"])
    values = np.full((size, 240, 6), np.nan)
    weight = np.zeros(size)
    ids, symbols, seen, facts = [], [], set(), {}
    status = []
    exposures = []
    legacy_sw2 = []
    digest = hashlib.sha256()
    stamps = [day + m for m in MINUTES]
    with (Path(settings["pit_dir"]) / day[:4] / name).open("rb") as source:
        for line in source:
            digest.update(line)
            ((symbol, obj),) = orjson.loads(line).items()
            sid = aliases.get(symbol, symbol)
            if symbol in seen or obj["code"].split(".")[0] != symbol:
                raise ValueError(f"Duplicate or invalid ID {symbol}")
            seen.add(symbol)
            check_info(obj["i"], day)
            w = obj["i"]["adjustment_weight"]
            if sid != symbol or sid in aliases.values():
                fact = (hashlib.sha256(orjson.dumps(obj["d"])).digest(), w)
                if sid in facts:
                    if facts[sid] != fact:
                        raise ValueError(f"Conflicting alias facts {day} {sid}")
                    continue
                facts[sid] = fact
            i = len(ids)
            weight[i] = w
            ids.append(sid)
            symbols.append(symbol)
            info = obj["i"]
            exposures.append(metadata(info, obj["code"], day, aliases))
            legacy_sw2.append(
                obj["code"]
                if info.get("sector_list_scope")
                == "local_reference_snapshot; not_point_in_time"
                and info.get("sector_list_available_date") in (None, "")
                else ""
            )
            status.append(dated_st(info, day))
            rows = obj["d"]
            times = [r[0] for r in rows]
            if times == stamps:
                values[i] = [r[1:7] for r in rows]
            else:
                if (
                    not times
                    or times != sorted(set(times))
                    or any(t[:8] != day for t in times)
                ):
                    raise ValueError(f"Wrong minute sequence {day} {sid}")
                slots = [SLOT[t[8:]] for t in times]
                values[i, slots] = [r[1:7] for r in rows]
    if len(seen) != size or digest.hexdigest() != expected["sha256"]:
        raise ValueError("PIT hash or row mismatch")
    if (values < 0).any() or np.isinf(values).any():
        raise ValueError("Bad bar values")
    o, c, h, low = values[:, :, :4].transpose(2, 0, 1)
    bad = (h < np.maximum(o, c)) | (low > np.minimum(o, c))
    values[bad] = np.nan
    values[:, :, 4] *= 100
    values[:, :, 5] *= 10000
    return (
        ids,
        symbols,
        weight[: len(ids)],
        values[: len(ids)],
        digest.hexdigest(),
        np.array(status, dtype="int8"),
        {
            **dict(zip(("shares", "share_date", "sw2", "allowed"), zip(*exposures))),
            "legacy_sw2": legacy_sw2,
            "bad_ohlc": bad.sum(axis=1)[: len(ids)],
        },
    )


def aggregate(values, width):
    blocks = values.reshape(len(values), -1, width, 6)
    o, c, h, low, v, a = blocks.transpose(3, 0, 1, 2)
    count = np.isfinite(blocks).all(axis=3).sum(axis=2)
    out = {
        "open": o[:, :, 0],
        "close": c[:, :, -1],
        "high": h.max(2),
        "low": low.min(2),
        "volume": v.sum(2),
        "amount": a.sum(2),
    }
    for k, x in out.items():
        out[k] = np.where(count == width, x, np.nan)
    out["minutes"] = count.astype("uint8")
    return out


def extract(settings, day, aliases, dest, include_intraday=True):
    ids, symbols, w, bars, sha, st, exposures = read_pit(settings, day, aliases)
    dest = Path(dest)
    dest.mkdir()
    daily = {k: x[:, 0] for k, x in aggregate(bars, 240).items()}
    np.savez_compressed(
        dest / "summary.npz",
        ids=ids,
        symbols=symbols,
        weight=w,
        st=st,
        **exposures,
        **daily,
    )
    names = ["summary.npz"]
    if include_intraday:
        five = aggregate(bars, 5)
        write_table(
            dest / "intraday.parquet", {k: x.ravel() for k, x in five.items()}, 256 * 48
        )
        names.append("intraday.parquet")
    files = {k: hashlib.sha256((dest / k).read_bytes()).hexdigest() for k in names}
    (dest / "source.json").write_text(
        json.dumps(
            {
                "day": day,
                "files": files,
                "sha256": sha,
                "rows": len(ids),
                "complete": int((daily["minutes"] == 240).sum()),
                "bad_ohlc_minutes": int(np.sum(exposures["bad_ohlc"])),
            }
        ),
        encoding="utf8",
    )
    return day, len(ids)
