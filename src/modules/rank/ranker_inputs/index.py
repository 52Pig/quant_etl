"""Fingerprint isolated day views; only a bounded window kept in memory."""

import csv
import hashlib
from collections import deque

import numpy as np
import orjson
import pyarrow.parquet as pq

from .shards import asof, budget, digest, dump, fingerprint, table


def read_ref(path):
    if path.suffix == ".npy":
        return np.load(path, mmap_mode="r", allow_pickle=False)
    with np.load(path, allow_pickle=False) as data:
        if data.files != ["ref"]:
            raise ValueError("Invalid reference archive")
        return data["ref"]


def describe(root, path, shard=None):
    rel = path.relative_to(
        root if path.is_relative_to(root) else root.parent
    ).as_posix()
    obj = {
        "path": rel,
        "bytes": path.stat().st_size,
        "sha256": digest(path),
        "shard_id": shard,
        "dtype": None,
        "shape": None,
        "role": path.stem,
    }
    if path.suffix in {".npz", ".npy"}:
        x = read_ref(path)
        if path.suffix == ".npz":
            obj.update(format="npz", compression="deflate", member="ref")
        obj.update(dtype=x.dtype.str, shape=list(x.shape))
    if path.suffix == ".parquet":
        meta = pq.read_metadata(path)
        cols = meta.num_columns
        groups = []
        for j in range(meta.num_row_groups):
            rg = meta.row_group(j)
            stats = rg.column(0 if shard is None else 1).statistics
            groups.append(
                {
                    "index": j,
                    "min_row_idx": stats.min,
                    "max_row_idx": stats.max,
                    "bytes": rg.total_byte_size,
                }
            )
        obj.update(
            format="parquet",
            compression="zstd",
            row_count=meta.num_rows,
            row_groups=groups,
            schema_hash=hashlib.sha256(
                meta.schema.to_arrow_schema().serialize().to_pybytes()
            ).hexdigest(),
        )
        if shard is not None:
            shape = [meta.num_rows, cols - (2 if path.stem == "market" else 3)]
            if path.stem == "intraday":
                shape = [meta.num_rows // 48, 48, cols - 4]
            obj.update(dtype="float32", shape=shape)
    return obj


def lines(path, items):
    with path.open("xb") as f:
        for item in sorted(items, key=lambda o: o["path"]):
            f.write(orjson.dumps(item) + b"\n")


def verify_refs(path, history):
    ids = history[-1][1]
    for name, size in (
        ("daily", 60),
        ("intraday", 5),
        ("liquidity", 1),
        ("market", 20),
    ):
        archive = path / (name + "_ref.npz")
        legacy = archive.with_suffix(".npy")
        if archive.exists() == legacy.exists():
            raise ValueError("Expected exactly one reference file")
        a = read_ref(archive if archive.exists() else legacy)
        u = 1 if name == "market" else len(ids)
        shape = (
            (size, 2) if name == "market" else ((u, 2) if size == 1 else (u, size, 2))
        )
        if a.shape != shape or a.dtype != np.dtype("<i4"):
            raise ValueError("Index contract")
        time_first = a.reshape(u, size, 2).transpose(1, 0, 2)
        pad = max(0, size - len(history))
        if (time_first[:pad] != -1).any():
            raise ValueError("Invalid pre-calendar reference")
        for x, (i, prior) in zip(time_first[pad:], list(history)[-size:]):
            if name == "market":
                if tuple(x[0]) != (i, 0):
                    raise ValueError("Bad market shard")
                continue
            ok = x[:, 0] == i
            if (
                (x[~ok] != -1).any()
                or (x[ok, 1] < 0).any()
                or (x[ok, 1] >= len(prior)).any()
            ):
                raise ValueError("Invalid time or row")
            if not np.array_equal(prior[x[ok, 1]], ids[ok]) or (
                not ok.all() and np.isin(ids[~ok], prior).any()
            ):
                raise ValueError("Wrong security")


def index(work, calendar, signals, *, cold=False):
    root = work / "pilot"
    shared = work / "shared/f003"
    train = root / "train"
    groups = []
    all_rows = hashlib.sha256()
    history = deque(maxlen=60)
    chunks = deque(maxlen=60)
    common = [
        describe(root, shared / "schema.json"),
        describe(root, root / "views/H.json"),
    ]
    base = {
        "contract": "atropos.ranker.v2",
        "universe_id": "u002",
        "feature_version": "f003",
        "feature_schema_version": "f003",
        "view_sha256": common[1]["sha256"],
        "acceptance_status": "unverified",
    }
    files = common + [describe(root, shared / "calendar.csv")]
    for pos, (i, d, stamp) in enumerate(calendar):
        if not cold and pos < 201:
            continue
        budget(work, 128 * 2**20, sample=cold and len(signals) <= 252)
        folder = shared / "features" / d[:6] / d
        with (folder / "rows.csv").open(encoding="utf8") as f:
            ids = np.array([r["security_id"] for r in csv.DictReader(f)])
        history.append((i, ids))
        block = [
            describe(root, path, i if path.suffix == ".parquet" else None)
            for path in folder.iterdir()
            if path.suffix == ".parquet" or path.name == "rows.csv"
        ]
        chunks.append(block)
        files.extend(block)
        if d not in signals:
            continue
        universe = root / "universe/u002" / d
        verify_refs(universe, history)
        h = hashlib.sha256()
        with (universe / "securities.csv").open(encoding="utf8") as f:
            rows = list(csv.DictReader(f))
        if len(rows) != len(ids):
            raise ValueError("Universe count")
        for j, r in enumerate(rows):
            if (
                r["security_id"] != ids[j]
                or int(r["row_idx"]) != j
                or r["signal_date"] != d
            ):
                raise ValueError("Universe key")
            line = orjson.dumps([d, "u002", j, r["security_id"]]) + b"\n"
            h.update(line)
            all_rows.update(line)
        sub = universe.relative_to(root).as_posix()
        groups.append(
            [d, stamp, "u002", len(ids), h.hexdigest(), sub, "targets/y003/" + d]
        )
        entrance = root / "inference" / d
        table(
            entrance / "calendar.csv",
            "session_idx trade_date as_of",
            calendar[: pos + 1],
        )
        daily = [describe(root, p) for p in universe.iterdir()]
        files.extend(daily)
        paths = common + daily + [describe(root, entrance / "calendar.csv")]
        for offset, chunk in enumerate(reversed(chunks)):
            for obj in chunk:
                if offset < {"intraday": 5, "liquidity": 1, "market": 20}.get(
                    obj["role"], 60
                ):
                    paths.append(obj)
        lines(entrance / "files.jsonl", paths)
        obj = dict(
            base,
            signal_date=d,
            as_of=asof(d),
            universe_count=len(ids),
            universe_fingerprint=h.hexdigest(),
            universe_path=sub,
            view="views/H.json",
            files=f"inference/{d}/files.jsonl",
            files_sha256=digest(entrance / "files.jsonl"),
        )
        dump(entrance / "manifest.json", dict(obj, input_fingerprint=fingerprint(obj)))
    table(
        train / "groups.csv",
        "signal_date as_of universe_id universe_count universe_fingerprint universe_path target_path",
        groups,
    )
    return files, base, all_rows.hexdigest()
