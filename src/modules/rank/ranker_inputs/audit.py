"""Data-side checks. A pilot never authorizes training or live scoring."""

import csv
import json
import time
from pathlib import Path

import pyarrow.parquet as pq

from .index import describe, index, lines
from .labels import supervise
from .shards import budget, digest, dump, fingerprint, table


def evaluate(c, work, *, cold=False):
    root = work / "pilot"
    audit = root / "audit"
    train = root / "train"
    shared = work / "shared/f003"
    src = Path(c["ranker_dataset"]["targets"])
    with (shared / "calendar.csv").open(encoding="utf8") as f:
        calendar = [
            (int(x["session_idx"]), x["trade_date"], x["as_of"])
            for x in csv.DictReader(f)
        ]
    dates = [x[1] for x in calendar]
    offset = 0 if cold else 260
    signals = dates[offset:]
    if not signals or (not cold and len(signals) < 60):
        raise ValueError("Incomplete sample")
    budget(work, 2**30, sample=cold and len(signals) <= 252)
    if (root / "inference").exists() or train.exists():
        raise FileExistsError("Use a fresh pilot")
    files, base, universe = index(work, calendar, signals, cold=cold)
    print("windows verified", len(signals), flush=True)
    from .execution import Execution
    from .sources import calendar as trading_calendar

    sessions = trading_calendar(c["ranker_dataset"]["dependencies"])
    if dates != (sessions[: len(dates)] if cold else sessions[-len(dates) :]):
        raise ValueError("Calendar disagrees with exchange sessions")
    label_dates = sessions[: len(dates) + 10] if cold else dates
    evidence = Execution(
        dict(c["ranker_dataset"], pit_dir=c["inference_history"]["pit_dir"]),
        label_dates if cold else signals,
    )
    if cold:
        dump(audit / "listing_calendar.json", evidence.calendar_evidence)
    table(
        train / "supervision.csv",
        "signal_date task valid_count positive_count unknown_count not_matured_count observed_hits observed_valid",
        supervise(root, src, label_dates, signals, evidence),
    )
    targets = []
    total = 0
    for d in signals:
        path = root / "targets/y003" / d / "labels.parquet"
        x = pq.read_table(
            path,
            columns=[
                "security_id",
                "y_5d",
                "recall_target",
                "valid_5d",
                "return_5d",
                "forward_return_5d",
            ],
        )
        with (root / "universe/u002" / d / "securities.csv").open(encoding="utf8") as f:
            ids = [r["security_id"] for r in csv.DictReader(f)]
        if (
            x["security_id"].to_pylist() != ids
            or not x["y_5d"].equals(x["recall_target"])
            or not x["return_5d"].equals(x["forward_return_5d"])
            or x["valid_5d"].to_pylist() != x["recall_target"].is_valid().to_pylist()
        ):
            raise ValueError("Bad label join")
        total += len(ids)
        targets.append(describe(root, path))
    files.extend(targets)
    files.extend(describe(root, train / f) for f in ["groups.csv", "supervision.csv"])
    lines(train / "files.jsonl", files)
    manifest = dict(
        base,
        dataset_version=root.name,
        universe_fingerprint=universe,
        label_version="y003",
        maturity_rule="exchange_close_Asia_Shanghai_T2_T5_T10_rank_T5",
        trigger_type="not_applicable",
        trigger_threshold_version="not_applicable",
        timezone="Asia/Shanghai",
        start_date=signals[0],
        end_date=signals[-1],
        sw2_policy="historical_dated_reference_revision_unverified",
        live_parity="deferred",
        target_order=["y_1d", "y_5d", "y_10d", "rank_target"],
        target_contract="rank_p1_v1",
        entry_offset=1,
        exit_offsets=[2, 5, 10],
        files="train/files.jsonl",
        files_sha256=digest(train / "files.jsonl"),
        groups="train/groups.csv",
        schema="shared/f003/schema.json",
        views={"H": "views/H.json"},
        source_fingerprints={
            "features": fingerprint(
                [x["sha256"] for x in files if x["shard_id"] is not None]
            ),
            "calendar": digest(shared / "calendar.csv"),
            "universe": universe,
            "targets": fingerprint(targets),
            "v2": digest(src / "manifest.json"),
        },
    )
    dump(
        train / "manifest.json",
        dict(manifest, dataset_fingerprint=fingerprint(manifest)),
    )
    with (audit / "coverage.csv").open("xb") as out:
        for j, d in enumerate(signals):
            with (shared / "features" / d[:6] / d / "missing.csv").open("rb") as f:
                if j:
                    next(f)
                out.write(f.read())
    table(
        audit / "parity.csv",
        "date feature_id compared mask_diff max_abs_error tolerance status",
        ((d, "all", 0, None, None, None, "deferred") for d in signals),
    )
    start = time.monotonic()
    max_batch = max_group = rows = 0
    for d in signals:
        with pq.ParquetFile(shared / "features" / d[:6] / d / "intraday.parquet") as pf:
            for batch in pf.iter_batches(batch_size=48 * 256, use_threads=False):
                max_batch = max(max_batch, batch.nbytes)
                rows += len(batch)
                if len(batch) % 48:
                    raise ValueError("Partial security")
                max_group = max(max_group, len(batch))
                del batch
    seconds = time.monotonic() - start
    sources = [
        json.loads(x) for x in (audit / "sources.jsonl").read_bytes().splitlines()
    ][offset:]
    feature_bytes = sum(
        x["bytes"]
        for x in files
        if x["shard_id"] is not None and x["shard_id"] >= calendar[offset][0]
    )
    reasons = [
        "unverified historical listing chain and first visibility",
        "unknown trade states remain masked",
        "auxiliary source visibility not established",
        "per-cell missing and lineage proof incomplete",
        "full production storage not approved",
    ]
    from .capacity import estimate
    from .verify import verify

    verify(work, src)

    capacity = estimate(c, work, total, feature_bytes)
    dump(audit / "capacity.json", capacity)
    result = {
        "status": "unverified",
        "reasons": reasons,
        "live_parity": "deferred",
        "sw2_policy": manifest["sw2_policy"],
        "start": signals[0],
        "end": signals[-1],
        "sessions": len(signals),
        "rows": total,
        "exposures": {
            key: sum(x["exposures"][key] for x in sources)
            for key in (
                "float_cap_valid",
                "sw2_dated",
                "sw2_admitted",
                "sw2_peer_valid",
            )
        },
        "absent": sum(x["absent"] for x in sources),
        "unknown_status": sum(x["unknown"] for x in sources),
        "unlisted": sum(len(x["unlisted"]) for x in sources),
        "feature_bytes": feature_bytes,
        "estimated_full_feature_gib": capacity["full_feature_gib"],
        "intraday_read": {
            "rows": rows,
            "seconds": seconds,
            "max_batch_bytes": max_batch,
            "max_rows": max_group,
        },
    }
    dump(audit / "acceptance.json", result)
    print(json.dumps(result), flush=True)
