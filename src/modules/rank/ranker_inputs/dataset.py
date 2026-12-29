"""Build a quarantined full-width pilot. Never issue a production release."""

import argparse
import json
import re
import tempfile
import time
from pathlib import Path

from .pipeline import tomllib
from .shards import Builder, asof, budget, digest, dump, schema, table
from .sources import calendar, mapping, roster
from .stage import stage


def write_view(work, dest, groups):
    dump(dest / "schema.json", schema(groups))
    dump(
        work / "pilot/views/H.json",
        {
            "schema_sha256": digest(dest / "schema.json"),
            "groups": {
                k: {
                    "source": k,
                    "feature_ids": [k + "." + x for x in v],
                    "mask": "validity",
                    "required": True,
                    "transform": "identity",
                    "axes": {
                        "daily": ["U", 60],
                        "intraday": ["U", 5, 48],
                        "market": [20],
                        "liquidity": ["U"],
                    }[k],
                }
                for k, v in groups.items()
            },
        },
    )


def build(c, work, days, cache):
    cfg = c["ranker_dataset"]
    settings = dict(c["inference_history"], sw2_dependencies=cfg["dependencies"])
    root = cfg["dependencies"]
    dates = calendar(root)
    aliases = mapping(root)
    master = roster(root, aliases)
    schedule = dates[-days - 260 :]
    if len(schedule) != days + 260:
        raise ValueError("Short calendar")
    budget(work.parent, (days + 59) * 40 * 2**20 + len(schedule) * 8 * 2**20)
    work.mkdir()
    stage(settings, schedule, aliases, cache, 2, 900, daily_only=201)
    dest = work / "shared/f003"
    audit = work / "pilot/audit"
    audit.mkdir(parents=True)
    from .execution import Status

    status = Status(cfg, aliases)
    b = Builder(master, dates, status)
    start = time.monotonic()
    with (audit / "sources.jsonl").open("x", encoding="utf8") as f:
        for j, d in enumerate(schedule):
            if time.monotonic() - start > 1500:
                raise TimeoutError("Pilot deadline")
            budget(work, 64 * 2**20)
            folder = dest / "features" / d[:6] / d if j >= 201 else None
            universe = work / "pilot/universe/u002" / d if j >= 260 else None
            result = b.process(cache, d, settings, folder, universe)
            if folder:
                groups = result.pop("groups")
                if j == 201:
                    write_view(work, dest, groups)
                    expected = groups
                if groups != expected:
                    raise ValueError("Column drift")
            result.update(
                source_id=d,
                path=str(Path(settings["pit_dir"]) / d[:4] / f"hs_quant_base_{d}.json"),
                version=3,
                available_at=None,
            )
            f.write(json.dumps(result) + "\n")
            if j % 10 == 0 or j == len(schedule) - 1:
                f.flush()
                print(d, j + 1, round(time.monotonic() - start, 2), flush=True)
    table(
        dest / "calendar.csv",
        "session_idx trade_date as_of",
        ((dates.index(d), d, asof(d)) for d in schedule),
    )

    from .checks import perturbation_test

    perturbation_test(master, dates, schedule, cache, settings, work, status)


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument(
        "--config",
        default=Path(__file__).resolve().parents[4] / "config/quant_etl.toml",
    )
    p.add_argument("--run", required=True)
    p.add_argument(
        "--step",
        choices=["features", "audit", "parity", "history-sample", "history-audit"],
        required=True,
    )
    p.add_argument(
        "--days", type=int, default=120, choices=range(60, 253), metavar="60..252"
    )
    args = p.parse_args(argv)
    with Path(args.config).open("rb") as f:
        c = tomllib.load(f)["tasks"]
    if not re.fullmatch("[a-zA-Z0-9_-]{1,64}", args.run):
        raise ValueError("Invalid run")
    parent = (
        Path(args.config).resolve().parents[1]
        / c["ranker_dataset"]["output"]
        / "temp"
        / "pilots"
    )
    parent.mkdir(parents=True, exist_ok=True)
    work = parent / args.run
    if work.is_symlink() or work.resolve().parent != parent.resolve():
        raise ValueError("Unsafe path")
    if args.step == "history-sample":
        from .history import sample

        sample(c, work, args.days)
    elif args.step == "history-audit":
        from .history import audit_sample

        audit_sample(c, work)
    elif args.step == "parity":
        from .parity import diagnose

        diagnose(
            c["inference_history"],
            calendar(c["ranker_dataset"]["dependencies"])[-args.days :],
            parent.parent / "audits" / args.run,
        )
    elif args.step == "features":
        with tempfile.TemporaryDirectory(dir=parent) as temp:
            build(c, work, args.days, Path(temp) / "stage")
    else:
        from .audit import evaluate

        if work.is_symlink() or work.resolve().parent != parent.resolve():
            raise ValueError("Unsafe audit path")
        evaluate(c, work)
    return 0
