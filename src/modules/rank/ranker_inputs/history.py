"""Small calendar-origin replay. Commit one month at a time, never publish a pilot."""

import json
import tempfile
import time
from itertools import groupby
from pathlib import Path

from .checks import perturbation_test, snapshot
from .dataset import write_view
from .execution import Status
from .shards import Builder, asof, budget, digest, dump, fingerprint, table
from .sources import calendar, mapping, roster
from .stage import stage


def sample(c, work, days):
    if not 60 <= days <= 252:
        raise ValueError("Only bounded history samples")
    cfg = c["ranker_dataset"]
    dep = cfg["dependencies"]
    settings = dict(c["inference_history"], sw2_dependencies=dep)
    dates = calendar(dep)
    schedule = dates[:days]
    if len(schedule) != days or schedule[0] != "20000104":
        raise ValueError("Unexpected start of trading history")
    budget(work.parent, (days * 40 + 1024) * 2**20, sample=True)
    aliases = mapping(dep)
    master = roster(dep, aliases)
    status = Status(cfg, aliases)
    builder = Builder(master, dates, status)
    version = fingerprint(
        [
            schedule,
            master,
            aliases,
            cfg["status_sha256"],
            cfg["listing_days_sha256"],
            {p.name: digest(p) for p in sorted(Path(__file__).parent.glob("*.py"))},
            {
                p.name: digest(p)
                for p in sorted((Path(dep) / "index_member_all").glob("*.json.gz"))
            },
        ]
    )
    if not work.exists():
        work.mkdir()
        dump(work / "sample.json", {"id": version})
    if json.loads((work / "sample.json").read_bytes()) != {"id": version}:
        raise ValueError("Sample inputs changed")
    shared = work / "shared/f003"
    audit = work / "pilot/audit"
    audit.mkdir(parents=True, exist_ok=True)
    if (audit / "sources.jsonl").exists():
        raise FileExistsError("Already assembled")
    start = time.monotonic()
    expected = None
    rows = []
    for month, stream in groupby(schedule, key=lambda d: d[:6]):
        batch = list(stream)
        checkpoint = work / "months" / month
        if checkpoint.exists():
            if digest(checkpoint / "done.json") != (
                checkpoint / "done.sha256"
            ).read_text(encoding="ascii"):
                raise ValueError("Checkpoint metadata changed")
            metadata = json.loads((checkpoint / "done.json").read_bytes())
            if (
                metadata["days"] != batch
                or snapshot(checkpoint / "data") != metadata["hashes"]
            ):
                raise ValueError("Invalid checkpoint")
            for d, item in zip(batch, metadata["rows"]):
                builder.process(checkpoint / "data/cache", d, settings)
                builder.chain = item["chain"]
                rows.append(item)
            if len(metadata["rows"]) != len(batch):
                raise ValueError("Missing day")
            groups = metadata["groups"]
            print("resumed", month, flush=True)
        else:
            with tempfile.TemporaryDirectory(dir=work) as tmp:
                part = Path(tmp) / "part"
                data = part / "data"
                cache = data / "cache"
                stage(settings, batch, aliases, cache, 2, 300, sample=True)
                for d in batch:
                    if time.monotonic() - start > 1200:
                        raise TimeoutError("History sample deadline")
                    budget(work, 128 * 2**20, sample=True)
                    item = builder.process(
                        cache, d, settings, data / "features" / d, data / "universe" / d
                    )
                    groups = item.pop("groups")
                    if expected is not None and expected != groups:
                        raise ValueError("Column drift")
                    expected = groups
                    item.update(
                        chain=builder.chain,
                        source_id=d,
                        version=3,
                        available_at=None,
                        path=str(
                            Path(settings["pit_dir"])
                            / d[:4]
                            / f"hs_quant_base_{d}.json"
                        ),
                    )
                    rows.append(item)
                if month == schedule[0][:6]:
                    with tempfile.TemporaryDirectory(dir=work) as test:
                        test = Path(test)
                        (test / "pilot/audit").mkdir(parents=True)
                        for src, dest in [
                            (
                                data / "features" / batch[0],
                                test / "shared/f003/features" / month / batch[0],
                            ),
                            (
                                data / "universe" / batch[0],
                                test / "pilot/universe/u002" / batch[0],
                            ),
                        ]:
                            link_tree(src, dest)
                        perturbation_test(
                            master,
                            dates,
                            batch,
                            cache,
                            settings,
                            test,
                            status,
                            offset=0,
                        )
                        (test / "pilot/audit/leakage_tests.jsonl").rename(
                            data / "replay.jsonl"
                        )
                for d in batch:
                    (cache / d / "intraday.parquet").unlink()
                dump(
                    part / "done.json",
                    {
                        "days": batch,
                        "groups": groups,
                        "rows": rows[-len(batch) :],
                        "hashes": snapshot(data),
                    },
                )
                (part / "done.sha256").write_text(
                    digest(part / "done.json"), encoding="ascii"
                )
                checkpoint.parent.mkdir(exist_ok=True)
                part.rename(checkpoint)
                print("checkpoint", month, len(rows), flush=True)
        if expected is not None and groups != expected:
            raise ValueError("Checkpoint column drift")
        expected = groups
        data = checkpoint / "data"
        link_tree(data / "features", shared / "features" / month)
        link_tree(data / "universe", work / "pilot/universe/u002")
    write_view(work, shared, expected)
    table(
        shared / "calendar.csv",
        "session_idx trade_date as_of",
        ((i, d, asof(d)) for i, d in enumerate(schedule)),
    )
    (audit / "leakage_tests.jsonl").write_bytes(
        (work / "months" / schedule[0][:6] / "data/replay.jsonl").read_bytes()
    )
    tmp = audit / "sources.partial"
    with tmp.open("w", encoding="utf8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\n")
    tmp.rename(audit / "sources.jsonl")
    dump(
        work / "sample_files.json",
        {"shared": snapshot(work / "shared"), "pilot": snapshot(work / "pilot")},
    )


def audit_sample(c, work):
    from .audit import evaluate

    if (work / "pilot/train").exists():
        raise FileExistsError("Existing training manifest or incomplete audit")
    frozen = json.loads((work / "sample_files.json").read_bytes())
    with tempfile.TemporaryDirectory(dir=work) as tmp:
        temp = Path(tmp)
        for key in ("shared", "pilot"):
            if snapshot(work / key) != frozen[key]:
                raise ValueError("Frozen sample changed")
            link_tree(work / key, temp / key)
        evaluate(c, temp, cold=True)
        # Move the training entry last. An interrupted audit cannot expose a complete manifest.
        for key in ("targets", "inference", "audit", "train"):
            for part in (
                (temp / "pilot" / key).iterdir()
                if key == "audit"
                else [temp / "pilot" / key]
            ):
                dest = work / part.relative_to(temp)
                if dest.exists() and dest.samefile(part):
                    continue
                part.rename(dest)


def link_tree(source, target):
    import os

    for path in source.rglob("*"):
        if path.is_file():
            dest = target / path.relative_to(source)
            dest.parent.mkdir(parents=True, exist_ok=True)
            if dest.exists():
                if not path.samefile(dest):
                    raise ValueError("Unexpected output")
            else:
                os.link(path, dest)
