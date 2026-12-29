"""Bounded local PIT extraction, used by the ranker pilot."""

import concurrent.futures as cf
import json
import shutil
import time
from pathlib import Path

from .bars import extract


def stage(
    settings, days, aliases, root, workers, seconds, daily_only=0, *, sample=False
):
    if not 1 <= workers <= 3 or not 0 < seconds <= 7200 or not 0 < len(days) <= 512:
        raise ValueError("Invalid resource limits")
    if not 0 <= daily_only <= len(days):
        raise ValueError("Invalid warmup")
    root = Path(root)
    root.mkdir(parents=True)
    start = time.monotonic()
    pool = cf.ProcessPoolExecutor(workers)
    try:
        for i in range(0, len(days), workers):
            disk = shutil.disk_usage(root)
            reserve = 20 * 2**30 if sample else max(20 * 2**30, disk.total // 20)
            if disk.free < reserve + workers * 32 * 2**20:
                raise OSError("Insufficient staging space")
            tasks = [
                pool.submit(extract, settings, d, aliases, root / d, j >= daily_only)
                for j, d in enumerate(days[i : i + workers], i)
            ]
            for f in tasks:
                day, count = f.result(
                    timeout=min(90, max(0, seconds - (time.monotonic() - start)))
                )
                print(
                    json.dumps(
                        {
                            "day": day,
                            "rows": count,
                            "elapsed": round(time.monotonic() - start, 1),
                        }
                    ),
                    flush=True,
                )
            if time.monotonic() - start > seconds:
                raise TimeoutError("Stage timeout")
    except BaseException:
        for child in list(pool._processes.values()):
            if child.is_alive():
                child.kill()
        raise
    finally:
        pool.shutdown(wait=True, cancel_futures=True)
