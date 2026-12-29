"""Measure the current volume and reconcile all annual session inventories."""

import json
import shutil
from pathlib import Path

from .sources import calendar


def estimate(c, work, total, feature_bytes):
    cfg = c["ranker_dataset"]
    pit = Path(c["inference_history"]["pit_report_dir"])
    root = Path(cfg["targets"])
    labels = json.loads((root / "manifest.json").read_bytes())["outputs"]
    dates = calendar(cfg["dependencies"])
    years = {}
    for y in range(2000, 2026):
        year = str(y)
        accepted = json.loads((pit / year / "acceptance.json").read_bytes())
        manifest = json.loads((pit / year / "manifest.json").read_bytes())
        days = [d for d in dates if d.startswith(year)]
        expected = {f"hs_quant_base_{d}.json" for d in days}
        observed = set(manifest["outputs"])
        months = sorted({d[:6] for d in days})
        years[year] = {
            "sessions": len(days),
            "security_days": int(manifest["security_days"]),
            "missing": sorted(expected - observed),
            "extra": sorted(observed - expected),
            "source_accepted": accepted["status"] == "full_year_source_pass"
            and accepted["output_readback_hashes_pass"],
            "missing_label_months": [
                m for m in months if "labels/" + m + ".csv" not in labels
            ],
        }
    count = sum(y["security_days"] for y in years.values())
    disk = shutil.disk_usage(work)
    available = disk.free - max(20 * 2**30, disk.total // 20)
    extra = sum(p.stat().st_size for p in (work / "pilot").rglob("*") if p.is_file())
    rows = sum(
        p.stat().st_size for p in (work / "shared/f003/features").glob("*/*/rows.csv")
    )
    projected = count * feature_bytes / total
    # Pilot evidence includes window indexes and inference lists. Add rows
    # and allow for the extra warm-up row maps as a conservative estimate.
    persisted = projected + count * (extra + rows) / total
    return {
        "years": years,
        "security_days": count,
        "full_feature_gib": projected / 2**30,
        "approximate_persisted_gib": persisted / 2**30,
        "available_after_reserve_gib": available / 2**30,
        "peak_verified": False,
        "release_allowed": False,
    }
