import copy
import hashlib
import json
import tempfile
import time
import unittest
from decimal import Decimal
from pathlib import Path

from modules.rank.ranker_inputs.pipeline import (
    BASIS,
    audit,
    compare,
    fingerprint,
    minute_input,
    publish_report,
)


class RankInputTest(unittest.TestCase):
    def setUp(self):
        self.day = "20251231"
        self.row = {
            "i": {
                "schema_version": 3,
                "trade_date": self.day,
                "adjustment_basis": BASIS,
                "adjustment_weight": 1,
                "adjustment_offset": 0,
                "adjustment_anchor_date": "20240101",
                "front_adjusted": False,
                "adjustment_basis_uses_future_actions": False,
            },
            "d": [["20251231093100", 10, 11, 11, 10, 5, Decimal("0.55")]],
        }

    def project(self):
        return minute_input(self.row, self.day, 3)

    def test_metadata_cannot_change_inputs(self):
        before = self.project()
        self.row["i"].update(
            post_close={"total_mv": 1e9},
            industry_name="future",
            sector_list=["future"],
            recall_target=True,
        )
        self.assertEqual(self.project(), before)
        self.assertEqual(before[0][0][-2:], (500, 5500))
        self.row["i"]["schema_version"] = 2
        self.assertEqual(minute_input(self.row, self.day, 2), before)

    def test_reject_wrong_time(self):
        for stamp in ("20260101093100", "20251231150100", "20251231096100"):
            self.row["d"][0][0] = stamp
            with self.assertRaises(ValueError):
                self.project()

    def test_duplicate_bar(self):
        self.row["d"] *= 2
        with self.assertRaises(ValueError):
            self.project()

    def test_report_is_local_and_immutable(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            first = publish_report(root, {"day": self.day, "status": "mismatch"})
            second = publish_report(root, {"day": self.day, "status": "matched"})
            self.assertEqual(
                first.parents[1],
                root / "output/rank/temp/audits/ranker_inputs" / self.day,
            )
            self.assertNotEqual(first, second)
            self.assertEqual(json.loads(first.read_bytes())["status"], "mismatch")
            with self.assertRaises(ValueError):
                publish_report(root, {"day": "../bad"})
            with self.assertRaises(ValueError):
                publish_report(root, {"day": self.day, "bad": float("nan")})
            self.assertEqual(len(list(first.parents[1].iterdir())), 2)

    def test_future_factor(self):
        for key, value in (
            ("front_adjusted", True),
            ("adjustment_anchor_date", "20260101"),
            ("adjustment_basis_uses_future_actions", True),
        ):
            record = copy.deepcopy(self.row)
            record["i"][key] = value
            with self.assertRaises(ValueError):
                minute_input(record, self.day, 3)

    def test_weight_checked_separately(self):
        a = fingerprint(self.project()[0])
        self.row["d"][0][1] = Decimal("10.00")
        b = fingerprint(self.project()[0])
        report = compare({"a": (a, 1), "b": (a, 1)}, {"a": (b, 2)})
        self.assertEqual(report["missing"], ["b"])
        self.assertEqual(report["weight_diff"], ["a"])
        self.assertFalse(report["minute_diff"])

    def test_replay_preserves_original_and_reports_conflict(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            year = root / "2025"
            year.mkdir()
            target = root / "hs_quant_base_20251231.json"
            source = year / target.name
            self.row["i"].update(
                post_close={}, name="sample", adj_factor=1, adjustment_anchor_factor=1
            )
            self.row.update(code="920000.BJ", name="sample")
            self.row["d"][0][-1] = 1

            def encode():
                return json.dumps({"920000": self.row}, separators=(",", ":")).encode()

            source.write_bytes(encode())
            expected = {
                "sha256": hashlib.sha256(encode()).hexdigest(),
                "security_days": 1,
            }
            (year / "manifest.json").write_text(
                json.dumps({"outputs": {target.name: expected}})
            )
            (year / "acceptance.json").write_text(
                json.dumps(
                    {
                        "status": "full_year_source_pass",
                        "output_readback_hashes_pass": True,
                    }
                )
            )
            self.row["i"].update(schema_version=2, adjustment_weight=2)
            self.row["d"][0][1] = 11
            original = encode()
            target.write_bytes(original)
            settings = {"pit_dir": root, "target_dir": root, "pit_report_dir": root}
            report = audit(settings, self.day, time.monotonic() + 10, replay=True)
            self.assertEqual(report["minute_diff"], ["920000.BJ"])
            self.assertEqual(report["weight_diff"], ["920000.BJ"])
            self.assertFalse(report["offline_replay"]["minute_diff"])
            self.assertFalse(report["offline_replay"]["weight_diff"])
            self.assertEqual(target.read_bytes(), original)
            source.write_bytes(source.read_bytes() + b"\n")
            with self.assertRaisesRegex(ValueError, "manifest mismatch"):
                audit(settings, self.day, time.monotonic() + 10)
