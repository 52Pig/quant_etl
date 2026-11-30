import csv
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

from quant_etl.adjustment_factors import build, validate
from quant_etl.models import AdjustmentFactorConfig


def write_csv(path, rows):
    with path.open("w", encoding="utf-8", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=["code", "date", "adj_factor"])
        writer.writeheader()
        writer.writerows(rows)


def write_snapshot(root, date, rows, month=None):
    month = month or date[:7]
    folder = root / date[:4] / month
    folder.mkdir(parents=True, exist_ok=True)
    archive = folder / (date + ".zip")
    csv_path = date + ".csv"
    lines = ["security,code,date,adj_factor"]
    lines.extend("{code},{code},{date},{adj_factor}".format(**row) for row in rows)
    with zipfile.ZipFile(str(archive), "w") as output:
        output.writestr(csv_path, ("\n".join(lines) + "\n").encode("gb18030"))


class BuildTest(unittest.TestCase):
    def test_non_finite_factor_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = root / "baseline"; baseline.mkdir()
            snapshots = root / "snapshots"
            output = root / "output"
            write_csv(baseline / "000001.SZ.csv", [
                {"code": "000001.SZ", "date": "20250822", "adj_factor": "NaN"},
            ])
            write_snapshot(snapshots, "2025-08-25", [
                {"code": "000001.SZ", "date": "20250825", "adj_factor": "1.0"},
            ])
            with self.assertRaises(ValueError):
                build(AdjustmentFactorConfig(
                    baseline, snapshots, output, "20250822", "20250825"
                ))
            self.assertFalse(output.exists())

    def test_short_code_in_baseline_is_quarantined(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = root / "baseline"
            snapshots = root / "snapshots"
            output = root / "output"
            baseline.mkdir()
            write_csv(baseline / "mixed.csv", [
                {"code": "12345.SZ", "date": "20250822", "adj_factor": "9.9"},
                {"code": "000001.SZ", "date": "20250822", "adj_factor": "1.0"},
            ])
            write_snapshot(snapshots, "2025-08-25", [
                {"code": "000001.SZ", "date": "20250825", "adj_factor": "1.1"},
            ])
            report = build(AdjustmentFactorConfig(
                baseline, snapshots, output, "20250822", "20250825"
            ))
            self.assertEqual(report["statistics"]["symbols"], 1)
            self.assertFalse((output / "012345.SZ.csv").exists())
            self.assertTrue(any(
                item["resolution"] == "discarded_malformed_short_code"
                and item["source_code"] == "12345.SZ"
                for item in report["code_corrections"]
            ))

    def test_build_splits_misnamed_rows_and_selects_correct_month(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = root / "baseline"
            snapshots = root / "snapshots"
            output = root / "output"
            baseline.mkdir()
            write_csv(baseline / "999999.SZ.csv", [
                {"code": "000001.SZ", "date": "20250822", "adj_factor": "1.0"},
                {"code": "099999.SZ", "date": "20250822", "adj_factor": "2.0"},
                {"code": "T00018.SH", "date": "20061019", "adj_factor": "2.846"},
            ])
            write_snapshot(snapshots, "2025-08-25", [
                {"code": "000001.SZ", "date": "20250825", "adj_factor": "1.1"},
                {"code": "099999.SZ", "date": "20250825", "adj_factor": "2.1"},
                {"code": "99999.SZ", "date": "20250825", "adj_factor": "2.1"},
                {"code": "688999.SH", "date": "20250825", "adj_factor": "1.0"},
            ])
            write_snapshot(snapshots, "2025-08-25", [
                {"code": "000001.SZ", "date": "20250825", "adj_factor": "9.9"},
            ], month="2025-07")
            report = build(AdjustmentFactorConfig(
                baseline, snapshots, output, "20250822", "20250825",
                tushare_token="test-secret-not-for-manifest",
            ))
            self.assertEqual(report["statistics"]["symbols"], 4)
            self.assertEqual(len(report["rejected_snapshot_archives"]), 1)
            self.assertEqual(
                report["code_corrections"][0]["candidate_left_padded_code"],
                "099999.SZ",
            )
            self.assertTrue(any(
                row.get("resolution") == "discarded_malformed_short_code"
                for row in report["code_corrections"]
            ))
            with (output / "000001.SZ.csv").open(encoding="utf-8", newline="") as source:
                rows = list(csv.DictReader(source))
            self.assertEqual([row["adj_factor"] for row in rows], ["1.0", "1.1"])
            new_rows = list(csv.DictReader(
                (output / "688999.SH.csv").read_text(encoding="utf-8").splitlines()
            ))
            self.assertEqual(new_rows, [{
                "code": "688999.SH",
                "date": "20250825",
                "adj_factor": "1.0",
            }])
            self.assertEqual(validate(output, "20250825")["files"], 4)
            manifest_text = (output / "manifest.json").read_text(encoding="utf-8")
            self.assertNotIn("test-secret-not-for-manifest", manifest_text)

    def test_conflicting_duplicate_fails_without_publishing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = root / "baseline"; baseline.mkdir()
            snapshots = root / "snapshots"
            output = root / "output"
            write_csv(baseline / "000001.SZ.csv", [
                {"code": "000001.SZ", "date": "20250822", "adj_factor": "1.0"},
                {"code": "000001.SZ", "date": "20250822", "adj_factor": "2.0"},
            ])
            write_snapshot(snapshots, "2025-08-25", [
                {"code": "000001.SZ", "date": "20250825", "adj_factor": "2.0"},
            ])
            with self.assertRaises(ValueError):
                build(AdjustmentFactorConfig(
                    baseline, snapshots, output, "20250822", "20250825"
                ))
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
