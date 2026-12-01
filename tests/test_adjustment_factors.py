import csv
import json
import tempfile
import unittest
import zipfile
from pathlib import Path

from modules.data_source.adjustment_factor.pipeline import AdjustmentFactorConfig, build, validate
from modules.data_source.adjustment_factor.pipeline import (
    _insert, load_config, tomllib, read_snapshot, select_snapshot_archives,
)
from modules.cli import main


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
    def test_snapshot_rejects_empty_and_missing_schema(self):
        with tempfile.TemporaryDirectory() as directory:
            archive = Path(directory) / "2025-08-25.zip"
            for payload in ("", "wrong,columns\n", "code,date,adj_factor\n"):
                with zipfile.ZipFile(archive, "w") as target:
                    target.writestr("snapshot.csv", payload.encode("gb18030"))
                with self.assertRaises(ValueError):
                    read_snapshot(archive)

    def test_three_archives_choose_unique_correct_month_independent_of_order(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for folder in ("a/2025-07", "b/2025-06", "z/2025-08"):
                parent = root / folder
                parent.mkdir(parents=True)
                (parent / "2025-08-25.zip").touch()
            archives, rejected = select_snapshot_archives(root, "20250822", "20250825")
            self.assertEqual(archives, [root / "z/2025-08/2025-08-25.zip"])
            self.assertEqual(len(rejected), 2)
            duplicate = root / "other/2025-08"
            duplicate.mkdir(parents=True)
            (duplicate / "2025-08-25.zip").touch()
            with self.assertRaises(ValueError):
                select_snapshot_archives(root, "20250822", "20250825")

    def test_toml_literal_windows_paths_comments_and_credentials(self):
        template = Path(__file__).resolve().parents[1] / "config" / "quant_etl.example.toml"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "settings.toml"
            text = template.read_text(encoding="utf-8")
            text = text.replace('tushare_token = ""', 'tushare_token = "test-local-secret"')
            path.write_text(text, encoding="utf-8")
            config = load_config(path)
            self.assertEqual(str(config.output_dir),
                             str(Path(r"D:\BaiduNetdiskDownload\复权\历史全量复权因子")))
            self.assertEqual(config.tushare_token, "test-local-secret")
            self.assertEqual(config.snapshot_end, "20261130")

    def test_invalid_toml_fails_before_processing(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "invalid.toml"
            path.write_text("[tasks\n", encoding="utf-8")
            with self.assertRaises(tomllib.TOMLDecodeError):
                load_config(path)

    def test_json_configuration_is_not_supported(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "legacy.json"
            path.write_text('{"tasks": {"adjustment_factors": {}}}', encoding="utf-8")
            with self.assertRaises(tomllib.TOMLDecodeError):
                load_config(path)

    def test_build_honors_configured_patterns_and_encodings(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = root / "baseline"
            baseline.mkdir()
            snapshots = root / "snapshots"
            output = root / "output"
            (baseline / "history.data").write_text(
                "code,date,adj_factor\n000001.SZ,20250822,1.00000000000000001\n",
                encoding="utf-16",
            )
            (baseline / "ignored.csv").write_text("invalid input", encoding="utf-8")
            write_snapshot(snapshots, "2025-08-25", [
                {"code": "000001.SZ", "date": "20250825", "adj_factor": "1.1"},
            ])
            report = build(AdjustmentFactorConfig(
                baseline, snapshots, output, "20250822", "20250825",
                encoding="utf-16", baseline_encoding="utf-16",
                snapshot_encoding="utf-8", baseline_pattern="*.data",
            ))
            self.assertEqual(report["statistics"]["rows"], 2)
            self.assertEqual(validate(output, "20250825", "utf-16")["files"], 1)
            self.assertIn("1.00000000000000001",
                          (output / "000001.SZ.csv").read_text(encoding="utf-16"))

    def test_conflicts_beyond_float_precision_are_rejected(self):
        with self.assertRaises(ValueError):
            _insert({"20250822": "1.00000000000000001"}, "20250822",
                    "1.00000000000000002", "precision test")

    def test_output_validation_rejects_short_codes(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            write_csv(output / "12345.SZ.csv", [
                {"code": "12345.SZ", "date": "20250822", "adj_factor": "1"},
            ])
            with self.assertRaises(ValueError):
                validate(output)

    def test_config_controls_validation_paths_dates_and_encoding(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "output"
            output.mkdir()
            write_csv(output / "000001.SZ.csv", [
                {"code": "000001.SZ", "date": "20250825", "adj_factor": "1"},
            ])
            settings = {
                "paths": {"baseline_dir": str(root / "baseline"),
                          "snapshot_root": str(root / "snapshots"),
                          "output_dir": str(output)},
                "adjustment_factors": {"baseline_cutoff": "20250822",
                    "snapshot_end": "20250825", "encoding": "utf-8",
                    "baseline_encoding": "utf-8-sig", "snapshot_encoding": "gb18030",
                    "baseline_pattern": "*.csv", "snapshot_pattern": "*.zip"},
                "execution": {"max_runtime_seconds": 60,
                              "progress_every_snapshots": 10,
                              "progress_every_files": 10},
            }
            config_path = root / "config.toml"
            lines = ["# TOML supports comments and literal Windows paths"]
            for section, values in settings.items():
                lines.append("[tasks.adjustment_factors.{}]".format(section))
                lines.extend("{} = {}".format(key, json.dumps(value))
                             for key, value in values.items())
            config_path.write_text("\n".join(lines), encoding="utf-8")
            self.assertEqual(load_config(config_path).output_dir, output)
            self.assertEqual(main(["validate-adjustment-factors", "--config",
                                   str(config_path)]), 0)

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
            (output / "688999.SH.csv").unlink()
            with self.assertRaises(ValueError):
                validate(output, "20250825")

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
