import gzip
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from modules import cli
from modules.data_source.hithink_quarterly import pipeline


class QuarterlyTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name)
        self.root = base / "source_data/hithink"
        self.csv = base / "source_data/tdx/financial_facts/records.csv.gz"
        self.csv.parent.mkdir(parents=True)
        self.write_code("600000,SH")
        config = base / "config.toml"
        config.write_text(f"hithink_finance_api_key='test'\n[tasks.hithink_quarterly]\ndataset='{base}'\n",
                          encoding="utf-8")
        self.argv = ["hithink-quarterly", "--config", str(config), "--max-batches", "1"]
        for target in ("time.sleep", "request_json"):
            mocker = patch(f"{pipeline.__name__}.{target}")
            self.addCleanup(mocker.stop)
            self.request = mocker.start()
        self.request.return_value = {"code": 0, "data": {"item": [
            {"item": [{"report_date_ms": 1609459200000}, {}]}
        ]}}

    def write_code(self, code):
        with gzip.open(self.csv, "wt", encoding="utf-8") as handle:
            handle.write(f"code,market_from_code\n{code}\n")

    def test_export_and_resume(self):
        self.assertEqual(cli.main(self.argv), 0)
        self.assertEqual(self.request.call_count, 3)
        pit = next(self.root.rglob("*.jsonl.gz"))
        with gzip.open(pit, "rt", encoding="utf-8") as handle:
            rows = [json.loads(line) for line in handle]
        self.assertEqual(len(rows), 6)
        self.assertEqual({r["statement_type"] for r in rows}, set(pipeline.STATEMENTS))
        self.assertEqual(rows[0]["availability_date"], "2021-01-01")
        self.assertFalse(rows[1]["point_in_time_eligible"])
        with patch.object(pipeline, "write_gz_jsonl", wraps=pipeline.write_gz_jsonl) as writes:
            self.assertEqual(cli.main(self.argv), 0)
            self.assertEqual(cli.main(self.argv), 0)
            self.assertEqual(writes.call_count, 1)
        self.assertEqual(self.request.call_count, 6)
        self.write_code("000001,SZ")
        with self.assertRaisesRegex(ValueError, "Cached batch"):
            cli.main(self.argv)

    def test_provider_error(self):
        self.request.return_value = {"code": 403}
        self.assertEqual(cli.main(self.argv), 1)
        self.assertEqual(len(list(self.root.rglob("*.error.json.gz"))), 1)
        self.assertFalse(list(self.root.rglob("*.jsonl.gz")))
