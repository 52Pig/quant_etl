import unittest
import threading
from decimal import Decimal
from types import SimpleNamespace

from modules.data_source.inference_history.pipeline import (
    _convert_bar,
    _metadata,
    _tdx_bars,
)


class InferenceHistoryRebaseTests(unittest.TestCase):
    def test_minute_units_and_price_scale(self):
        source = [
            "20260828093200", Decimal("10.01"), Decimal("10.02"),
            Decimal("10.03"), Decimal("10.00"), 100, 100000,
            Decimal("0.03"), Decimal("0.0999"), Decimal("0.01"),
            Decimal("0.50"),
        ]

        result = _convert_bar(source, Decimal("2"), Decimal("10"), 4)

        self.assertEqual(result[1:5], [
            Decimal("20.0200"), Decimal("20.0400"),
            Decimal("20.0600"), Decimal("20.0000"),
        ])
        self.assertEqual(result[5], Decimal("100"))
        self.assertEqual(result[6], Decimal("10.000000"))
        self.assertEqual(result[7], Decimal("0.0600"))
        self.assertEqual(result[8], Decimal("0.0999"))
        self.assertEqual(result[9], Decimal("0.0200"))
        self.assertEqual(result[10], Decimal("10.0000"))

    def test_metadata_records_daily_pit_weight_and_normalized_units(self):
        record = {
            "stock_code": "000001",
            "code": "000001.SZ",
            "name": "平安银行",
            "i": {
                "name": "平安银行",
                "industry_name": "股份制银行Ⅱ",
                "total_mv": Decimal("2000000000"),
                "circ_mv": Decimal("1900000000"),
                "pe_ttm": Decimal("5.123456"),
                "pb_mrq": Decimal("0.456789"),
                "turnover_pct": Decimal("1.234567"),
                "xt_bk": ["BK0001"],
            },
        }
        factors = {
            "19910403": Decimal("1"),
            "20260828": Decimal("139.008"),
            "20261126": Decimal("142.0699"),
        }
        sectors = {"000001": (["SW1:银行", "SW2:股份制银行Ⅱ"], "snapshot", "20261209")}

        info, legacy_scale = _metadata(record, factors, "20260828", "20261126", sectors)

        self.assertEqual(legacy_scale, Decimal("142.0699"))
        self.assertEqual(info["adjustment_weight"], Decimal("139.008000000000"))
        self.assertEqual(info["adjustment_basis"], "daily_adj_divided_by_first_adj")
        self.assertEqual(info["front_adjusted"], False)
        self.assertEqual(info["total_mv"], Decimal("20.0000"))
        self.assertEqual(info["circ_mv"], Decimal("19.0000"))
        self.assertEqual(info["pe_ttm"], Decimal("5.1235"))
        self.assertEqual(info["sector_list"], ["SW1:银行", "SW2:股份制银行Ⅱ"])
        self.assertNotIn("xt_bk", info)

    def test_missing_or_nonpositive_adjustment_factor_fails(self):
        record = {"stock_code": "000001", "code": "000001.SZ", "name": "平安银行",
                  "i": {"name": "平安银行", "industry_name": "银行"}}
        with self.assertRaises(ValueError):
            _metadata(record, {"19910403": Decimal("1")}, "20260828",
                      "20261126", {})

    def test_zero_activity_security_without_factor_has_explicit_null_basis_values(self):
        record = {
            "stock_code": "920305",
            "code": "920305.BJ",
            "name": "云创退",
            "i": {
                "name": "云创退",
                "industry_name": "IT服务Ⅱ",
                "total_mv": Decimal("172000000"),
                "circ_mv": Decimal("105000000"),
                "sector_list": ["IT服务Ⅱ"],
            },
        }
        info, scale = _metadata(record, None, "20260722", "20261126", {})
        self.assertIsNone(scale)
        self.assertIsNone(info["adj_factor"])
        self.assertIsNone(info["adjustment_weight"])
        self.assertEqual(info["adjustment_basis"], "daily_adj_divided_by_first_adj")
        self.assertEqual(info["adjustment_factor_status"],
                         "unavailable_for_zero_activity_security")

    def test_unavailable_tdx_rebases_existing_qfq_when_factor_anchor_is_known(self):
        class MissingFrameModule:
            MINUTE_BARS_PER_DAY = 240

            @staticmethod
            def _market(info, code, market):
                return market.SH

            @staticmethod
            def _fetch_target_day(*args):
                raise OSError("online TDX endpoint unavailable")

        class Market:
            SH = 1

        class Period:
            MIN_1 = 1
            DAILY = 4

        class Adjust:
            NONE = 0

        class MacClient:
            def __init__(self, **kwargs):
                pass

            def connect(self):
                pass

            def get_stock_kline(self, *args, **kwargs):
                return None

        legacy = [["20260828093200", 10, 10, 10, 10, 1, 1, 0, 0, 0, 0]]
        record = {"code": "000001.SZ", "stock_code": "000001", "legacy_bars": legacy,
                  "i": {}, "d": [], "prior_trade_date": "20260827"}
        factors = {
            "first_date": "20200101",
            "first_factor": Decimal("1"),
            "anchor_factor": Decimal("11"),
            "by_date": {"20260828": Decimal("10"), "20261126": Decimal("11")},
        }
        _tdx_bars(
            MissingFrameModule,
            (Adjust, Market, MacClient, object(), Period),
            SimpleNamespace(tdx_hosts=["node"], tdx_host="node", tdx_port=7709),
            record, "20260828", ["20260828"], {}, "cache-hash", 4, [], threading.Lock(),
            threading.local(), {"000001.SZ": factors}, "20261126")
        self.assertEqual(record["i"]["minute_source"], "legacy_qfq_factor_rebase")
        self.assertEqual(record["d"][0][1], Decimal("110.0000"))

    def test_metadata_missing_mrqs_are_null_and_industry_can_come_from_sw2(self):
        record = {
            "stock_code": "000001",
            "code": "000001.SZ",
            "name": "平安银行",
            "i": {
                "name": "平安银行",
                "industry_name": None,
                "total_mv": -1,
                "circ_mv": -1,
                "pe_ttm": -1,
                "pb_mrq": 0.45,
                "turnover_pct": -1,
                "sector_list": ["SW1:银行", "SW2:股份制银行Ⅱ"],
            },
        }
        factors = {"19910403": Decimal("1"), "20260828": Decimal("10"),
                   "20261126": Decimal("11")}
        info, _ = _metadata(record, factors, "20260828", "20261126", {})
        self.assertEqual(info["industry_name"], "股份制银行Ⅱ")
        self.assertIsNone(info["total_mv"])
        self.assertIsNone(info["circ_mv"])
        self.assertIsNone(info["pe_ttm"])
        self.assertIsNone(info["turnover_pct"])


if __name__ == "__main__":
    unittest.main()
