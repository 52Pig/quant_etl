import tempfile
import unittest
from collections import deque
from pathlib import Path
from unittest.mock import patch

import numpy as np

from modules.rank.ranker_inputs.bars import aggregate, check_info
from modules.rank.ranker_inputs.features import Rolling, cross_section
from modules.rank.ranker_inputs.index import verify_refs
from modules.rank.ranker_inputs.labels import trade
from modules.rank.ranker_inputs.pipeline import BASIS
from modules.rank.ranker_inputs.shards import budget, refs


class DatasetTests(unittest.TestCase):
    def test_pit_transitions(self):
        from modules.rank.ranker_inputs.execution import Status

        status = Status.__new__(Status)
        status.timeline = {"x": [("20250205", 0), ("20250304", 1)]}
        self.assertEqual(status.get("x", "20250204"), -1)
        self.assertEqual(status.get("x", "20250303"), 0)
        self.assertEqual(status.get("x", "20250304"), 1)

    def test_exchange_state(self):
        from modules.rank.ranker_inputs.execution import states

        args = ["000001", "20250102", [1050, 1050, 950, 950], 1, 1, 1000, 50, 1, None]
        self.assertEqual(states(*args), ("open_limit_up", "close_limit_down"))
        args[7] = -1
        self.assertEqual(states(*args), ("unknown", "unknown"))
        args[-1] = (1100, 900)
        self.assertEqual(states(*args), ("ok", "ok"))
        args[3] = 0
        self.assertEqual(states(*args), ("suspended", "suspended"))

    def test_parity_checks_raw_price(self):
        from modules.rank.ranker_inputs.parity import compare

        x = (2, "20200101", [[1, 20.0, 20.0, 20.0, 20.0, 1, 10]])
        y = (1, "20250101", [[1, 10.0, 10.0, 10.0, 10.0, 1, 10]])
        self.assertEqual(compare(x, y), "different_anchor_same_ticks")
        y[2][0][2] = 10.01
        self.assertEqual(compare(x, y), "raw_price")
        y[2][0][5] = 2
        self.assertEqual(compare(x, y), "volume_or_amount")

    def test_calendar_maturity(self):
        from unittest.mock import Mock

        import pyarrow.parquet as pq

        from modules.rank.ranker_inputs import labels

        dates = [
            "20250402",
            "20250403",
            "20250407",
            "20250408",
            "20250409",
            "20250410",
            "20250411",
            "20250414",
            "20250415",
            "20250416",
            "20250417",
        ]
        facts = Mock()
        facts.facts.return_value = {"entry_state": "open_limit_up", "exit_state": "ok"}
        record = {
            "entry_state": "open_limit_up",
            "exit_state": "ok",
            "entry_date": "",
            "forward_end_date": "",
            "label_status": "valid",
            "reason": "open_limit_up",
            "recall_target": "false",
            "rank_target": "false",
            "forward_return_5d": "",
        }
        with (
            tempfile.TemporaryDirectory() as t,
            patch.object(
                labels, "read_v2", return_value=[(d, {"x": record}) for d in dates]
            ),
        ):
            root = Path(t)
            for d in dates:
                path = root / "universe/u002" / d
                path.mkdir(parents=True)
                (path / "securities.csv").write_text(
                    "row_idx,security_id,symbol\n0,x,x\n"
                )
            list(labels.supervise(root, None, dates, dates, facts))

            def read(d):
                return pq.read_table(
                    root / "targets/y003" / d / "labels.parquet"
                ).to_pylist()[0]

            row = read(dates[0])
            self.assertEqual(row["available_at_1d"], "2025-04-07T15:00:00+08:00")
            self.assertEqual(row["available_at_5d"], "2025-04-10T15:00:00+08:00")
            self.assertEqual(row["available_at_10d"], "2025-04-17T15:00:00+08:00")
            self.assertTrue(row["rank_target_valid"])
            self.assertFalse(row["rank_target"])
            self.assertTrue(read(dates[8])["valid_1d"])
            self.assertFalse(read(dates[8])["valid_5d"])
            self.assertFalse(read(dates[10])["valid_1d"])

    def test_bse_exposure_alias(self):
        from modules.rank.ranker_inputs.exposures import same_security

        aliases = {"430017": "920017"}
        self.assertTrue(same_security("430017.BJ", "920017.BJ", aliases))
        self.assertFalse(same_security("430017.BJ", "920018.BJ", aliases))
        self.assertFalse(same_security("430017.BJ", "920017.SZ", aliases))
        self.assertFalse(same_security("430017.BJ", "920017.BJ", {}))

    def test_exposure_timing(self):
        from modules.rank.ranker_inputs.exposures import float_cap, metadata

        info = {
            "sector_list": ["SW2:A"],
            "sector_list_as_of_date": "20250101",
            "sector_list_source": "tushare.index_member_all:SW",
            "sector_list_scope": "dated_SW_industry_only",
            "sector_list_available_date": "20250102",
            "provider_revision_history_verified": True,
            "minute_turnover_status": "estimated_prior_session_float_share",
            "minute_turnover_reference": {
                "source": "tushare.daily_basic",
                "ts_code": "x",
                "float_share": 10000,
                "trade_date": "20250103",
            },
            "post_close": {"circ_mv": 999},
        }
        self.assertEqual(
            metadata(info, "x", "20250106"), (10000, "20250103", "A", True)
        )
        info["reference_only_fields"] = ["sector_list"]
        info["point_in_time_reference_withheld"] = ["sector_list"]
        info["provider_revision_history_verified"] = False
        del info["sector_list_available_date"]
        self.assertTrue(metadata(info, "x", "20250106")[3])
        for late in ("20250106", "20250107", "bad", "20240231"):
            info["sector_list_available_date"] = late
            self.assertFalse(metadata(info, "x", "20250106")[3])
        del info["sector_list_available_date"]
        for bad in ("", "20250230", "20250107"):
            info["sector_list_as_of_date"] = bad
            self.assertFalse(metadata(info, "x", "20250106")[3])
        info["sector_list_as_of_date"] = "20250106"
        info["sector_list"].append("SW2:B")
        self.assertFalse(metadata(info, "x", "20250106")[3])
        info["sector_list"].pop()
        info["sector_list_as_of_date"] = "20250107"
        self.assertEqual(metadata(info, "x", "20250106")[2], "")
        self.assertTrue(np.isnan(metadata(info, "y", "20250106")[0]))
        np.testing.assert_allclose(
            float_cap(
                np.full(3, 10000),
                np.array(["20250103", "20250106", "20250102"]),
                "20250103",
                np.full(3, 20.0),
                np.full(3, 2.0),
            ),
            [10, np.nan, np.nan],
        )

    def test_legacy_sw2_is_rebuilt_only_from_dated_records(self):
        from modules.rank.ranker_inputs.exposures import member_at, recover_legacy

        rows = [
            ("20000101", "20000630", "a", "Bank"),
            ("20000701", None, "b", "Materials"),
        ]
        self.assertEqual(member_at(rows, "19991231"), "")
        self.assertEqual(member_at(rows, "20000630"), "Bank")
        self.assertEqual(member_at(rows, "20000701"), "Materials")
        self.assertEqual(
            member_at(rows + [("20000101", None, None, "Bank")], "20000630"), "Bank"
        )
        self.assertEqual(
            member_at(rows + [("20000101", None, "other", "Bank")], "20000630"), ""
        )
        self.assertEqual(
            member_at(rows + [("20000201", None, "b", "Materials")], "20000601"), ""
        )
        raw = {
            "legacy_sw2": np.array(["x", "y", ""]),
            "sw2": np.array(["", "", "A"]),
            "allowed": np.array([False, False, True]),
        }
        with patch(
            "modules.rank.ranker_inputs.exposures.membership", return_value={"x": rows}
        ):
            self.assertEqual(recover_legacy(raw, "20000601", "test"), {0: "Bank"})
        self.assertEqual(raw["sw2"].tolist(), ["Bank", "", "A"])
        self.assertEqual(raw["allowed"].tolist(), [True, False, True])

    def test_training_sw2_exposures(self):
        from modules.rank.ranker_inputs.exposures import derive

        x = np.arange(1.0, 14.0)
        daily = dict.fromkeys(
            ("ret1", "ret5", "ret20", "volatility20", "amount", "close"), x
        )
        raw = {
            "shares": x,
            "share_date": np.full(13, "20250103"),
            "sw2": np.full(13, "A"),
            "allowed": np.arange(13) < 11,
        }
        groups, cap, report = derive(
            raw, np.arange(13), np.arange(13), "20250103", daily, np.ones(13)
        )
        self.assertEqual(report["sw2_admitted"], 11)
        self.assertEqual(report["sw2_peer_valid"], 11)
        self.assertEqual(daily["sw2_ret1"][0], 6.5)
        self.assertTrue(np.isnan(daily["sw2_ret1"][11:]).all())
        self.assertEqual(groups[-1], "")
        self.assertTrue(np.isfinite(cap).all())

    def test_peers_exclude_self_and_unknown(self):
        from modules.rank.ranker_inputs.exposures import peers

        x = np.arange(13, dtype=float) + 1
        d = dict.fromkeys(("ret1", "ret5", "ret20", "amount", "volatility20"), x)
        result = peers(d, np.array(["A"] * 11 + ["", "B"]))
        self.assertEqual(result["sw2_ret1"][0], 6.5)
        self.assertEqual(result["sw2_amount"][0], 65)
        self.assertTrue(np.isnan(result["sw2_ret1"][-2:]).all())
        self.assertIn("joint", cross_section(x, np.array(["A"] * 13), x))

    def test_inference_rejects_labels_and_path_escape(self):
        from modules.rank.ranker_inputs.verify import resolve_input

        with tempfile.TemporaryDirectory() as temp:
            for name in (
                "targets/y001/labels.parquet",
                "shared/../train",
                "C:/outside",
                "audit/file",
                "/dev/null",
            ):
                with self.assertRaises(ValueError):
                    resolve_input(Path(temp), name)

    def test_threshold_and_cost_basis(self):
        start = {"entry_high": "10", "entry_factor": "2", "entry_state": "ok"}
        end = {"exit_close": "20.60", "exit_factor": "1", "exit_state": "ok"}
        self.assertFalse(trade(start, end)[0])
        end["exit_close"] = "20.61"
        self.assertTrue(trade(start, end)[0])
        self.assertEqual(trade(start, {})[:2], (None, None))
        start["entry_state"] = "open_limit_up"
        self.assertEqual(trade(start, {})[:2], (False, None))

    def test_anchor(self):
        info = {
            "schema_version": 3,
            "trade_date": "20251230",
            "adjustment_basis": BASIS,
            "front_adjusted": False,
            "adjustment_basis_uses_future_actions": False,
            "adjustment_anchor_date": "20251231",
            "adjustment_weight": 1,
            "adjustment_offset": 0,
        }
        with self.assertRaises(ValueError):
            check_info(info, "20251230")

    def test_partial_minutes(self):
        x = np.ones((1, 240, 6))
        x[:, 1, :] = np.nan
        out = aggregate(x, 5)
        self.assertEqual(out["volume"].shape, (1, 48))
        self.assertTrue(np.isnan(out["volume"][0, 0]))
        self.assertEqual(out["volume"][0, 1], 5)

    def test_cross_section(self):
        x = np.arange(40.0)
        y = cross_section(x, np.repeat(["a", "b"], 20), np.exp(x / 10))
        self.assertAlmostEqual(y["center"].mean(), 0)
        self.assertAlmostEqual(y["industry"][:20].mean(), 0)
        self.assertAlmostEqual(abs(y["joint"]).max(), 0)
        self.assertTrue(np.isnan(cross_section(x[:10])["z"]).all())

    def test_rolling_gap(self):
        r = Rolling()
        x = np.array([2.0, 1.0])
        for j in range(10):
            v = r.ema("x", x + j, 10)
        np.testing.assert_allclose(v, x + 4.5)
        self.assertTrue(np.isnan(r.ema("x", x * np.nan, 10)).all())
        self.assertTrue(np.isnan(r.ema("x", x, 10)).all())

    def test_cold_refs_pad_left_only(self):
        ids = np.arange(3)
        ref = refs(deque([(0, dict(zip(ids, ids)))]), ids, 60)
        history = deque([(0, ids)])
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            for k, x in {
                "daily": ref,
                "market": ref[0, -20:],
                "intraday": ref[:, -5:],
                "liquidity": ref[:, -1],
            }.items():
                np.savez_compressed(p / (k + "_ref.npz"), ref=x)
            verify_refs(p, history)
            ref[0, 0] = [0, 0]
            np.savez_compressed(p / "daily_ref.npz", ref=ref)
            with self.assertRaisesRegex(ValueError, "pre-calendar"):
                verify_refs(p, history)

    def test_dated_st_never_uses_later_name(self):
        from modules.rank.ranker_inputs.bars import dated_st

        info = {
            "name": "*ST ABC",
            "historical_name_status": "available",
            "name_as_of_date": "19991220",
            "name_available_date": "20000105",
        }
        self.assertEqual(dated_st(info, "20000104"), -1)
        self.assertEqual(dated_st(info, "20000105"), 1)
        info["name_available_date"] = "19991301"
        self.assertEqual(dated_st(info, "20000105"), -1)

    def test_calendar_origin_supervision_guard(self):
        from modules.rank.ranker_inputs.labels import supervise

        with self.assertRaisesRegex(ValueError, "consecutive"):
            list(
                supervise(
                    None,
                    None,
                    ["20000104", "20000105", "20000106"],
                    ["20000104", "20000106"],
                    None,
                )
            )

    def test_reject_sample_drift_before_audit(self):
        from modules.rank.ranker_inputs.history import audit_sample

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp)
            (p / "sample_files.json").write_text('{"shared":{},"pilot":{}}')
            (p / "shared").mkdir()
            (p / "shared/x").write_text("changed")
            with self.assertRaisesRegex(ValueError, "Frozen sample"):
                audit_sample({}, p)
            self.assertFalse((p / "pilot/train").exists())

    def test_compact_shards(self):
        import pyarrow.parquet as pq

        from modules.rank.ranker_inputs.bars import write_table
        from modules.rank.ranker_inputs.index import describe

        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp)
            f = p / "daily.parquet"
            cols = {
                "trade_date": ["20250102"] * 3,
                "row_idx": np.arange(3, dtype="int32"),
                "close": [1.0, 2.0, 3.0],
                "ret": [np.nan, -0.25, 0.125],
            }
            write_table(f, cols, 2)
            self.assertEqual(pq.read_table(f)["ret"].to_pylist(), [None, -0.25, 0.125])
            groups = describe(p, f, 1)["row_groups"]
            self.assertEqual(
                [(x["min_row_idx"], x["max_row_idx"]) for x in groups], [(0, 1), (2, 2)]
            )

    def test_compact_refs(self):
        ids = np.arange(2)
        history = deque((i, ids) for i in range(60))
        ref = refs(deque((i, dict(zip(ids, ids))) for i in range(60)), ids, 60)
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp)
            for name, x in {
                "daily": ref,
                "intraday": ref[:, -5:],
                "market": ref[0, -20:],
                "liquidity": ref[:, -1],
            }.items():
                np.savez_compressed(p / (name + "_ref.npz"), ref=x)
            verify_refs(p, history)
            np.save(p / "daily_ref.npy", ref)
            with self.assertRaises(ValueError):
                verify_refs(p, history)

    def test_full_market_refs(self):
        ids = np.arange(5200)
        history = deque([(i, ids[:5100] if i == 0 else ids) for i in range(60)])
        lookup = deque([(i, dict(zip(a, range(len(a))))) for i, a in history])
        ref = refs(lookup, ids, 60)
        self.assertEqual(ref.shape, (5200, 60, 2))
        self.assertTrue((ref[5100:, 0] == -1).all())
        with tempfile.TemporaryDirectory() as temp:
            p = Path(temp)
            np.save(p / "daily_ref.npy", ref)
            np.save(p / "intraday_ref.npy", ref[:, -5:])
            np.save(p / "market_ref.npy", ref[0, -20:])
            np.save(p / "liquidity_ref.npy", ref[:, -1])
            verify_refs(p, history)
            for a in ([60, 0], [59, -1], [59, 2], [-1, -1]):
                ref[0, -1] = a
                np.save(p / "daily_ref.npy", ref)
                with self.assertRaises(ValueError):
                    verify_refs(p, history)

    @patch("modules.rank.ranker_inputs.shards.shutil.disk_usage")
    def test_reserve(self, mock):
        mock.return_value.total = 1024 * 2**30
        mock.return_value.free = 52 * 2**30
        with self.assertRaises(OSError):
            budget(".", 2**30)
