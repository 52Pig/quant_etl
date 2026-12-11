import hashlib
import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from modules.data_source.minute_history.point_in_time import (
    adjacent_session_returns, intraday_feature_minutes, intraday_reference_features,
    load_backtest_day, minute_prefix,
    post_close_features_for_next_session, protect_record_metadata, recover_raw_price,
)


class PointInTimeMetadataTests(unittest.TestCase):
    def test_backtest_filters_quarantine_and_resolves_identical_market_aliases(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'hs_quant_base_20250103.json'
            def row(code, info):
                info = dict(info, trade_date='20250103')
                return {code[:6]: {'code': code, 'i': info, 'd': [['20250103150000', 12]]}}
            alias = {'adjustment_factor_source': 'tushare_canonical_bse',
                     'adjustment_factor_code': '920001.BJ'}
            rows = [row('600580.SH', {'source_price_quality': {'status': 'quarantined'}}),
                    row('830001.BJ', alias), row('920001.BJ', alias)]
            payload = ''.join(json.dumps(item) + '\n' for item in rows).encode()
            path.write_bytes(payload)
            manifest = {'adjustment_basis': 'daily_adj_divided_by_first_adj',
                        'outputs': {path.name: {'sha256': hashlib.sha256(payload).hexdigest()}}}
            records = load_backtest_day(path, manifest)
            self.assertEqual(list(records), ['920001.BJ'])
            self.assertEqual(records['920001.BJ']['code'], '920001.BJ')
            self.assertEqual(recover_raw_price(Decimal('11'), {
                'adjustment_basis': 'daily_adj_divided_by_first_adj',
                'adjustment_basis_uses_future_actions': False,
                'adjustment_weight': Decimal('1.1'), 'adjustment_offset': Decimal(0)}),
                Decimal('10'))
            canonical_only = [row('830001.BJ', alias)]
            path.write_text(''.join(json.dumps(item) + '\n' for item in canonical_only), encoding='utf-8')
            manifest['outputs'][path.name]['sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
            self.assertIn('920001.BJ', load_backtest_day(path, manifest))
            first = {'920001.BJ': {'i': {'trade_date':'20250102','post_close': {'bar_close': Decimal('10')}}}}
            second = {'920001.BJ': {'i': {'trade_date':'20250103','post_close': {'bar_close': Decimal('11')}}}}
            returns = adjacent_session_returns(first, second, '20250102', '20250103',
                                               ['20250102', '20250103'])
            self.assertEqual(returns['920001.BJ'], Decimal('0.1'))
            row_record = {'i': {'trade_date': '20250103',
                                'post_close': {'bar_close': Decimal('11')}},
                          'd': [['20250103093100', Decimal('10')],
                                ['20250103093200', Decimal('11')]]}
            self.assertEqual(len(minute_prefix(row_record, '20250103093100')), 1)
            self.assertEqual(post_close_features_for_next_session(
                {'920001.BJ': row_record}, '20250103', '20250106',
                ['20250103', '20250106'])['920001.BJ']['bar_close'], Decimal('11'))
            with self.assertRaisesRegex(ValueError, 'next session'):
                post_close_features_for_next_session(
                    {'920001.BJ': row_record}, '20250103', '20250107',
                    ['20250103', '20250106', '20250107'])
            with self.assertRaisesRegex(ValueError, 'consecutive'):
                adjacent_session_returns({}, records, '20241231', '20250103',
                                         ['20241231', '20250102', '20250103'])
            with self.assertRaisesRegex(ValueError, 'consecutive'):
                adjacent_session_returns(first, second, '20250102', '20250104',
                                         ['20250102', '20250103', '20250104'])
            self.assertEqual(adjacent_session_returns({}, records, '20250102', '20250103',
                                                       ['20250102', '20250103']), {})

    def test_intraday_features_do_not_use_zero_trade_source_prices_or_display_metadata(self):
        record = {'i': {'trade_date': '20030425', 'industry_name': 'display',
                        'reference_only_fields': ['industry_name'], 'name': 'known',
                        'name_source': 'tushare.namechange', 'name_as_of_date': '20030101',
                        'name_available_date': '20030102', 'post_close': {'pe': 100}},
                  'd': [['20030425110400', 99, 99, 99, 99, 0, 0, 0, 0, 0, 0],
                        ['20030425110500', 10, 10, 10, 10, 1, 1, 0, 0, 0, None],
                        ['20030425110600', 10, 11, 11, 10, 0, 0, 1, 10, 1, 0],
                        ['20030425110700', 11, 11, 11, 11, 1, 1, 0, 0, 0, None]]}
        prefix = intraday_feature_minutes(record, '20030425110600')
        self.assertEqual(prefix[0][1:5], [None, None, None, None])
        self.assertEqual(prefix[2][1:5], [10, 10, 10, 10])
        self.assertEqual(prefix[2][5:7], [0, 0])
        extended = intraday_feature_minutes(record, '20030425110700')
        self.assertEqual(extended[:3], prefix)
        self.assertEqual(extended[3][8:11], [Decimal('10.0000'), 1, None])
        self.assertEqual(record['d'][2][2], 11)
        self.assertEqual(intraday_reference_features(record), {'name': 'known'})

    def test_local_and_retrospective_references_are_withheld(self):
        info = {
            'name': 'Snapshot name',
            'name_source': 'local_quant_data_snapshot',
            'name_as_of_date': '20251231',
            'name_available_date': '20241231',
            'industry_name': 'Banking',
            'industry_source': 'tushare.index_member_all:SW',
            'industry_as_of_date': '20240101',
            'sector_list': ['SW2:Banking'],
            'sector_list_source': 'tushare.index_member_all:SW',
            'sector_list_as_of_date': '20240101',
            'sector_list_scope': 'dated_SW_industry_only',
            'total_mv': Decimal('123.4567'),
            'feature_cutoff': 'after_close',
        }
        protect_record_metadata(info, '20250102')
        self.assertEqual(info['name'], '')
        self.assertIsNone(info['industry_name'])
        self.assertEqual(info['sector_list'], [])
        self.assertEqual(info['point_in_time_reference_withheld'], [
            'name', 'industry_name', 'sector_list'])
        self.assertNotIn('sector_list_scope', info)
        self.assertNotIn('name_available_date', info)
        self.assertEqual(info['total_mv'], Decimal('123.4567'))
        self.assertEqual(info['feature_cutoff'], 'after_close')
        self.assertEqual(info['daily_feature_availability'], 'next_trading_day_or_later')
        self.assertIs(info['provider_revision_history_verified'], False)

    def test_effective_and_announced_name_is_retained(self):
        info = {
            'name': 'Historical name',
            'name_source': 'tushare.namechange',
            'name_as_of_date': '20250102',
            'name_available_date': '2024-12-31',
        }
        protect_record_metadata(info, '20250102')
        self.assertEqual(info['name'], 'Historical name')
        self.assertEqual(info['name_available_date'], '2024-12-31')
        self.assertNotIn('name', info['point_in_time_reference_withheld'])

    def test_dated_industry_membership_is_retained_when_effective(self):
        info = {
            'industry_name': '??',
            'industry_source': 'tushare.index_member_all:SW',
            'industry_as_of_date': '19910403',
            'industry_available_date': '19910403',
            'sector_list': ['SW1:??', 'SW2:??????'],
            'sector_list_source': 'tushare.index_member_all:SW',
            'sector_list_as_of_date': '19910403',
            'sector_list_available_date': '19910403',
            'sector_list_scope': 'dated_SW_industry_only',
        }
        protect_record_metadata(info, '20160104')
        self.assertEqual(info['industry_name'], '??')
        self.assertEqual(info['sector_list'], ['SW1:??', 'SW2:??????'])
        self.assertEqual(info['point_in_time_reference_withheld'], ['name'])
        self.assertEqual(info['basic_metadata_status'], 'point_in_time_reference_partial')

    def test_dated_industry_membership_after_session_is_withheld(self):
        info = {
            'industry_name': '??',
            'industry_source': 'tushare.index_member_all:SW',
            'industry_as_of_date': '20160105',
            'industry_available_date': '20160105',
            'sector_list': ['SW1:??'],
            'sector_list_source': 'tushare.index_member_all:SW',
            'sector_list_as_of_date': '20160105',
            'sector_list_available_date': '20160105',
            'sector_list_scope': 'dated_SW_industry_only',
        }
        protect_record_metadata(info, '20160104')
        self.assertIsNone(info['industry_name'])
        self.assertEqual(info['sector_list'], [])
        self.assertEqual(info['point_in_time_reference_withheld'],
                         ['name', 'industry_name', 'sector_list'])

    def test_same_day_announcement_future_effective_or_bad_date_is_withheld(self):
        for effective, announcement in (
            ('20250101', '20250102'), ('20250102', '20250103'),
            ('20250103', '20241231'), ('20250230', '20241231'),
            ('20250101', ''),
        ):
            with self.subTest(effective=effective, announcement=announcement):
                info = {
                    'name': 'Unusable name',
                    'name_source': 'tushare.namechange',
                    'name_as_of_date': effective,
                    'name_available_date': announcement,
                }
                protect_record_metadata(info, '20250102')
                self.assertEqual(info['name'], '')
                self.assertEqual(info['name_source'], '')
                self.assertEqual(info['name_as_of_date'], '')

    def test_future_factor_and_daily_share_cannot_change_earlier_minutes(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace

        from modules.data_source.minute_history.pipeline import (
            first_factor, json_text, legacy_record, verify_annual_day,
        )

        code = '000001.SZ'
        day = '20250102'
        bars = [['09:31', *map(Decimal, ('10', '11', '9', '10', '100', '1000'))]]
        factors = {'20000104': Decimal(2), day: Decimal(3)}
        with TemporaryDirectory() as directory:
            factor_dir = Path(directory)
            (factor_dir / (code + '.csv')).write_text('fixture', encoding='utf-8')
            job = SimpleNamespace(c={'point_in_time': True, 'precision': 60,
                                    'ratio_tolerance': '1e-16',
                                    'output_precision': {'price': 4, 'adjustment': 16, 'percent': 4, 'volume': 18}},
                                  paths={'factor_dir': factor_dir,
                                         'anchor_file': factor_dir / 'unused'})

            def build(shares):
                anchor_day, anchor = first_factor(factors)
                metadata = {'daily': {'values': {'pre_close': 9}},
                            'daily_basic': {'values': {'float_share': shares, 'pe': 5}}}
                wrapped, _ = legacy_record(job, code, day, bars, factors[day], anchor, metadata,
                                           anchor_date=anchor_day)
                verify_annual_day(job, code, day, bars, json_text(wrapped),
                                  factors[day], anchor, anchor_day)
                return wrapped['000001']

            original = build(10)
            factors['20260105'] = Decimal(600)
            changed = build(20)
            self.assertEqual(original['d'], changed['d'])
            self.assertEqual(changed['d'][0][2], Decimal(15))
            self.assertIsNone(changed['d'][0][10])
            self.assertNotIn('float_share', changed['i'])
            self.assertEqual(changed['i']['post_close']['float_share'], Decimal(20))

    def test_historical_sw_membership_is_visible_but_display_only_without_publication_date(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace

        from modules.data_source.minute_history.pipeline import (
            legacy_record, verify_point_in_time_metadata,
        )

        code = '000001.SZ'
        day = '20160104'
        industry = {
            'industry_name': '??',
            'source': 'tushare.index_member_all:SW',
            'as_of_date': '19910403',
            'sector_list': ['SW1:??', 'SW2:?????'],
            'sector_list_source': 'tushare.index_member_all:SW',
        }
        bars = [['09:31', *map(Decimal, ('10', '10', '10', '10', '100', '1000'))]]
        with TemporaryDirectory() as directory:
            factor_dir = Path(directory)
            (factor_dir / (code + '.csv')).write_text('fixture', encoding='utf8')
            job = SimpleNamespace(
                c={'point_in_time': True, 'precision': 60, 'output_precision': {
                    'price': 4, 'adjustment': 16, 'percent': 4, 'volume': 18,
                    'amount_wan': 6, 'share_capital': 4, 'valuation': 4,
                    'market_value': 4}},
                paths={'factor_dir': factor_dir, 'anchor_file': factor_dir / 'unused'},
            )
            wrapped, _ = legacy_record(
                job, code, day, bars, Decimal(2), Decimal(1),
                {'historical_name': {
                    'name': '????', 'start_date': '20120802',
                    'ann_date': '20120120', 'source': 'tushare.namechange'},
                 'historical_industry': industry,
                 'daily': {'values': {'pre_close': Decimal(9)}},
                 'daily_basic': {'values': {}}},
                anchor_date='19910403')
        info = wrapped['000001']['i']
        self.assertEqual(info['industry_name'], '??')
        self.assertEqual(info['sector_list'], ['SW1:??', 'SW2:?????'])
        self.assertEqual(info['reference_only_fields'], ['industry_name', 'sector_list'])
        self.assertEqual(info['point_in_time_reference_withheld'],
                         ['industry_name', 'sector_list'])
        verify_point_in_time_metadata(info, wrapped['000001']['d'])

    def test_prefetched_historical_industry_without_public_date_is_display_only(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace

        from modules.data_source.minute_history.pipeline import legacy_record, verify_point_in_time_metadata

        code = '000001.SZ'
        day = '20160104'
        bars = [['09:31', *map(Decimal, ('10', '10', '10', '10', '100', '1000'))]]
        with TemporaryDirectory() as directory:
            factor_dir = Path(directory)
            (factor_dir / (code + '.csv')).write_text('fixture', encoding='utf8')
            job = SimpleNamespace(
                c={'point_in_time': True, 'precision': 60, 'output_precision': {
                    'price': 4, 'adjustment': 16, 'percent': 4, 'volume': 18,
                    'amount_wan': 6, 'share_capital': 4, 'valuation': 4,
                    'market_value': 4}},
                paths={'factor_dir': factor_dir, 'anchor_file': factor_dir / 'unused'},
            )
            wrapped, _ = legacy_record(
                job, code, day, bars, Decimal(2), Decimal(1),
                {'historical_industry': {
                    'industry_name': 'Banking',
                    'source': 'tushare.prefetched_historical_metadata',
                    'as_of_date': '20161230', 'sector_list': ['Banking'],
                    'sector_list_source': 'tushare.prefetched_historical_metadata'},
                 'local_reference': {
                    'name': 'Prefetched name', 'name_date': '20161230',
                    'name_source': 'tushare.prefetched_historical_metadata'},
                 'daily': {'values': {'pre_close': Decimal(9)}},
                 'daily_basic': {'values': {}}},
                anchor_date='19910403')
        info = wrapped['000001']['i']
        self.assertEqual(info['industry_name'], 'Banking')
        self.assertEqual(info['sector_list'], ['Banking'])
        self.assertEqual(info['reference_only_fields'], ['industry_name', 'name', 'sector_list'])
        verify_point_in_time_metadata(info, wrapped['000001']['d'])


    def test_annual_prefetch_maps_name_date_for_point_in_time_records(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        from unittest.mock import patch

        from modules.data_source.minute_history.pipeline import daily_metadata

        with TemporaryDirectory() as directory:
            root = Path(directory)
            reports = root / 'reports' / 'point-in-time'
            reports.mkdir(parents=True)
            cache = root / 'reports' / 'basic_metadata_prefetch' / '2016'
            cache.mkdir(parents=True)
            item = {'code': '002377.SZ', 'trade_date': '20161230',
                    'name': 'Historical name', 'industry_name': 'Industry',
                    'sector_list': ['Industry'], 'name_source': 'tushare.namechange',
                    'industry_source': 'tushare.bak_basic.industry',
                    'sector_list_source': 'tushare.bak_basic.industry', 'status': 'complete'}
            (cache / 'records.jsonl').write_text(
                json.dumps(item) + '\n', encoding='utf8')
            job = SimpleNamespace(
                reports=reports,
                c={'point_in_time': True,
                   'annual': {'skip_tushare_enrichment': True},
                   'features': {'sample_daily_apis': [], 'training_daily_apis': []}},
                annual_metadata=SimpleNamespace(market_daily_ready=True),
                historical_reference_failures={})
            with patch('modules.data_source.minute_history.pipeline.dated_reference_metadata',
                       return_value=(None, None, [])):
                result, _ = daily_metadata(job, '002377.SZ', '20160104')
            reference = result['local_reference']
            self.assertEqual(reference['name'], 'Historical name')
            self.assertEqual(reference['name_date'], '20161230')
            self.assertEqual(reference['industry_date'], '20161230')

    def test_overlapping_disclosures_keep_agreed_name_and_withhold_conflict(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        from unittest.mock import patch

        from modules.data_source.minute_history.pipeline import dated_reference_metadata

        code = '601368.SH'
        rows = [[code, 'Water', '20250625', None, '20250625'],
                [code, 'Water', '20150612', None, '20150612']]
        response = {'response': {'data': {
            'fields': ['ts_code', 'name', 'start_date', 'end_date', 'ann_date'],
            'items': rows}}}
        with TemporaryDirectory() as directory:
            cache = Path(directory) / 'namechange.json.gz'
            cache.write_bytes(b'fixture')
            for conflicting in (False, True):
                with self.subTest(conflicting=conflicting):
                    rows[0][1] = 'Other' if conflicting else 'Water'
                    job = SimpleNamespace(c={'point_in_time': True, 'features': {'offline': True}})
                    provider = SimpleNamespace(cache_job=job, dependencies={})
                    with patch('modules.data_source.minute_history.pipeline.api_request',
                               return_value=(response, cache)):
                        name, _, _ = dated_reference_metadata(job, provider, code, '20250626', {})
                        if conflicting:
                            self.assertIsNone(name)
                            self.assertEqual(job.historical_reference_failures[(code, 'namechange')],
                                             'ambiguous_historical_name')
                        else:
                            self.assertEqual(name['name'], 'Water')
                            self.assertEqual(name['ann_date'], '20150612')
                        previous, _, _ = dated_reference_metadata(job, provider, code, '20250625', {})
                        self.assertEqual(previous['ann_date'], '20150612')
                        self.assertNotIn((code, 'namechange'), job.historical_reference_failures)

    def test_zero_minutes_are_retained_for_sessions_with_trading_activity(self):
        import io
        from types import SimpleNamespace
        from zipfile import ZipFile
        from modules.data_source.minute_history.pipeline import read_days

        job = SimpleNamespace(c={'point_in_time': True, 'source_encoding': 'utf-8',
                                 'execution': {'max_rows_per_day': 240}})
        source = (
            'trade_time,open,high,low,close,vol,amount\n'
            '2025-01-02 09:31:00,10,10,10,10,0,0\n'
            '2025-01-02 09:32:00,10,10,10,10,100,1000\n'
            '2025-01-02 09:33:00,10,10,10,10,0,0\n'
            '2025-01-03 09:31:00,10,10,10,10,0,0\n'
        )
        data=io.BytesIO()
        with ZipFile(data,'w') as archive:
            archive.writestr('000001.SZ.csv',source)
        with ZipFile(data) as archive:
            days=list(read_days(job,archive,archive.infolist()[0],2025))
        self.assertEqual(len(days),1)
        self.assertEqual(days[0][0],'20250102')
        self.assertEqual([row[0] for row in days[0][1]],['09:31','09:32','09:33'])
