import csv
import io
import json
import tempfile
import unittest
import zipfile
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from modules.data_source.minute_history.pipeline import (
    Job, api_request, json_text, legacy_transform_record, members, number, read_days, save,
    sample, validate_sample, build_year, sha, prepare_factors, legacy_record, training_features,
    AnnualMetadata, validate_year, verify_annual_day, local_basic_metadata,
)


class MinuteHistoryTests(unittest.TestCase):
    def test_skip_tushare_enrichment_marks_deferred_without_requests(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.config_path = Path('config/quant_etl.example.toml').resolve()
            job.paths['annual_cache_dir'] = root/'cache'
            job.c['annual'] = {'cache_only_apis': [], 'skip_tushare_enrichment': True}
            job.c['features'].update(sample_daily_apis=['daily'], training_daily_apis=['daily_basic'])
            provider = AnnualMetadata(job, 2025)
            provider.daily_apis = ['daily', 'daily_basic']
            provider.active_code = None
            job.annual_metadata = provider

            with patch('modules.data_source.minute_history.pipeline.api_request',
                       side_effect=AssertionError('Tushare request must be skipped')):
                result, _ = provider.request('daily', {'ts_code': '000001.SZ', 'trade_date': '20250102'})

            self.assertTrue(result['acquisition_error'])
            self.assertEqual(result['acquisition_status'], 'deferred_performance')
            self.assertTrue((job.reports/'2025/metadata_failures/enrichment_deferred.json').is_file())

    def test_annual_metadata_reuses_failure_status_without_disk_read(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.config_path = Path('config/quant_etl.example.toml').resolve()
            job.paths['annual_cache_dir'] = root/'cache'
            job.c['annual'] = {'cache_only_apis': []}
            job.c['features'].update(sample_daily_apis=[], training_daily_apis=[])
            provider = AnnualMetadata(job, 2025)
            failure = root/'metadata_failures'/'daily.json'
            provider.active_code = '000001.SZ'
            provider.tables[('daily', 'all')] = ({'20250102': [{'ts_code': '000001.SZ'}]}, failure)
            provider.failure_statuses[str(failure)] = 'deferred_performance'

            with patch('pathlib.Path.read_text', side_effect=AssertionError('re-read failure file')):
                result, _ = provider.request('daily', {'ts_code': '000001.SZ', 'trade_date': '20250102'})

            self.assertTrue(result['acquisition_error'])
            self.assertEqual(result['acquisition_status'], 'deferred_performance')

    def test_cache_only_features_defer_without_network_and_preserve_reason(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.config_path = Path('config/quant_etl.example.toml').resolve()
            job.paths['annual_cache_dir'] = root/'cache'
            job.c['annual'] = {'response_limits':{'moneyflow':6000},'max_partitions_per_query':3,
                'max_total_rows':100,'max_memory_bytes':2**40,'nonblocking_apis':['moneyflow'],
                'cache_only_apis':['moneyflow']}
            job.c['features'].update(training_daily_apis=['moneyflow'],max_rows_per_response=2000)
            provider = AnnualMetadata(job,2025)
            provider.daily_apis = ['moneyflow']
            with patch('modules.data_source.minute_history.pipeline.api_request',side_effect=AssertionError('network forbidden')):
                key,table = provider.fetch(('moneyflow',{'ts_code':'000036.SZ',
                                             'start_date':'20250101','end_date':'20251231'}))
                provider.tables[key] = table
                provider.active_code = '000036.SZ'
                job.annual_metadata = provider
                groups,_ = training_features(job,'000036.SZ','20250102')
            self.assertEqual(groups['moneyflow']['status'],'deferred_performance')
            self.assertEqual(groups['moneyflow']['values'],{})
            self.assertEqual(json.loads(table[1].read_text())['status'],'deferred_performance')

    def test_limit_failure_and_truncation_are_recorded_without_using_bad_values(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.config_path = Path('config/quant_etl.example.toml').resolve()
            job.paths['annual_cache_dir'] = root/'cache'
            job.c['features'].update(training_daily_apis=['stk_limit'],max_rows_per_response=2000)
            job.c['annual'] = {'response_limits':{'stk_limit':1},'max_partitions_per_query':3,
                'max_total_rows':100,'max_memory_bytes':2**40,'nonblocking_apis':['stk_limit']}
            provider = AnnualMetadata(job,2025)
            provider.daily_apis = ['stk_limit']
            params = {'ts_code':'000036.SZ','start_date':'20250102','end_date':'20250102'}
            with patch('modules.data_source.minute_history.pipeline.api_request',side_effect=RuntimeError('503')):
                key,table = provider.fetch(('stk_limit',params))
            provider.tables[key] = table
            provider.active_code = '000036.SZ'
            job.annual_metadata = provider
            groups,evidence = training_features(job,'000036.SZ','20250102')
            self.assertEqual(groups['stk_limit']['status'],'request_failed')
            self.assertEqual(groups['stk_limit']['values'],{})
            self.assertEqual(len(evidence),1)
            path = root/'response'
            path.write_text('response')
            wrapped = {'response':{'data':{'fields':['ts_code','trade_date'],
                'items':[['000036.SZ','20250102']]}}}
            with patch('modules.data_source.minute_history.pipeline.api_request',return_value=(wrapped,path)):
                key,table = provider.fetch(('stk_limit',params))
                self.assertEqual(table[0],{})
                self.assertIn('possible truncation',json.loads(table[1].read_text())['reason'])

    def test_name_and_daily_failures_are_explicit_not_successful_empty_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.config_path = Path('config/quant_etl.example.toml').resolve()
            job.paths['annual_cache_dir'] = root/'cache'
            job.c['annual'] = {'response_limits':{'daily':6000,'namechange':10000},
                'max_partitions_per_query':3,'max_total_rows':100,
                'max_memory_bytes':2**40,'nonblocking_apis':['namechange','daily']}
            provider = AnnualMetadata(job,2025)
            provider.daily_apis = ['daily']
            with patch('modules.data_source.minute_history.pipeline.api_request',side_effect=RuntimeError('503')):
                key,table = provider.fetch(('namechange',{'ts_code':'000016.SZ'}))
                provider.tables[key] = table
                provider.active_code = '000016.SZ'
                wrapped,path = provider.request('namechange',{'ts_code':'000016.SZ'})
                self.assertTrue(wrapped['acquisition_error'])
                self.assertEqual(json.loads(path.read_text())['status'],'request_failed')
                self.assertEqual(list((root/'cache').glob('**/*.gz')),[])
                _,table = provider.fetch(('daily',{'ts_code':'000016.SZ','start_date':'20250101','end_date':'20251231'}))
                self.assertEqual(table[0],{})
                self.assertEqual(json.loads(table[1].read_text())['api'],'daily')

    def test_annual_date_partition_respects_cap_and_exact_filters(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.config_path = Path('config/quant_etl.example.toml').resolve()
            job.paths['annual_cache_dir'] = root/'cache'
            job.c['annual'] = {'response_limits':{'daily':2},'max_partitions_per_query':5,
                              'max_total_rows':10,'max_memory_bytes':2**40}
            provider = AnnualMetadata(job,2025)
            provider.daily_apis = ['daily']
            path = root/'response'
            path.write_text('response')
            calls = []
            def response(_job,api,params,fields=''):
                calls.append(dict(params))
                rows = [['000001.SZ','20250102'],['000001.SZ','20250103']]
                rows = [r for r in rows if params['start_date']<=r[1]<=params['end_date']]
                return {'response':{'data':{'fields':['ts_code','trade_date'],'items':rows}}},path
            with patch('modules.data_source.minute_history.pipeline.api_request',side_effect=response):
                key,table = provider.fetch(('daily',{'ts_code':'000001.SZ',
                                                       'start_date':'20250102','end_date':'20250103'}))
            self.assertEqual(len(calls),3)
            self.assertTrue(all('offset' not in c and 'limit' not in c for c in calls))
            self.assertEqual(set(table[0]),{'20250102','20250103'})
            provider.tables[key] = table
            provider.active_code = '000001.SZ'
            wrapped,_ = provider.request('daily',{'ts_code':'000001.SZ','trade_date':'20250102'})
            self.assertEqual(len(wrapped['response']['data']['items']),1)
            with patch('modules.data_source.minute_history.pipeline.api_request',side_effect=RuntimeError('timeout')) as m:
                with self.assertRaisesRegex(RuntimeError,'timeout'):
                    provider.fetch(('daily',{'ts_code':'000001.SZ','start_date':'20250102','end_date':'20250103'}))
                self.assertEqual(m.call_count,1)

    def test_annual_partition_rejects_wrong_identity_date_and_unbounded_cap(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.config_path = Path('config/quant_etl.example.toml').resolve()
            job.paths['annual_cache_dir'] = root/'cache'
            job.c['annual'] = {'response_limits':{'daily':2},'max_partitions_per_query':3,
                              'max_total_rows':10,'max_memory_bytes':2**40}
            provider = AnnualMetadata(job,2025)
            provider.daily_apis = ['daily']
            path = root/'response'
            path.write_text('response')
            wrapped = {'response':{'data':{'fields':['ts_code','trade_date'],
                                           'items':[['000002.SZ','20250102']]}}}
            query = ('daily',{'ts_code':'000001.SZ','start_date':'20250102','end_date':'20250102'})
            with patch('modules.data_source.minute_history.pipeline.api_request',return_value=(wrapped,path)):
                with self.assertRaisesRegex(ValueError,'security filter ignored'):
                    provider.fetch(query)
                wrapped['response']['data']['items'] = [['000001.SZ','20250103']]
                with self.assertRaisesRegex(ValueError,'date filter ignored'):
                    provider.fetch(query)
                wrapped['response']['data']['items'] = [['000001.SZ','20250102']]*2
                with self.assertRaisesRegex(ValueError,'duplicate daily security key'):
                    provider.fetch(query)

    def test_annual_build_publish_validate_and_tamper(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c.update({'start_year':2025,'end_year':2025,'anchor_encoding':'utf-8',
                'raw_price_tolerance':'1e-24','ratio_tolerance':'1e-28',
                'supplier_price_tolerance':'0','supplier_volume_tolerance':'0',
                'supplier_amount_tolerance':'0',
                'approval':{'sample_manually_accepted':True,'feature_coverage_accepted':True},
                'annual':{'supplier_difference_policy':'report_source_preserved',
                    'output_source_multiplier':1,'amount_rounding_tolerance_yuan':'0.0001',
                    'max_memory_bytes':2**40,'max_difference_examples':10}})
            job.c['features'].update({'sample_daily_apis':['daily','daily_basic'],
                                     'enrich_training_samples':False})
            job.c['execution'].update({'min_free_bytes':0,'max_open_files':8})
            job.paths.update({'source_root':root,'factor_dir':root/'factors',
                'anchor_file':root/'snapshot.csv','latest_factor_file':root/'latest.json',
                'output_root':root/'output'})
            job.paths['factor_dir'].mkdir()
            job.paths['output_root'].mkdir()
            job.paths['anchor_file'].write_text('code,date,adj_factor\n000001.SZ,20261130,4\n')
            (job.paths['factor_dir']/'000001.SZ.csv').write_text(
                'code,date,adj_factor\n000001.SZ,20250102,2\n000001.SZ,20250103,4\n')
            prepare_factors(job)
            save(job.reports/'2025-sample/acceptance.json', {'status':'automatic_sample_pass',
                 'price_transform_pass':True,'price_replay_pass':True,'source_volume_amount_exact_pass':True})
            dependency = root/'dependency'
            dependency.write_text('immutable dependency')
            class Provider:
                dates = ['20250102','20250103']
                dependencies = {str(dependency):{'path':str(dependency),'sha256':sha(dependency)}}
                def __init__(self, job, year): pass
                def prepare(self): pass
                def request(self, api, params):
                    date = params.get('trade_date')
                    rows = ([{'ts_code':'000001.SZ','trade_date':date,'pre_close':1,
                              'open':1,'high':1,'low':1,'close':1,'vol':1,'amount':Decimal('.1')}]
                            if api == 'daily' else [])
                    fields = list(rows[0]) if rows else []
                    return {'response':{'data':{'fields':fields,
                        'items':[[r.get(k) for k in fields] for r in rows]}}}, dependency
            with zipfile.ZipFile(root/'2025.zip','w') as z:
                z.writestr('2025/000001.SZ.csv',
                    'trade_time,open,high,low,close,vol,amount\n'
                    '2025-01-02 09:31:00,1,1,1,1,100,100\n'
                    '2025-01-03 09:31:00,1,1,1,1,100,100\n')
            with patch('modules.data_source.minute_history.pipeline.AnnualMetadata',Provider):
                result = build_year(job,2025)
            self.assertEqual((result['source_securities'],result['files'],result['minutes']),(1,2,2))
            self.assertEqual(result['missing_daily_basic'],2)
            self.assertEqual(validate_year(job,2025)['status'],'full_year_source_pass')
            path = job.paths['output_root']/'2025/hs_quant_base_20250102.json'
            record = json.loads(path.read_text())['000001']
            self.assertEqual(record['d'][0][2],.5)
            self.assertFalse(record['i']['daily_basic_available'])
            self.assertIsNone(record['d'][0][10])
            path.write_text(path.read_text()+' ')
            with self.assertRaisesRegex(ValueError,'hash mismatch'):
                validate_year(job,2025)
            with self.assertRaises(FileExistsError):
                build_year(job,2025)

    def test_annual_source_arithmetic_rejects_changed_output(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            job.c.update({'raw_price_tolerance':'1e-24','ratio_tolerance':'1e-28',
                'annual':{'amount_rounding_tolerance_yuan':'0.0001'}})
            raw = [['09:31', *(Decimal(1) for _ in range(4)),Decimal(100),Decimal(100)]]
            result = legacy_transform_record(job,'000001.SZ','20250102',raw,Decimal(1),Decimal(2),
                {'daily':{'values':{'pre_close':None}}},Decimal('.5'),Decimal(0))
            verify_annual_day(job,'000001.SZ','20250102',raw,json_text(result),Decimal(1),Decimal(2))
            result['000001']['d'][0][2] = Decimal('.6')
            with self.assertRaisesRegex(ValueError,'source price/replay'):
                verify_annual_day(job,'000001.SZ','20250102',raw,json_text(result),Decimal(1),Decimal(2))

    def test_all_output_decimal_categories_have_caps(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            job.c['output_precision'] = {'price': 28, 'adjustment': 28, 'volume': 18,
                'share_capital': 4, 'percent': 4, 'valuation': 4, 'market_value': 4, 'amount_wan': 8}
            raw = [['09:31', *(Decimal('11.123456789012345678901234567890123') for _ in range(4)),
                    Decimal('15044.999999999998'), Decimal('123456.78')]]
            metadata = {'daily': {'values': {'pre_close': Decimal('11.7')}},
                        'daily_basic': {'values': {'float_share': Decimal('1940560.123456789')}}}
            with __import__('decimal').localcontext() as ctx:
                ctx.prec = 60
                weight = Decimal(1) / 3
            rec = legacy_transform_record(job, '000001.SZ', '20250102', raw,
                    Decimal('1.1234567890123456789012345678901'), Decimal(5), metadata,
                    weight, Decimal('-.1234567890123456789012345678901'))['000001']
            self.assertEqual(rec['i']['float_share'], Decimal('1940560.1235'))
            self.assertEqual(-rec['i']['vwap'].as_tuple().exponent, 28)
            self.assertEqual(-rec['i']['adjustment_weight'].as_tuple().exponent, 28)
            parsed = json.loads(json_text(rec), parse_float=Decimal)
            def check(value):
                if isinstance(value, dict):
                    for child in value.values(): check(child)
                elif isinstance(value, list):
                    for child in value: check(child)
                elif isinstance(value, Decimal):
                    self.assertLessEqual(-value.as_tuple().exponent, 28)
            check(parsed)
            self.assertEqual(json_text(Decimal('1.230000')), '1.23')
            self.assertEqual(json_text(Decimal('-0.000')), '0')
            job.c['output_precision']['price'] = 2
            rounded = legacy_transform_record(job, '000001.SZ', '20250102', raw,
                Decimal(1), Decimal(5), metadata, weight, Decimal('-.1234'))['000001']
            self.assertLessEqual(-rounded['d'][0][1].as_tuple().exponent, 2)
            self.assertEqual(rounded['i']['name'], '')

    def test_four_decimal_qfq_prices_replay_with_configured_rounding_bound(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            job.c.update({'raw_price_tolerance': '1e-24', 'ratio_tolerance': '1e-28',
                          'annual': {'amount_rounding_tolerance_yuan': '0.0051'},
                          'output_precision': {'price': 4, 'adjustment': 16, 'volume': 18,
                              'share_capital': 4, 'percent': 4, 'valuation': 4,
                              'market_value': 4, 'amount_wan': 6}})
            raw = [['09:31', *(Decimal('10.123456789') for _ in range(4)),
                    Decimal('100'), Decimal('12345.67')]]
            ratio = Decimal('0.7123456789')
            record = legacy_transform_record(job, '000001.SZ', '20250102', raw,
                Decimal('7.123456789'), Decimal('10'),
                {'daily': {'values': {'pre_close': None}}}, ratio, Decimal(0))['000001']
            serialized = json_text({'000001': record})
            verified = verify_annual_day(job, '000001.SZ', '20250102', raw,
                serialized, Decimal('7.123456789'), Decimal('10'))
            self.assertEqual(verified['d'][0][1], Decimal('7.2114'))
            self.assertEqual(-verified['d'][0][1].as_tuple().exponent, 4)

    def test_local_basic_snapshot_populates_names_industry_and_boards(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            snapshot = root/'daily.jsonl'
            snapshot.write_text(json.dumps({'000001': {'code': '000001.SZ', 'name': 'Example Bank',
                'i': {'name': 'Example Bank', 'industry_name': 'Bank'}}})+'\n', encoding='utf-8')
            sectors = root/'stock_base_info.json'
            sectors.write_text(json.dumps({'000001.SZ': {'xt_bk': ['SW1Bank', 'SW1Bank加权',
                'SW2Joint stock bank', 'SW3Commercial bank']}}), encoding='utf-8')
            job.c['features'].update({'local_metadata_reference_file': str(snapshot),
                'local_metadata_reference_date': '20261201', 'local_metadata_encoding': 'utf-8',
                'local_sector_reference_file': str(sectors), 'local_sector_reference_date': '20251218',
                'local_sector_encoding': 'utf-8'})
            rows, evidence = local_basic_metadata(job, {'000001.SZ'})
            rec = legacy_transform_record(job, '000001.SZ', '20250102',
                [['09:31', *(Decimal(10) for _ in range(4)), Decimal(100), Decimal(1000)]],
                Decimal(1), Decimal(2), {'daily': {'values': {'pre_close': None}},
                    'local_reference': rows['000001.SZ']}, Decimal('0.5'), Decimal(0))['000001']
            self.assertEqual(rec['i']['name'], 'Example Bank')
            self.assertEqual(rec['i']['industry_name'], 'Bank')
            self.assertEqual(rec['i']['sector_list'], ['Bank', 'Joint stock bank', 'Commercial bank'])
            self.assertEqual(rec['i']['basic_metadata_status'], 'local_snapshot_not_point_in_time')
            self.assertEqual(len(evidence), 2)

    def test_daily_feature_policy_and_aggregation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['features'].update({'training_daily_apis': ['block_trade', 'moneyflow'],
                                     'max_rows_per_response': 2000})
            path = root / 'response'
            path.write_text('response')
            tables = {
                'block_trade': [dict(ts_code='000001.SZ', trade_date='20250102',
                                     vol=10, amount=100, buyer='A'),
                                dict(ts_code='000001.SZ', trade_date='20250102',
                                     vol=20, amount=220, buyer='B')],
                'moneyflow': [dict(ts_code='000001.SZ', trade_date='20250102',
                                   net_mf_amount=Decimal('-12.345678901'),
                                   unknown_field=999999999999)]}
            def response(_job, api, params):
                rows = tables[api]
                fields = list(rows[0])
                return {'response': {'data': {'fields': fields,
                    'items': [[r.get(k) for k in fields] for r in rows]}}}, path
            with patch('modules.data_source.minute_history.pipeline.api_request', side_effect=response):
                groups, _ = training_features(job, '000001.SZ', '20250102')
                self.assertEqual(groups['block_trade']['values'],
                                 {'record_count': 2, 'total_vol': Decimal('3000'),
                                  'total_amount': Decimal('320')})
                self.assertEqual(groups['moneyflow']['values'],
                                 {'net_mf_amount': Decimal('-12.34567890')})
                tables['block_trade'][1] = tables['block_trade'][0]
                ambiguous, _ = training_features(job, '000001.SZ', '20250102')
                self.assertEqual(ambiguous['block_trade']['status'], 'ambiguous_duplicate_records')
                self.assertEqual(ambiguous['block_trade']['values'], {})
                tables['block_trade'] = []
                job.c['features']['training_daily_apis'] = ['stk_factor_pro']
                with self.assertRaisesRegex(ValueError, 'allowlist'):
                    training_features(job, '000001.SZ', '20250102')

    def test_daily_feature_empty_and_wrong_date_are_distinct(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['features'].update({'training_daily_apis': ['margin_detail'],
                                     'max_rows_per_response': 2000})
            path = root / 'response'
            path.write_text('response')
            wrapped = {'response': {'data': {'fields': ['ts_code', 'trade_date'], 'items': []}}}
            with patch('modules.data_source.minute_history.pipeline.api_request', return_value=(wrapped, path)):
                groups, _ = training_features(job, '000001.SZ', '20250102')
                self.assertEqual(groups['margin_detail']['status'], 'no_matching_records')
                self.assertEqual(groups['margin_detail']['values'], {})
                wrapped['response']['data']['items'] = [['000001.SZ', '20250103']]
                with self.assertRaisesRegex(ValueError, 'security/date mismatch'):
                    training_features(job, '000001.SZ', '20250102')

    def test_daily_features_do_not_fetch_history_and_normalize_margin_units(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['features'].update({'training_daily_apis': ['margin_detail'],
                'training_event_apis': ['dividend'], 'event_date_fields': {'dividend': 'ann_date'},
                'max_rows_per_response': 2000})
            path = root / 'response.json.gz'
            path.write_text('mock response')
            tables = {'margin_detail': [
                {'ts_code':'000001.SZ','trade_date':'20250102','rzye':Decimal('123456789'), 'rqyl':20000}],
                'dividend': [
                {'ts_code':'000001.SZ','ann_date':'20240101','cash_div_tax':Decimal('.5')},
                {'ts_code':'000001.SZ','ann_date':'20260101','cash_div_tax':Decimal('.9')}]}
            def response(_job, api, params):
                rows = tables[api]; fields = list(rows[0])
                return {'response':{'data':{'fields':fields,'items':[[r.get(k) for k in fields] for r in rows]}}}, path
            with patch('modules.data_source.minute_history.pipeline.api_request', side_effect=response):
                groups, deps = training_features(job, '000001.SZ', '20250102')
            self.assertEqual(groups['margin_detail']['values']['rzye'], Decimal('1.2346'))
            self.assertEqual(groups['margin_detail']['values']['rqyl'], Decimal(2))
            self.assertNotIn('dividend', groups)
            self.assertEqual(len(deps), 1)
            self.assertNotIn('rows', groups['margin_detail'])

    def test_training_request_error_is_not_empty_event(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            job.c['features'].update({'training_daily_apis':['moneyflow'],
                'training_event_apis':[], 'event_date_fields':{}, 'max_rows_per_response':2000})
            with patch('modules.data_source.minute_history.pipeline.api_request', side_effect=RuntimeError('API returned error code 503')):
                groups, _ = training_features(job, '000001.SZ', '20250102')
            self.assertEqual(groups['moneyflow']['status'], 'request_failed')
            self.assertEqual(groups['moneyflow']['values'], {})

    def test_units_semantic_dedup_and_field_rounding(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            raw = [['09:31', *map(Decimal, ['11.73','11.77','11.39','11.43','181959700','2102923083.375'])]]
            metadata = {'daily': {'values': {'pre_close': Decimal('11.7'), 'close': Decimal('11.43')}},
                        'daily_basic': {'values': {'float_share': Decimal('1940560.125'),
                           'total_mv': Decimal('22180964.5003'), 'circ_mv': Decimal('22180620.8345'),
                           'pe_ttm': Decimal('7.123456'), 'turnover_rate': Decimal('.937665')}},
                        'historical_industry': {'l1_name': 'Bank', 'l2_name': 'Joint stock bank',
                                               'l3_name': 'Bank III', 'in_date': '20200101'}}
            rec = legacy_transform_record(job, '000001.SZ', '20250102', raw,
                    Decimal(1), Decimal(1), metadata, Decimal(1), Decimal('-1.207'))['000001']
            info, minute = rec['i'], rec['d'][0]
            self.assertEqual(info['total_mv'], Decimal('2218.0965'))
            self.assertEqual(info['circ_mv'], Decimal('2218.0621'))
            self.assertEqual(info['pe_ttm'], Decimal('7.1235'))
            self.assertEqual(info['turnover_pct'], Decimal('.9377'))
            self.assertEqual(info['daily_pct_chg'], Decimal('-2.5731'))
            self.assertEqual(info['amplitude_pct'], Decimal('3.6215'))
            self.assertEqual(minute[6], Decimal('210292.30833750'))
            self.assertEqual(info['daily_amount'], minute[6])
            self.assertEqual(info['daily_volume'], minute[5])
            self.assertEqual(minute[10].as_tuple().exponent, -4)
            self.assertEqual(info['industry_name'], 'Bank')
            self.assertEqual(info['sector_list'], ['SW2:Joint stock bank', 'SW3:Bank III'])
            for duplicate in ['xt_bk', 'daily_close', 'industry_level1', 'industry_level2', 'industry_level3']:
                self.assertNotIn(duplicate, info)
            self.assertEqual(info['schema_version'], 3)

    def test_pasted_legacy_units_and_minute_turnover(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            # Supplied legacy sample: 187 hands at 6.10 yuan = 114070 yuan.
            raw = [['09:30', *map(Decimal, ['6.1','6.1','6.1','6.1','18700','114070'])]]
            metadata = {'daily': {'values': {'pre_close': Decimal('6.1'), 'close': Decimal('6.1')}},
                        'daily_basic': {'values': {'float_share': Decimal('31125'), 'turnover_rate': Decimal('.9674')}},
                        'historical_name': {'name': '\u5b81\u6ce2\u8054\u5408', 'start_date': '20200101'}}
            rec = legacy_transform_record(job, '600051.SH', '20240527', raw,
                                          Decimal(1), Decimal(1), metadata, Decimal(1), Decimal(0))
            self.assertEqual(set(rec), {'600051'})
            stock = rec['600051']
            self.assertEqual(stock['code'], '600051.SH')
            self.assertEqual(stock['name'], '\u5b81\u6ce2\u8054\u5408')
            self.assertNotIn('xt_bk', stock['i'])
            row = stock['d'][0]
            self.assertEqual(row[:7], ['20240527093000', *map(Decimal,['6.1','6.1','6.1','6.1','187','11.407'])])
            self.assertEqual(row[10].quantize(Decimal('.0001')), Decimal('.0060'))
            self.assertEqual(stock['i']['turnover_pct'], Decimal('.9674'))
            self.assertIsNone(stock['i']['industry_name'])

    def test_prepare_latest_factors_and_ratio_without_company_actions(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['anchor_encoding'] = 'utf-8'
            job.paths.update({'anchor_file': root / 'snapshot.csv',
                              'latest_factor_file': root / 'latest.json',
                              'factor_dir': root / 'factors'})
            job.paths['factor_dir'].mkdir()
            job.paths['anchor_file'].write_text(
                'code,date,adj_factor\n000001.SZ,20261130,4\n', encoding='utf-8')
            for code, text in [('000001.SZ', '20250102,2\n20261130,4'),
                               ('000040.SZ', '20250102,3\n20250429,6')]:
                (job.paths['factor_dir'] / (code+'.csv')).write_text(
                    'code,date,adj_factor\n' + '\n'.join(
                        code+','+r for r in text.splitlines())+'\n', encoding='utf-8')
            result = prepare_factors(job)
            self.assertEqual(result['history_fallback_codes'], 1)
            self.assertEqual(job.anchors(), {'000001.SZ': Decimal(4), '000040.SZ': Decimal(6)})
            raw = [['09:31', *map(Decimal, ['10','11','9','10','100','1000'])]]
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       side_effect=AssertionError('company action request forbidden')):
                record, _ = legacy_record(job, '000040.SZ', '20250102', raw, Decimal(3), Decimal(6),
                              {'daily': {'values': {'pre_close': Decimal(10)}}})
            self.assertEqual(record['000040']['i']['bar_close'], Decimal(5))
            self.assertEqual(record['000040']['i']['adjustment_offset'], Decimal(0))
            self.assertEqual(record['000040']['i']['adjustment_basis'], 'daily_adj_divided_by_latest_adj')
            job.paths['latest_factor_file'].write_text('{}')
            with self.assertRaisesRegex(ValueError, 'hash changed'):
                job.anchors()

    def test_prepare_factors_rejects_snapshot_conflict(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['anchor_encoding'] = 'utf-8'
            job.paths.update({'anchor_file': root / 'snapshot.csv',
                              'latest_factor_file': root / 'latest.json',
                              'factor_dir': root / 'factors'})
            job.paths['factor_dir'].mkdir()
            job.paths['anchor_file'].write_text(
                'code,date,adj_factor\n000001.SZ,20261130,4\n', encoding='utf-8')
            (job.paths['factor_dir'] / '000001.SZ.csv').write_text(
                'code,date,adj_factor\n000001.SZ,20261130,5\n', encoding='utf-8')
            with self.assertRaisesRegex(ValueError, 'conflict'):
                prepare_factors(job)
            self.assertFalse(job.paths['latest_factor_file'].exists())

    def job(self, root):
        job = object.__new__(Job)
        import time
        job.started = time.monotonic()
        job.c = {'precision': 40, 'anchor_date': '20261130', 'source_encoding': 'utf-8-sig',
                 'execution': {'max_runtime_seconds': 30, 'max_rows_per_day': 600},
                 'features': {'offline': True}}
        job.paths = {'cache_dir': root / 'cache'}
        job.reports = root / 'reports'
        job.credentials = {}
        return job

    def test_decimal_serialization_preserves_raw_volume_tail(self):
        data = {'x': Decimal('15044.999999999998'), 'y': Decimal('1E-35')}
        self.assertEqual(json.loads(json_text(data), parse_float=Decimal), data)
        with self.assertRaises(ValueError):
            json_text(Decimal('NaN'))

    def test_price_only_transform_and_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            rows = [['09:31', Decimal('11.73'), Decimal('11.77'), Decimal('11.72'),
                     Decimal('11.76'), Decimal('15044.999999999998'), Decimal('123456.78')]]
            rec = legacy_transform_record(job, '000001.SZ', '20250102', rows, Decimal('3'), Decimal('7'),
                {'daily': {'values': {'pre_close': Decimal('11.7'), 'close': Decimal('11.43')}}},
                Decimal(1), Decimal('-1.207'))
            parsed = json.loads(json_text(rec), parse_float=Decimal)
            info = parsed['000001']['i']
            minute = parsed['000001']['d'][0]
            self.assertEqual(minute[5] * 100, rows[0][5])
            self.assertEqual(minute[6] * 10000, rows[0][6])
            self.assertEqual(set(parsed['000001']), {'i', 'd', 'code', 'name'})
            self.assertEqual(len(minute), 11)
            self.assertEqual(minute[:5], ['20250102093100', Decimal('10.523'),
                            Decimal('10.553'), Decimal('10.563'), Decimal('10.513')])
            with __import__('decimal').localcontext() as ctx:
                ctx.prec = 60
                self.assertEqual((minute[1] - info['adjustment_offset']) / info['adjustment_weight'], rows[0][1])

    def test_zero_volume_has_null_vwap(self):
        with tempfile.TemporaryDirectory() as directory:
            rows = [['09:31', *(Decimal(1) for _ in range(4)), Decimal(0), Decimal(0)]]
            rec = legacy_transform_record(self.job(Path(directory)), '000001.SZ', '20250102',
                                         rows, Decimal(1), Decimal(1),
                                         {'daily': {'values': {'pre_close': 1, 'close': 1}}},
                                         Decimal(1), Decimal(0))
            self.assertIsNone(rec['000001']['i']['vwap'])

    def test_bad_numeric_values_rejected(self):
        for text in ('NaN', 'Infinity', '-1'):
            with self.assertRaises(ValueError):
                number(text)
        with self.assertRaises(ValueError):
            number('0', positive=True)

    def test_source_order_envelope_and_year_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / '2025.zip'
            base = 'trade_time,open,high,low,close,vol,amount\n'
            scenarios = [
                '2025-01-02 09:31:00,1,1,1,1,2,2\n' * 2,
                '2025-01-02 09:31:00,1,0.5,1,1,2,2\n',
                '2024-01-02 09:31:00,1,1,1,1,2,2\n',
            ]
            for text in scenarios:
                with zipfile.ZipFile(path, 'w') as z:
                    z.writestr('2025/000001.SZ.csv', base + text)
                with zipfile.ZipFile(path) as z:
                    with self.assertRaises(ValueError):
                        list(read_days(self.job(root), z, z.infolist()[0], 2025))

    def test_duplicate_security_members_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'source.zip'
            with zipfile.ZipFile(path, 'w') as z:
                z.writestr('a/000001.SZ.csv', '')
                z.writestr('b/000001.SZ.csv', '')
            with zipfile.ZipFile(path) as z:
                with self.assertRaises(ValueError):
                    members(z)

    def test_offline_missing_cache_does_not_make_request(self):
        with tempfile.TemporaryDirectory() as directory, patch('urllib.request.urlopen') as network:
            with self.assertRaises(RuntimeError):
                api_request(self.job(Path(directory)), 'daily', {'trade_date': '20250102'})
            network.assert_not_called()

    def test_year_build_requires_manual_acceptance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.paths['output_root'] = root / 'output'
            job.c['end_year'] = 2025
            job.c['approval'] = {'sample_manually_accepted': False,
                                 'feature_coverage_accepted': False}
            with self.assertRaises(RuntimeError):
                build_year(job, 2025)
            self.assertFalse(job.paths['output_root'].exists())

    def test_sample_validation_and_tamper_detection(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.reports = root / 'reports'
            job.paths.update({'source_root': root, 'factor_dir': root / 'factors',
                              'anchor_file': root / 'anchor.csv', 'output_root': root / 'output'})
            job.paths['factor_dir'].mkdir()
            for target in [job.paths['anchor_file'], job.paths['factor_dir'] / '000001.SZ.csv']:
                target.write_text('code,date,adj_factor\n000001.SZ,' +
                                  ('20261130' if target == job.paths['anchor_file'] else '20250102') +
                                  ',1\n', encoding='utf-8')
            job.c.update({'end_year': 2025, 'anchor_encoding': 'utf-8',
                          'samples': [{'code': '000001.SZ', 'dates': ['20250102']}],
                          'raw_price_tolerance': '1e-24', 'ratio_tolerance': '1e-28',
                          'supplier_price_tolerance': '0', 'supplier_volume_tolerance': '0',
                          'supplier_amount_tolerance': '0'})
            job.c['execution']['min_free_bytes'] = 0
            daily = {'ts_code': '000001.SZ', 'trade_date': '20250102',
                     'open': 1, 'high': 1, 'low': 1, 'close': 1, 'pre_close': 1,
                     'vol': Decimal('0.02'), 'amount': Decimal('0.002')}
            dependency = root / 'daily.json'
            dependency.write_text('{}', encoding='utf-8')
            with zipfile.ZipFile(root / '2025.zip', 'w') as z:
                z.writestr('2025/000001.SZ.csv', 'trade_time,open,high,low,close,vol,amount\n2025-01-02 09:31:00,1,1,1,1,2,2\n')
            with patch('modules.data_source.minute_history.pipeline.daily_metadata',
                       return_value=({'daily': {'values': daily}},
                                     [{'path': str(dependency), 'sha256': sha(dependency)}])):
                result = sample(job, 2025)
            self.assertEqual(result['security_days'], 1)
            wrapped = {'response': {'data': {'fields': list(daily), 'items': [list(daily.values())]}}}
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       return_value=(wrapped, dependency)):
                self.assertEqual(validate_sample(job, 2025)['status'], 'automatic_sample_pass')
            data = job.paths['output_root'] / '2025-sample/hs_quant_base_20250102.json'
            data.write_text(data.read_text(encoding='utf-8') + ' ', encoding='utf-8')
            with self.assertRaises(ValueError):
                validate_sample(job, 2025)

    def test_missing_sample_factor_cleans_staging_without_publishing(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.reports = root / 'reports'
            job.paths.update({'source_root': root, 'factor_dir': root / 'factors',
                              'anchor_file': root / 'anchor.csv', 'output_root': root / 'output'})
            job.paths['factor_dir'].mkdir()
            job.paths['anchor_file'].write_text('code,date,adj_factor\n000001.SZ,20261130,1\n', encoding='utf-8')
            (job.paths['factor_dir'] / '000001.SZ.csv').write_text('code,date,adj_factor\n', encoding='utf-8')
            job.c.update({'end_year': 2025, 'anchor_encoding': 'utf-8',
                          'samples': [{'code': '000001.SZ', 'dates': ['20250102']}]})
            job.c['execution']['min_free_bytes'] = 0
            with zipfile.ZipFile(root / '2025.zip', 'w') as z:
                z.writestr('2025/000001.SZ.csv', 'trade_time,open,high,low,close,vol,amount\n2025-01-02 09:31:00,1,1,1,1,2,2\n')
            with self.assertRaises(ValueError):
                sample(job, 2025)
            self.assertFalse((root / 'output/2025-sample').exists())
            self.assertEqual(list((root / 'output').glob('*.staging-*')), [])
