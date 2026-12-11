import csv
import gzip
import hashlib
import io
import json
import os
import tempfile
import threading
import time
import unittest
import zipfile
from decimal import Decimal, localcontext
from pathlib import Path
from unittest.mock import patch

from modules.data_source.minute_history.pipeline import (
    ApiUnavailable, Job, api_request, api_rows, json_text, legacy_transform_record, members, inventory, number, read_days, save,
    sample, validate_sample, build_year, sha, prepare_factors, legacy_record, training_features,
    AnnualMetadata, validate_year, verify_annual_day, local_basic_metadata, daily_metadata,
    repair_missing_factor, dated_reference_metadata,
    float32_half_ulp, float32_amount_rounding_bound, volume_quantization_matches,
    restore_build_checkpoint, build_resume_signature,
    repair_year_local_metadata,
    prefetch_basic_metadata,
    baostock_reference_metadata,
    metadata_exception_for,
    metadata_complete_for_record,
    source_price_quality, repair_price_record, POST_CLOSE_FIELDS,
)
from modules.data_source.minute_history.factor_preflight import source_dates
from modules.data_source.minute_history.factor_preflight import prepare_year_factors


class MinuteHistoryTests(unittest.TestCase):
    def test_baostock_metadata_snapshot_is_point_in_time_and_cached(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            snapshot = root/'2014'/'metadata_20141231.jsonl'
            snapshot.parent.mkdir(parents=True)
            snapshot.write_text(json.dumps({
                'asof_date': '2014-12-31', 'source_update_date': '2014-12-29',
                'code': '002502', 'name': '骅威股份', 'industry': 'R87影视制作',
                'industry_classification': '证监会行业分类',
                'source': 'baostock.query_stock_industry'}, ensure_ascii=False)+'\n',
                encoding='utf-8')
            job = self.job(root)
            job.c['features']['historical_metadata_root'] = str(root)
            name, industry, evidence = baostock_reference_metadata(job, '002502.SZ', '20141231')
            self.assertEqual(name['name'], '骅威股份')
            self.assertEqual(name['source_update_date'], '2014-12-29')
            self.assertEqual(industry['industry_name'], 'R87影视制作')
            self.assertEqual(industry['sector_list_scope'],
                             'single_point_in_time_industry_classification')
            self.assertEqual(evidence[0]['sha256'], sha(snapshot))
            self.assertIsNone(baostock_reference_metadata(job, '002502.SZ', '20141230')[0])

    def test_baostock_metadata_rejects_future_source_update_date(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            snapshot = root/'2014'/'metadata_20141231.jsonl'
            snapshot.parent.mkdir(parents=True)
            snapshot.write_text(json.dumps({
                'asof_date': '2014-12-31', 'source_update_date': '2015-01-02',
                'code': '002502', 'name': '骅威股份', 'industry': 'R87影视制作'},
                ensure_ascii=False)+'\n', encoding='utf-8')
            job = self.job(root)
            job.c['features']['historical_metadata_root'] = str(root)
            with self.assertRaisesRegex(ValueError, 'source date is in the future'):
                baostock_reference_metadata(job, '002502.SZ', '20141231')

    def test_dated_metadata_uses_exact_date_baostock_fallback(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            metadata_root = root/'baostock'
            snapshot = metadata_root/'2014'/'metadata_20141231.jsonl'
            snapshot.parent.mkdir(parents=True)
            snapshot.write_text(json.dumps({
                'asof_date': '2014-12-31', 'source_update_date': '2014-12-29',
                'code': '002502', 'name': '骅威股份', 'industry': 'R87影视制作',
                'industry_classification': '证监会行业分类',
                'source': 'baostock.query_stock_industry'}, ensure_ascii=False)+'\n',
                encoding='utf-8')
            job = self.job(root)
            job.c['features']['offline'] = False
            job.c['features']['historical_metadata_root'] = str(metadata_root)
            provider = type('Provider', (), {'year': 2014, 'dependencies': {},
                'cache_job': type('CacheJob', (), {'c': {'features': {'offline': True}}})()})()

            def empty_response(_job, api, params, fields=''):
                columns = {
                    'namechange': ['ts_code', 'name', 'start_date', 'end_date'],
                    'index_member_all': ['ts_code', 'name', 'in_date', 'out_date', 'l1_name', 'l2_name', 'l3_name'],
                    'bak_basic': ['trade_date', 'ts_code', 'name', 'industry'],
                }[api]
                path = root/'cache'/api/(str(len(list((root/'cache').rglob('*'))) if (root/'cache').exists() else 0)+'.json.gz')
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b'fixture')
                return {'response': {'data': {'fields': columns, 'items': []}}}, path

            with patch('modules.data_source.minute_history.pipeline.api_request',
                       side_effect=empty_response):
                name, industry, evidence = dated_reference_metadata(
                    job, provider, '002502.SZ', '20141231', {})
            self.assertEqual(name['name'], '骅威股份')
            self.assertEqual(industry['industry_name'], 'R87影视制作')
            self.assertIn(str(snapshot), {item['path'] for item in evidence})
            self.assertIn(str(snapshot), provider.dependencies)

    def test_basic_metadata_prefetch_uses_archive_codes_and_resumes_completed_records(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c.update({'start_year': 2025, 'end_year': 2025})
            job.c['annual'] = {'cache_only_apis': [], 'market_daily_apis': []}
            job.c['features'].update({'sample_daily_apis': [], 'training_daily_apis': []})
            job.paths.update({'source_root': root, 'annual_cache_dir': root/'cache'})
            job.reports = root/'reports'
            cache_path = root/'trade_cal.json.gz'
            cache_path.write_bytes(b'fixture')
            with zipfile.ZipFile(root/'2025.zip', 'w') as archive:
                archive.writestr('2025/000001.SZ.csv', 'header\n')
                archive.writestr('2025/600000.SH.csv', 'header\n')
            calendar = {'response': {'data': {'fields': ['cal_date', 'is_open'],
                'items': [['20251230', '1'], ['20251231', '0']]}}}
            def resolve(_job, _provider, code, _date, _reference):
                if code == '000001.SZ':
                    return ({'name': 'One'}, {'industry_name': 'Finance',
                        'sector_list': ['SW1:Finance'], 'source': 'fixture'}, [])
                return {'name': 'Two'}, None, []
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       return_value=(calendar, cache_path)) as request, \
                 patch('modules.data_source.minute_history.pipeline.dated_reference_metadata',
                       side_effect=resolve) as resolve_mock:
                first = prefetch_basic_metadata(job, 2025, 2025)
            self.assertEqual(first['status'], 'partial')
            self.assertEqual(first['years'][0].get('trade_date'), '20251230', first)
            self.assertEqual(first['years'][0]['securities_complete'], 1)
            self.assertEqual(request.call_count, 1)
            records = root/'reports/basic_metadata_prefetch/2025/records.jsonl'
            self.assertEqual(len(records.read_text(encoding='utf-8').splitlines()), 2)
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       return_value=(calendar, cache_path)), \
                 patch('modules.data_source.minute_history.pipeline.dated_reference_metadata',
                       return_value=({'name': 'Two'}, {'industry_name': 'Finance',
                           'sector_list': ['SW1:Finance'], 'source': 'fixture'}, [])) as retry:
                second = prefetch_basic_metadata(job, 2025, 2025)
            self.assertEqual(second['status'], 'complete')
            self.assertEqual(retry.call_count, 1)
            self.assertEqual(len(records.read_text(encoding='utf-8').splitlines()), 3)

    def test_save_retries_transient_windows_replace_permission_error(self):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory)/'state.json'
            replace = os.replace
            attempts = {'count': 0}

            def replace_with_transient_lock(source, destination):
                attempts['count'] += 1
                if attempts['count'] < 3:
                    raise PermissionError('temporary file lock')
                replace(source, destination)

            with patch('modules.data_source.minute_history.pipeline.os.replace',
                       side_effect=replace_with_transient_lock) as mocked, \
                 patch('modules.data_source.minute_history.pipeline.time.sleep') as sleep:
                save(target, {'status':'complete'})
            self.assertEqual(mocked.call_count, 3)
            self.assertEqual(sleep.call_count, 2)
            self.assertEqual(json.loads(target.read_text(encoding='utf-8')), {'status':'complete'})

    def test_tushare_proxy_upstream_exhaustion_is_retryable_provider_unavailability(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            job=self.job(root)
            job.c['features'].update({'offline':False,'max_attempts':2,'interval_seconds':0,
                'backoff_seconds':0,'provider_cooldown_seconds':120,
                'timeout_seconds':1,'max_response_bytes':1024})
            job.paths['cache_dir']=root/'cache'
            job.credentials={'tushare_token':'proxy-card','tushare_url':'http://proxy.invalid/sdk'}
            payload=json.dumps({'code':503,'msg':'[upstream_pool_exhausted]'}).encode('utf-8')
            class Response:
                headers={}
                def __enter__(self): return self
                def __exit__(self,*args): return None
                def read(self,_size): return payload
            with patch('modules.data_source.minute_history.pipeline.time.sleep'), \
                 patch('modules.data_source.minute_history.pipeline.urllib.request.urlopen', return_value=Response()) as request:
                with self.assertRaisesRegex(ApiUnavailable,'transient error code 503'):
                    api_request(job,'stock_basic',{'ts_code':'300114.SZ'})
                with self.assertRaisesRegex(ApiUnavailable,'circuit open code 503'):
                    api_request(job,'stock_basic',{'ts_code':'300114.SZ'})
            self.assertEqual(request.call_count,2)

    def test_dated_metadata_proxy_failure_is_recorded_without_fake_empty_success(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            job=self.job(root)
            job.c['features']['offline']=False
            provider=type('Provider',(),{'year':2024,'dependencies':{},
                'cache_job':type('CacheJob',(),{'c':{'features':{'offline':True}}})()})()
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       side_effect=ApiUnavailable('API returned transient error code 503')):
                name,industry,evidence=dated_reference_metadata(job,provider,'300114.SZ','20240102',{})
            self.assertIsNone(name)
            self.assertIsNone(industry)
            self.assertEqual(evidence,[])
            self.assertEqual(job.historical_reference_failures[('300114.SZ','stock_basic')],
                             'provider_unavailable_503')
            failures=(job.reports/'2024'/'historical_metadata_failures.jsonl').read_text(encoding='utf-8')
            self.assertIn('provider_unavailable_503',failures)

    def test_factor_preflight_streams_actual_sorted_dates_from_zip(self):
        with tempfile.TemporaryDirectory() as directory:
            archive_path = Path(directory)/'2024.zip'
            member_name = '2024/000001.SZ.csv'
            with zipfile.ZipFile(archive_path, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
                archive.writestr(member_name,
                    'trade_time,open,high,low,close,vol,amount\n'
                    '2024-01-02 09:30:00,1,1,1,1,100,100\n'
                    '2024-01-02 09:31:00,1,1,1,1,100,100\n'
                    '2024-01-03 09:30:00,1,1,1,1,100,100\n')
            with zipfile.ZipFile(archive_path) as archive:
                member = archive.getinfo(member_name)
                job = type('JobStub', (), {'c':{'source_encoding':'utf-8'},
                    'check':lambda self:None})()
                self.assertEqual(source_dates(job, archive, member, 2024), ['20240102','20240103'])

    def test_factor_preflight_ignores_full_day_zero_activity_placeholders(self):
        with tempfile.TemporaryDirectory() as directory:
            archive_path = Path(directory)/'2018.zip'
            member_name = '2018/000511.SZ.csv'
            with zipfile.ZipFile(archive_path, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
                archive.writestr(member_name,
                    'trade_time,open,high,low,close,vol,amount\n'
                    '2018-01-02 09:31:00,5.27,5.27,5.27,5.27,0.0,0.0\n'
                    '2018-01-02 09:32:00,5.27,5.27,5.27,5.27,0.0,0.0\n'
                    '2018-01-03 09:31:00,5.27,5.27,5.27,5.27,100,500\n')
            with zipfile.ZipFile(archive_path) as archive:
                job = type('JobStub', (), {'c':{'source_encoding':'utf-8'},
                    'check':lambda self:None})()
                self.assertEqual(source_dates(job, archive, archive.getinfo(member_name), 2018),
                                 ['20180103'])

    def test_factor_preflight_rejects_wrong_source_year(self):
        with tempfile.TemporaryDirectory() as directory:
            archive_path = Path(directory)/'2024.zip'
            member_name = '2024/000001.SZ.csv'
            with zipfile.ZipFile(archive_path, 'w') as archive:
                archive.writestr(member_name,
                    'trade_time,open,high,low,close,vol,amount\n'
                    '2023-12-29 09:30:00,1,1,1,1,100,100\n')
            with zipfile.ZipFile(archive_path) as archive:
                job = type('JobStub', (), {'c':{'source_encoding':'utf-8'},
                    'check':lambda self:None})()
                with self.assertRaisesRegex(ValueError, 'date/year mismatch'):
                    source_dates(job, archive, archive.getinfo(member_name), 2024)

    def test_factor_preflight_repairs_all_missing_codes_by_shared_trade_date(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reports = root/'reports'
            report_dir = reports/'2024'
            report_dir.mkdir(parents=True)
            factors = root/'factors'
            factors.mkdir()
            output_root = root/'quant_data'
            source = root/'2024.zip'
            with zipfile.ZipFile(source, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
                for code in ('000001.SZ','000002.SZ'):
                    (factors/(code+'.csv')).write_text('code,date,adj_factor\n', encoding='utf-8')
                    archive.writestr('2024/'+code+'.csv',
                        'trade_time,open,high,low,close,vol,amount\n'
                        '2024-01-02 09:30:00,1,1,1,1,100,100\n')
            class JobStub:
                def years(self): return [2024]
                def archive(self, year): return source
                def factor_series(self, code): return self.factor_map[code]
                def check(self): return None
            job=JobStub()
            job.c={'source_encoding':'utf-8'}
            job.reports=reports
            job.paths={'output_root':output_root,'factor_dir':factors}
            job.factor_map={'000001.SZ':{},'000002.SZ':{}}
            with patch('modules.data_source.minute_history.factor_preflight.repair_missing_factor',
                       side_effect=lambda current, year, code, date: current.factor_map[code].update({date:Decimal('1')})) as repair:
                result=prepare_year_factors(job,2024)
            self.assertEqual(result['status'],'factor_coverage_repaired')
            self.assertEqual(result['missing_pairs'],2)
            self.assertEqual(result['api_dates_requested'],1)
            self.assertEqual(repair.call_count,2)

    def test_resume_signature_is_stable_for_parallel_dependency_order(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            reports = root/'reports'
            sample_dir = reports/'2025-sample'
            sample_dir.mkdir(parents=True)
            source = root/'2025.zip'
            latest = root/'latest_adj_factor.json'
            source.write_bytes(b'source')
            latest.write_text('{"000001.SZ":1}', encoding='utf-8')
            (sample_dir/'acceptance.json').write_text('{}', encoding='utf-8')
            job = type('JobStub', (), {})()
            job.c = {'end_year':2025}
            job.paths = {'latest_factor_file':latest}
            job.reports = reports
            job.archive = lambda year: source
            dependencies = [
                {'path':'cache/daily/a.json.gz','sha256':'a'},
                {'path':'cache/daily_basic/b.json.gz','sha256':'b'}]
            supplemental = {'daily_basic:20250102:a':'available',
                            'daily_basic:20250103:b':'available'}
            first = {'dates':['20250102','20250103'], 'dependencies':dependencies,
                     'market_daily_supplemental_status':supplemental}
            second = {'dates':['20250102','20250103'], 'dependencies':list(reversed(dependencies)),
                      'market_daily_supplemental_status':dict(reversed(list(supplemental.items())))}
            self.assertEqual(build_resume_signature(job, 2025, first, {}),
                             build_resume_signature(job, 2025, second, {}))

    def test_resume_signature_ignores_repaired_adj_factor_cache_dependencies(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sample_dir = root/'reports'/'2025-sample'
            sample_dir.mkdir(parents=True)
            source = root/'2025.zip'
            latest = root/'latest_adj_factor.json'
            source.write_bytes(b'source')
            latest.write_text('{"000001.SZ":1}', encoding='utf-8')
            (sample_dir/'acceptance.json').write_text('{}', encoding='utf-8')
            job = type('JobStub', (), {})()
            job.c = {'end_year':2025}
            job.paths = {'latest_factor_file':latest}
            job.reports = root/'reports'
            job.archive = lambda year: source
            base = {'dates':['20250102'], 'market_daily_supplemental_status':{},
                    'dependencies':[{'path':str(root/'cache'/'daily'/'daily.json.gz'), 'sha256':'daily'}]}
            repaired = {'dates':['20250102'], 'market_daily_supplemental_status':{},
                        'dependencies':base['dependencies'] + [
                            {'path':str(root/'cache'/'adj_factor'/'factor.json.gz'), 'sha256':'before'}]}
            updated = {'dates':['20250102'], 'market_daily_supplemental_status':{},
                       'dependencies':base['dependencies'] + [
                           {'path':str(root/'cache'/'adj_factor'/'factor.json.gz'), 'sha256':'after'}]}
            self.assertEqual(build_resume_signature(job, 2025, repaired, {}),
                             build_resume_signature(job, 2025, updated, {}))
            changed_daily = dict(updated, dependencies=[
                {'path':str(root/'cache'/'daily'/'daily.json.gz'), 'sha256':'changed'}])
            self.assertNotEqual(build_resume_signature(job, 2025, repaired, {}),
                                build_resume_signature(job, 2025, changed_daily, {}))

    def test_resume_signature_migration_validates_committed_factor_hashes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stage = root/'.2025.staging'
            reports = root/'reports'/'2025'
            factors = root/'factors'
            stage.mkdir()
            reports.mkdir(parents=True)
            factors.mkdir()
            factor = factors/'000001.SZ.csv'
            factor.write_bytes(b'factor')
            output = stage/'hs_quant_base_20250102.json'
            output.write_bytes(b'committed\n')
            report = reports/'supplier_differences.csv'
            report.write_bytes(b'header\n')
            gaps = reports/'tushare_metadata_gaps.csv'
            gaps.write_bytes(b'header\n')
            checkpoint_path = reports/'build-checkpoint.json'
            old_signature, new_signature = 'old', 'new'
            save(checkpoint_path, {'schema_version':1, 'signature':old_signature,
                'completed_codes':['000001.SZ'], 'factor_hashes':{'000001.SZ':sha(factor)},
                'output_offsets':{output.name:len(b'committed\n')},
                'report_offsets':{'supplier_differences.csv':len(b'header\n'),
                                  'tushare_metadata_gaps.csv':len(b'header\n')}})
            save(reports/'build-resume-signature-migration.json', {
                'prior_signature':old_signature, 'current_signature':new_signature,
                'core_signature':'stable-core',
                'completed_securities':1, 'last_completed_code':'000001.SZ',
                'reason':'point_in_time_exact_source_numeric_exception_outside_committed_prefix'})
            factor.write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'committed security factor changed'):
                restore_build_checkpoint(stage, checkpoint_path, new_signature,
                    [('000001.SZ',None),('000002.SZ',None)], reports, factors, 'stable-core')
            factor.write_bytes(b'factor')
            with self.assertRaisesRegex(ValueError, 'annual checkpoint inputs changed'):
                restore_build_checkpoint(stage, checkpoint_path, new_signature,
                    [('000001.SZ',None),('000002.SZ',None)], reports, factors, 'changed-core')
            restored = restore_build_checkpoint(stage, checkpoint_path, new_signature,
                [('000001.SZ',None),('000002.SZ',None)], reports, factors, 'stable-core')
            self.assertEqual(restored['signature'], new_signature)

    def test_resume_checkpoint_truncates_only_uncommitted_tails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stage = root/'.2025.staging'
            reports = root/'reports'/'2025'
            stage.mkdir(parents=True)
            reports.mkdir(parents=True)
            output = stage/'hs_quant_base_20250102.json'
            output.write_bytes(b'committed\npartial\n')
            report = reports/'supplier_differences.csv'
            report.write_bytes(b'header\ncommitted\npartial\n')
            gaps = reports/'tushare_metadata_gaps.csv'
            gaps.write_bytes(b'header\ncommitted\n')
            checkpoint_path = reports/'build-checkpoint.json'
            save(checkpoint_path, {'schema_version':1,'signature':'stable',
                'completed_codes':['000001.SZ'],
                'output_offsets':{output.name:len(b'committed\n')},
                'report_offsets':{'supplier_differences.csv':len(b'header\ncommitted\n'),
                                  'tushare_metadata_gaps.csv':len(b'header\ncommitted\n')}})

            restored = restore_build_checkpoint(stage, checkpoint_path, 'stable',
                [('000001.SZ',None),('000002.SZ',None)], reports)

            self.assertEqual(restored['completed_codes'], ['000001.SZ'])
            self.assertEqual(output.read_bytes(), b'committed\n')
            self.assertEqual(report.read_bytes(), b'header\ncommitted\n')
            self.assertEqual(gaps.read_bytes(), b'header\ncommitted\n')

    def test_adjusted_price_half_tick_uses_full_precision_before_rounding(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            job.c['precision'] = 80
            job.c['output_precision'] = {'price': 4, 'adjustment': 16, 'percent': 4,
                'volume': 18, 'amount_wan': 8, 'valuation': 4, 'market_value': 4,
                'share_capital': 4}
            factor = Decimal('1.0084')
            anchor = Decimal('1.008')
            source = [['09:49', Decimal('53.55'), Decimal('53.55'),
                       Decimal('53.55'), Decimal('53.55'), Decimal(100), Decimal(5355)]]
            with localcontext() as context:
                context.prec = job.c['precision']
                weight = factor / anchor
            record = legacy_transform_record(job, '003009.SZ', '20251031', source,
                factor, anchor, {'daily': {'values': {}, 'source': 'unavailable'}}, weight, Decimal(0))
            self.assertEqual(record['003009']['d'][0][4], Decimal('53.5713'))

    def test_market_daily_request_window_respects_configured_concurrency(self):
        provider = object.__new__(AnnualMetadata)
        provider.settings = {'market_daily_workers': 2}
        provider.job = type('JobStub', (), {'check': lambda self: None})()
        provider.cache_job = object()
        lock = threading.Lock()
        active = [0]
        maximum = [0]

        def fake_request(_job, _api, _params, _fields):
            with lock:
                active[0] += 1
                maximum[0] = max(maximum[0], active[0])
            time.sleep(0.02)
            with lock:
                active[0] -= 1
            return {'response': {'data': {'fields': [], 'items': []}}}, Path('unused')

        requests = [('daily', '202501{:02d}'.format(day), '') for day in range(1, 7)]
        with patch('modules.data_source.minute_history.pipeline.api_request', side_effect=fake_request):
            results = list(provider.parallel_market_requests(requests))

        self.assertEqual(len(results), len(requests))
        self.assertGreater(maximum[0], 1)
        self.assertLessEqual(maximum[0], 2)

    def test_float32_source_quantization_bound_requires_exact_float32_grid_value(self):
        self.assertIsNotNone(float32_half_ulp(Decimal('1.5')))
        self.assertIsNone(float32_half_ulp(Decimal('1.1')))

    def test_daily_provider_differences_must_fit_observed_source_quantization(self):
        minute_rows = [{'vol': '100', 'amount': '1000000'},
                       {'vol': '200', 'amount': '2000000'}]
        self.assertTrue(volume_quantization_matches(minute_rows, Decimal('300'), Decimal('299')))
        self.assertFalse(volume_quantization_matches(minute_rows, Decimal('300'), Decimal('249')))
        bound = float32_amount_rounding_bound(minute_rows, Decimal('3000'))
        self.assertIsNotNone(bound)
        self.assertGreaterEqual(bound, Decimal('.5'))
        self.assertIsNone(float32_amount_rounding_bound(
            [{'amount': '1.1'}], Decimal('0.003')))

    def test_market_daily_fetches_documented_trade_date_batch_and_indexes_by_code(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            provider = object.__new__(AnnualMetadata)
            provider.job = job
            provider.year = 2025
            provider.settings = {'market_daily_apis': ['daily_basic'],
                'fields': {'daily_basic': 'ts_code,trade_date,volume_ratio'},
                'response_limits': {'daily_basic': 10}, 'max_total_rows': 10, 'max_memory_bytes': 10**12}
            provider.cache_job = type('CacheJob', (), {'c': {'features': {'offline': False}},
                'paths': {'cache_dir': root/'cache'}})()
            provider.dates = ['20250102']
            provider.daily_apis = ['daily', 'daily_basic']
            provider.market_daily = {'daily_basic': {}}
            provider.market_daily_paths = {}
            provider.dependencies = {}
            provider.failure_statuses = {}
            provider.completed = provider.row_count = 0
            provider.market_daily_ready = False
            job.reports = root/'reports'
            job.check = lambda: None
            calls = []

            def fake_request(_job, api, params, fields):
                calls.append((api, params, fields))
                path = root/'cache'/api/('batch-{}.json.gz'.format(len(calls)))
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(b'cached response')
                return {'response': {'data': {'fields': ['ts_code', 'trade_date', 'volume_ratio'],
                    'items': [['000001.SZ', '20250102', '1.2'], ['000002.SZ', '20250102', '0.8'],
                              ['600000.SH', '20250102', '1.1']]}}}, path

            with patch('modules.data_source.minute_history.pipeline.api_request', side_effect=fake_request), \
                 patch('modules.data_source.minute_history.pipeline.working_set_bytes', return_value=1):
                provider.fetch_market_daily()

            self.assertEqual([call[1] for call in calls], [{'trade_date': '20250102'}])
            self.assertEqual(provider.market_daily['daily_basic']['20250102']['000001.SZ']['volume_ratio'], '1.2')
            self.assertEqual(provider.market_daily['daily_basic']['20250102']['600000.SH']['volume_ratio'], '1.1')
            self.assertTrue(provider.market_daily_ready)

    def test_market_daily_exact_response_limit_is_rejected_as_unverified(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            provider = object.__new__(AnnualMetadata)
            provider.job = job
            provider.year = 2025
            provider.settings = {'market_daily_apis': ['daily_basic'], 'fields': {},
                'max_total_rows': 10, 'max_memory_bytes': 10**12,
                'response_limits': {'daily_basic': 2}}
            provider.cache_job = type('CacheJob', (), {'c': {'features': {'offline': False}},
                'paths': {'cache_dir': root/'cache'}})()
            provider.dates = ['20250102']
            provider.daily_apis = ['daily_basic']
            provider.market_daily = {'daily_basic': {}}
            provider.market_daily_paths = {}
            provider.dependencies = {}
            provider.failure_statuses = {}
            provider.completed = provider.row_count = 0
            provider.market_daily_ready = False
            job.reports = root/'reports'
            job.check = lambda: None
            response_path = root/'cache.json.gz'
            response_path.write_bytes(b'cached')
            rows = [['000001.SZ', '20250102'], ['000002.SZ', '20250102']]
            wrapped = {'response': {'data': {'fields': ['ts_code', 'trade_date'], 'items': rows}}}
            with patch('modules.data_source.minute_history.pipeline.api_request', return_value=(wrapped, response_path)):
                provider.fetch_market_daily()
            self.assertFalse(provider.market_daily['daily_basic']['20250102'])
            failure = root/'reports'/'2025'/'metadata_failures'/'daily_basic.20250102.json'
            self.assertEqual(json.loads(failure.read_text())['status'],
                             'possible_truncation_at_documented_response_limit')

    def test_market_daily_supplemental_requests_update_progress(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            provider = object.__new__(AnnualMetadata)
            provider.job = job
            provider.year = 2025
            provider.dates = ['20250102']
            provider.market_daily_ready = True
            provider.market_daily = {'daily_basic': {'20250102': {
                '000001.SZ': {'ts_code': '000001.SZ', 'trade_date': '20250102'}}}}
            provider.market_daily_supplemental_status = {}
            provider.dependencies = {}
            provider.failure_statuses = {}
            provider.completed = 1
            provider.row_count = 1
            provider.settings = {'response_limits': {'daily_basic': 10}}
            provider.cache_job = object()
            job.reports = root/'reports'
            job.check = lambda: None
            cache_path = root/'cache'/'daily_basic.json.gz'
            cache_path.parent.mkdir(parents=True)
            cache_path.write_bytes(b'cached response')
            wrapped = {'response': {'data': {
                'fields': ['ts_code', 'trade_date', 'total_mv'],
                'items': [['000001.SZ', '20250102', '1000000']]}}}
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       return_value=(wrapped, cache_path)), \
                 patch('modules.data_source.minute_history.pipeline.working_set_bytes', return_value=100):
                provider.supplement_market_daily_fields(
                    'daily_basic', 'ts_code,trade_date,total_mv')
            progress = json.loads((job.reports/'2025/metadata_progress.json').read_text())
            self.assertEqual(progress['phase'], 'fetching_market_daily_supplemental')
            self.assertEqual(progress['supplemental_completed'], 1)
            self.assertEqual(progress['status'], 'available')
            self.assertEqual(provider.market_daily['daily_basic']['20250102']['000001.SZ']['total_mv'], '1000000')

    def test_skip_enrichment_keeps_batched_tushare_daily_metrics(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['annual'] = {'skip_tushare_enrichment': True}
            job.c['features'] = {'sample_daily_apis': ['daily', 'daily_basic'], 'training_daily_apis': []}
            provider = object.__new__(AnnualMetadata)
            provider.market_daily_ready = True
            provider.market_daily = {
                'daily': {'20250102': {'000001.SZ': {'ts_code': '000001.SZ', 'trade_date': '20250102',
                    'pre_close': Decimal('10')}}},
                'daily_basic': {'20250102': {'000001.SZ': {'ts_code': '000001.SZ', 'trade_date': '20250102',
                    'volume_ratio': Decimal('1.23'), 'turnover_rate': Decimal('0.45')}}}}
            provider.market_daily_paths = {}
            for api in ('daily', 'daily_basic'):
                path = root/'cache'/api/'response.json.gz'
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(api.encode())
                provider.market_daily_paths[(api, '20250102')] = path
            job.annual_metadata = provider
            job.local_basic_metadata = {'000001.SZ': {'name':'Bank', 'industry_name':'Banking',
                'sector_list':['Banking', 'Commercial banks']}}

            metadata, evidence = daily_metadata(job, '000001.SZ', '20250102')

            self.assertEqual(metadata['daily_basic']['values']['volume_ratio'], Decimal('1.23'))
            self.assertEqual(metadata['daily_basic']['values']['turnover_rate'], Decimal('0.45'))
            self.assertEqual(metadata['daily']['values']['pre_close'], Decimal('10'))
            self.assertEqual(metadata['historical_name_status'], 'local_reference')
            self.assertEqual(len(evidence), 2)

    def test_missing_basic_metadata_uses_cached_exact_history_responses(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['features']['offline'] = False
            provider = type('Provider', (), {'dependencies': {}, 'cache_job': type('CacheJob', (), {
                'c': {'features': {'offline': True}}})()})()
            paths = {api: root/(api+'.json.gz') for api in ('namechange','index_y','index_n')}
            for path in paths.values(): path.write_bytes(path.name.encode())
            responses = {
                ('namechange','all'): {'response': {'data': {'fields':['ts_code','name','start_date','end_date'],
                    'items':[['000001.SZ','Bank','20200101','']]}}},
                ('index_member_all','Y'): {'response': {'data': {'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'],
                    'items':[['000001.SZ','20250103','','Finance','Banking','Commercial banks']]}}},
                ('index_member_all','N'): {'response': {'data': {'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'],
                    'items':[['000001.SZ','20200101','20250102','Finance','Banking','Commercial banks']]}}}}
            def request(_job, api, params, _fields='', **_kwargs):
                key = (api, params.get('is_new','all'))
                return responses[key], paths['namechange' if api == 'namechange' else ('index_y' if key[1] == 'Y' else 'index_n')]
            with patch('modules.data_source.minute_history.pipeline.api_request', side_effect=request) as mocked:
                name, industry, evidence = dated_reference_metadata(job, provider, '000001.SZ', '20250102', {})
                dated_reference_metadata(job, provider, '000001.SZ', '20250103', {})
            self.assertEqual(name['name'], 'Bank')
            self.assertEqual(industry['l1_name'], 'Finance')
            self.assertEqual(mocked.call_count, 3)
            self.assertEqual(len(provider.dependencies), 3)
            self.assertEqual(len(evidence), 3)

    def test_industry_name_fallback_carries_membership_effective_date(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            job=self.job(root)
            job.c['features']['offline']=False
            provider=type('Provider',(),{'year':2024,'dependencies':{},
                'cache_job':type('CacheJob',(),{'c':{'features':{'offline':True}}})()})()
            paths={api:root/(api+'.json.gz') for api in ('name','industry_y','industry_n')}
            for path in paths.values(): path.write_bytes(b'fixture')
            responses={
                ('namechange','all'):{'response':{'data':{'fields':['ts_code','name','start_date','end_date'],'items':[]}}},
                ('index_member_all','Y'):{'response':{'data':{'fields':['ts_code','name','in_date','out_date','l1_name','l2_name','l3_name'],
                    'items':[['000001.SZ','Example Bank','20100101','','Finance','Banking','Commercial banks']]}}},
                ('index_member_all','N'):{'response':{'data':{'fields':['ts_code','name','in_date','out_date','l1_name','l2_name','l3_name'],'items':[]}}}}
            def request(_job,api,params,_fields=''):
                key=(api,params.get('is_new','all'))
                path=paths['name' if api=='namechange' else ('industry_y' if key[1]=='Y' else 'industry_n')]
                return responses[key],path
            with patch('modules.data_source.minute_history.pipeline.api_request',side_effect=request):
                name,industry,_=dated_reference_metadata(job,provider,'000001.SZ','20240102',{})
            self.assertEqual(name['name'],'Example Bank')
            self.assertEqual(name['start_date'],'20100101')
            self.assertEqual(industry['l1_name'],'Finance')

    def test_stock_basic_fills_name_when_namechange_has_no_events(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['features']['offline'] = False
            provider = type('Provider', (), {'dependencies': {}, 'cache_job': type('CacheJob', (), {
                'c': {'features': {'offline': True}}})()})()
            name_path, backup_path, basic_path = (root/'name.json.gz', root/'backup.json.gz',
                                                   root/'basic.json.gz')
            name_path.write_bytes(b'name response')
            backup_path.write_bytes(b'backup response')
            basic_path.write_bytes(b'basic response')
            responses = {
                'namechange': {'response': {'data': {'fields':['ts_code','name','start_date','end_date'], 'items':[]}}},
                'bak_basic': {'response': {'data': {'fields':['trade_date','ts_code','name','industry'], 'items':[]}}},
                'stock_basic': {'response': {'data': {'fields':['ts_code','name','list_date'],
                    'items':[['300114.SZ','Example Name','20100101']]}}}}
            def request(_job, api, _params, _fields='', **_kwargs):
                path = {'namechange':name_path, 'bak_basic':backup_path, 'stock_basic':basic_path}[api]
                return responses[api], path
            with patch('modules.data_source.minute_history.pipeline.api_request', side_effect=request) as mocked:
                name, industry, evidence = dated_reference_metadata(
                    job, provider, '300114.SZ', '20250102', {'industry_name':'Industry','sector_list':['Board']})
            self.assertEqual(name['name'], 'Example Name')
            self.assertEqual(name['source'], 'tushare.stock_basic')
            self.assertIsNone(industry)
            self.assertEqual(mocked.call_count, 3)
            self.assertEqual(len(evidence), 3)

    def test_bse_old_code_maps_before_dated_metadata_requests(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['features']['offline'] = False
            provider = type('Provider', (), {'year':2023, 'dependencies':{}, 'cache_job': type('CacheJob', (), {
                'c': {'features': {'offline': True}}})()})()
            responses = {
                ('bse_mapping', json_text({'o_code':'430418.BJ'})):
                    {'response': {'data': {'fields':['o_code','n_code'],
                     'items':[['430418.BJ','920418.BJ']]}}},
                ('namechange', json_text({'ts_code':'920418.BJ'})):
                    {'response': {'data': {'fields':['ts_code','name','start_date','end_date'],
                     'items':[['920418.BJ','Example BSE','20200727','']]}}},
                ('index_member_all', json_text({'ts_code':'920418.BJ','is_new':'Y'})):
                    {'response': {'data': {'fields':['ts_code','name','in_date','out_date','l1_name','l2_name','l3_name'],
                     'items':[['920418.BJ','Example BSE','20200727','','Equipment','Parts','Auto parts']]}}},
                ('index_member_all', json_text({'ts_code':'920418.BJ','is_new':'N'})):
                    {'response': {'data': {'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'],
                     'items':[]}}}}
            paths = {key:root/(key[0]+'-'+str(index)+'.json.gz')
                     for index,key in enumerate(responses)}
            for path in paths.values(): path.write_bytes(b'fixture')
            calls = []
            def request(_job, api, params, fields=''):
                calls.append((api, params))
                key=(api,json_text(params))
                return responses[key],paths[key]
            with patch('modules.data_source.minute_history.pipeline.api_request',side_effect=request):
                name,industry,_=dated_reference_metadata(job,provider,'430418.BJ','20230103',{})
            self.assertEqual(name['name'],'Example BSE')
            self.assertEqual(industry['industry_name'],'Equipment')
            self.assertEqual(industry['sector_list'],['SW1:Equipment','SW2:Parts','SW3:Auto parts'])
            self.assertIn(('bse_mapping',{'o_code':'430418.BJ'}),calls)
            self.assertIn(('namechange',{'ts_code':'920418.BJ'}),calls)
            self.assertIn(('index_member_all',{'ts_code':'920418.BJ','is_new':'Y'}),calls)
            self.assertFalse(any(api=='bak_basic' for api,_ in calls))

    def test_bak_basic_fills_historical_name_industry_and_sector_list(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            job=self.job(root)
            job.c['features']['offline']=False
            provider=type('Provider',(),{'year':2024,'dependencies':{},'cache_job':type('CacheJob',(),{
                'c':{'features':{'offline':True}}})()})()
            responses={
                ('namechange',json_text({'ts_code':'600122.SH'})):
                    {'response':{'data':{'fields':['ts_code','name','start_date','end_date'],'items':[]}}},
                ('index_member_all',json_text({'ts_code':'600122.SH','is_new':'Y'})):
                    {'response':{'data':{'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'],'items':[]}}},
                ('index_member_all',json_text({'ts_code':'600122.SH','is_new':'N'})):
                    {'response':{'data':{'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'],'items':[]}}},
                ('bak_basic',json_text({'ts_code':'600122.SH'})):
                    {'response':{'data':{'fields':['trade_date','ts_code','name','industry'],
                     'items':[['20240102','600122.SH','Example Name','Mechanical industry']]}}}}
            paths={key:root/(str(index)+'.json.gz') for index,key in enumerate(responses)}
            for path in paths.values():path.write_bytes(b'fixture')
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       side_effect=lambda _job,api,params,fields='':
                           (responses[(api,json_text(params))],paths[(api,json_text(params))])):
                name,industry,evidence=dated_reference_metadata(job,provider,'600122.SH','20240103',{})
            self.assertEqual(name['name'],'Example Name')
            self.assertEqual(name['source'],'tushare.bak_basic')
            self.assertEqual(name['start_date'],'20240102')
            self.assertEqual(industry['industry_name'],'Mechanical industry')
            self.assertEqual(industry['as_of_date'],'20240102')
            self.assertEqual(industry['sector_list'],['Mechanical industry'])
            self.assertEqual(len(evidence),4)

    def test_ths_membership_fallback_queries_con_code(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            job=self.job(root)
            job.c['features']['offline']=False
            provider=type('Provider',(),{'year':2024,'dependencies':{},'cache_job':type('CacheJob',(),{
                'c':{'features':{'offline':True}}})()})()
            code='920418.BJ'
            responses={
                ('namechange',json_text({'ts_code':code})):
                    {'response':{'data':{'fields':['ts_code','name','start_date','end_date'],'items':[]}}},
                ('index_member_all',json_text({'ts_code':code,'is_new':'Y'})):
                    {'response':{'data':{'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'],'items':[]}}},
                ('index_member_all',json_text({'ts_code':code,'is_new':'N'})):
                    {'response':{'data':{'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'],'items':[]}}},
                ('bak_basic',json_text({'ts_code':code})):
                    {'response':{'data':{'fields':['trade_date','ts_code','name','industry'],'items':[]}}},
                ('stock_basic',json_text({'ts_code':code})):
                    {'response':{'data':{'fields':['ts_code','name','industry'],
                     'items':[[code,'Example BSE',None]]}}},
                ('ths_member',json_text({'con_code':code})):
                    {'response':{'data':{'fields':['ts_code','con_code','con_name','is_new','in_date','out_date'],
                     'items':[['700999.TI',code,'Example BSE','Y','','']]}}},
                ('ths_index',json_text({})):
                    {'response':{'data':{'fields':['ts_code','name','type'],
                     'items':[['700999.TI','Example industry','I']]}}}}
            paths={key:root/(str(index)+'.json.gz') for index,key in enumerate(responses)}
            for path in paths.values():path.write_bytes(b'fixture')
            calls=[]
            def request(_job,api,params,fields=''):
                calls.append((api,params,fields))
                key=(api,json_text(params),fields)
                if key not in responses:
                    key=(api,json_text(params))
                return responses[key],paths[key]
            with patch('modules.data_source.minute_history.pipeline.api_request',side_effect=request):
                name,industry,_=dated_reference_metadata(job,provider,code,'20240530',{})
            self.assertEqual(name['name'],'Example BSE')
            self.assertEqual(industry['industry_name'],'Example industry')
            self.assertEqual(industry['sector_list'],['THS:Example industry'])
            self.assertIn(('ths_member',{'con_code':code},
                'ts_code,con_code,con_name,is_new,in_date,out_date'),calls)

    def test_missing_tushare_basic_metadata_is_recorded_without_blocking(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['features']['offline'] = False
            provider = type('Provider', (), {'dependencies': {}, 'cache_job': type('CacheJob', (), {
                'c': {'features': {'offline': True}}})()})()
            paths = {key: root/(key+'.json.gz') for key in
                     ('name','industry_y','industry_n','backup','basic','ths','dc','tdx','mapping')}
            for path in paths.values(): path.write_bytes(path.name.encode())
            empty = {'response': {'data': {'fields':['ts_code','name','start_date','end_date'], 'items':[]}}}
            responses = {
                ('bse_mapping','all'): {'response': {'data': {'fields':['o_code','n_code'], 'items':[]}}},
                ('namechange','all'): empty,
                ('index_member_all','Y'): {'response': {'data': {'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'], 'items':[]}}},
                ('index_member_all','N'): {'response': {'data': {'fields':['ts_code','in_date','out_date','l1_name','l2_name','l3_name'], 'items':[]}}},
                ('bak_basic','all'): {'response': {'data': {'fields':['trade_date','ts_code','name','industry'], 'items':[]}}},
                ('ths_member','all'): {'response': {'data': {'fields':['ts_code','con_code','con_name'], 'items':[]}}},
                ('dc_member','all'): {'response': {'data': {'fields':['trade_date','ts_code','con_code','name'], 'items':[]}}},
                ('tdx_member','all'): {'response': {'data': {'fields':['ts_code','trade_date','con_code','con_name'], 'items':[]}}},
                ('stock_basic','all'): {'response': {'data': {'fields':['ts_code','name'], 'items':[]}}}}
            def request(_job, api, params, _fields='', **_kwargs):
                key = (api, params.get('is_new','all'))
                path_key = {'bse_mapping':'mapping','namechange':'name','bak_basic':'backup','stock_basic':'basic'}.get(api,
                    {'ths_member':'ths','dc_member':'dc','tdx_member':'tdx'}.get(api,
                    'industry_y' if key[1] == 'Y' else 'industry_n')
                    )
                response_key = (api,'all') if api in ('bse_mapping','bak_basic','ths_member') else key
                return responses[response_key], paths[path_key]
            with patch('modules.data_source.minute_history.pipeline.api_request', side_effect=request):
                name, industry, evidence = dated_reference_metadata(
                    job, provider, '873833.BJ', '20240102', {})
            self.assertIsNone(name)
            self.assertIsNone(industry)
            self.assertEqual(len(evidence), 9)

    def test_market_daily_fails_on_duplicate_stock_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            provider = object.__new__(AnnualMetadata)
            provider.job = job
            provider.year = 2025
            provider.settings = {'market_daily_apis': ['daily_basic'], 'fields': {}, 'max_total_rows': 10,
                'max_memory_bytes': 10**12, 'response_limits': {'daily_basic': 10}}
            provider.cache_job = type('CacheJob', (), {'c': {'features': {'offline': False}},
                'paths': {'cache_dir': root/'cache'}})()
            provider.dates = ['20250102']
            provider.daily_apis = ['daily_basic']
            provider.market_daily = {'daily_basic': {}}
            provider.market_daily_paths = {}
            provider.dependencies = {}
            provider.failure_statuses = {}
            provider.completed = provider.row_count = 0
            provider.market_daily_ready = False
            job.reports = root/'reports'
            job.check = lambda: None
            response_path = root/'cache.json.gz'
            response_path.write_bytes(b'cached')
            duplicate_rows = [['000001.SZ', '20250102'], ['000001.SZ', '20250102']]
            wrapped = {'response': {'data': {'fields': ['ts_code', 'trade_date'], 'items': duplicate_rows}}}
            with patch('modules.data_source.minute_history.pipeline.api_request', return_value=(wrapped, response_path)), \
                 patch('modules.data_source.minute_history.pipeline.working_set_bytes', return_value=1):
                with self.assertRaisesRegex(ValueError, 'duplicate market-wide daily security'):
                    provider.fetch_market_daily()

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
                'exclusions':{'000022.SZ':'user-confirmed bond'},
                'annual':{'supplier_difference_policy':'report_source_preserved',
                    'output_source_multiplier':1,'amount_rounding_tolerance_yuan':'0.0001',
                    'max_memory_bytes':2**40,'max_difference_examples':10}})
            job.c['features'].update({'sample_daily_apis':['daily','daily_basic'],
                                     'enrich_training_samples':False})
            job.c['execution'].update({'min_free_bytes':0,'max_open_files':8})
            job.paths.update({'source_root':root,'factor_dir':root/'factors',
                'anchor_file':root/'snapshot.csv','latest_factor_file':root/'latest.json',
                'output_root':root/'output'})
            local_reference = root/'local-metadata.jsonl'
            local_reference.write_text(json.dumps({'000001': {'code':'000001.SZ',
                'name':'Example Bank','i':{'name':'Example Bank','industry_name':'Bank'}}})+'\n',
                encoding='utf-8')
            local_sectors = root/'stock_base_info.json'
            local_sectors.write_text(json.dumps({'000001.SZ': {'xt_bk':[
                'SW1Bank','SW2Joint stock bank','SW3Commercial bank']}}),encoding='utf-8')
            job.c['features'].update({'local_metadata_reference_file':str(local_reference),
                'local_metadata_reference_date':'20261201','local_metadata_encoding':'utf-8',
                'local_sector_reference_file':str(local_sectors),
                'local_sector_reference_date':'20251218','local_sector_encoding':'utf-8'})
            job.paths['factor_dir'].mkdir()
            job.paths['output_root'].mkdir()
            job.paths['anchor_file'].write_text(
                'code,date,adj_factor\n000001.SZ,20261130,4\n000023.SZ,20261130,2\n')
            (job.paths['factor_dir']/'000001.SZ.csv').write_text(
                'code,date,adj_factor\n000001.SZ,20250102,2\n000001.SZ,20250103,4\n')
            (job.paths['factor_dir']/'000023.SZ.csv').write_text(
                'code,date,adj_factor\n000023.SZ,20250102,1\n')
            prepare_factors(job)
            save(job.reports/'2025-sample/acceptance.json', {'status':'automatic_sample_pass',
                 'price_transform_pass':True,'price_replay_pass':True,'source_volume_amount_exact_pass':True})
            dependency = root/'dependency'
            dependency.write_text('immutable dependency')
            class Provider:
                dates = ['20250102','20250103']
                def __init__(self, job, year):
                    self.dependencies = {str(dependency):{'path':str(dependency),'sha256':sha(dependency)}}
                def prepare(self):
                    progress = json.loads((job.reports/'2025/progress.json').read_text())
                    self.assert_phase = progress['phase']
                    if self.assert_phase != 'preparing_metadata':
                        raise AssertionError('progress must be reset before metadata preparation')
                    return {'dependencies':list(self.dependencies.values()),
                            'dates':self.dates,'market_daily_supplemental_status':{}}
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
                z.writestr('2025/000022.SZ.csv', 'trade_time,open,high,low,close,vol,amount\n')
                z.writestr('2025/000023.SZ.csv',
                    'trade_time,open,high,low,close,vol,amount\n'
                    '2025-01-02 09:31:00,1,1,1,1,0,0\n'
                    '2025-01-02 09:32:00,1,1,1,1,0,0\n')
            inventory_result = inventory(job)
            self.assertEqual(inventory_result['status'], 'inventory_ready')
            self.assertEqual(inventory_result['unresolved_security_years'], 0)
            coverage = json.loads((job.reports/'inventory.json').read_text())['years'][0]
            self.assertEqual((coverage['source_securities'], coverage['included_securities'],
                              coverage['excluded_securities']), (3, 2, 1))
            with patch('modules.data_source.minute_history.pipeline.AnnualMetadata',Provider):
                result = build_year(job,2025)
            self.assertEqual((result['source_archive_securities'], result['source_securities'],
                              result['excluded_source_securities'], result['files'], result['minutes']),
                             (3,1,2,2,2))
            self.assertEqual(result['excluded_codes'], {
                '000022.SZ':'user-confirmed bond',
                '000023.SZ':'source member contains only full-day zero-volume and zero-amount placeholders'})
            self.assertEqual(result['no_trading_activity_codes'], {
                '000023.SZ':'source member contains only full-day zero-volume and zero-amount placeholders'})
            self.assertEqual(result['missing_daily_basic'],2)
            self.assertEqual(validate_year(job,2025)['status'],'full_year_source_pass')
            path = job.paths['output_root']/'2025/hs_quant_base_20250102.json'
            record = json.loads(path.read_text())['000001']
            self.assertEqual(record['d'][0][2],.5)
            self.assertFalse(record['i']['daily_basic_available'])
            self.assertIsNone(record['d'][0][10])
            self.assertEqual(record['i']['name'],'Example Bank')
            self.assertEqual(record['i']['industry_name'],'Bank')
            self.assertEqual(record['i']['sector_list'],['Bank','Joint stock bank','Commercial bank'])
            (job.reports/'2025/metadata-repair-checkpoint.json').unlink()
            manifest = json.loads((job.reports/'2025/manifest.json').read_text())
            self.assertEqual({item['path'] for item in manifest['dependencies']},
                {str(dependency),str(local_reference),str(local_sectors)})
            wrapped = json.loads(path.read_text())
            rec = wrapped['000001']
            rec['i'].update({'name':'', 'industry_name':None, 'sector_list':None})
            rec['name'] = ''
            path.write_text(json_text(wrapped)+'\n')
            manifest['outputs'][path.name]['sha256'] = sha(path)
            save(job.reports/'2025/manifest.json', manifest)
            with self.assertRaisesRegex(ValueError, 'basic metadata incomplete'):
                validate_year(job, 2025)
            repaired = repair_year_local_metadata(job, 2025)
            self.assertEqual(repaired['status'], 'full_year_source_pass')
            self.assertEqual(repaired['metadata_repair']['sectors_filled'], 1)
            fixed = json.loads(path.read_text())['000001']
            self.assertEqual(fixed['name'], 'Example Bank')
            self.assertEqual(fixed['i']['sector_list'], ['Bank', 'Joint stock bank', 'Commercial bank'])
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
                ctx.prec = job.c['precision']
                weight = Decimal('1.1234567890123456789012345678901') / 5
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
            with __import__('decimal').localcontext() as ctx:
                ctx.prec = job.c['precision']
                weight = Decimal(1) / Decimal(5)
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

    def test_missing_factor_is_repaired_from_exact_market_daily_response(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            factor_dir = root/'factors'
            factor_dir.mkdir()
            factor_path = factor_dir/'920002.BJ.csv'
            factor_path.write_text('code,date,adj_factor\n920002.BJ,20240603,1.0\n', encoding='utf-8')
            latest = root/'latest.json'
            latest.write_text('{"920002.BJ":1}', encoding='utf-8')
            job.paths.update({'factor_dir':factor_dir,'latest_factor_file':latest})
            manifest = {'anchor_date':'20261130','anchor_sha256':'anchor',
                'output_sha256':sha(latest),'codes':{'920002.BJ':{'history_sha256':sha(factor_path)}}}
            job.prepared_factor_manifest = manifest
            save(latest.with_suffix('.manifest.json'), manifest)
            cache = root/'adj_factor-response.json.gz'
            cache.write_bytes(b'raw response cache')
            job.annual_metadata = type('ProviderStub', (), {'dependencies': {}})()
            wrapped = {'response': {'data': {'fields':['ts_code','trade_date','adj_factor'],
                'items':[['920002.BJ','20240530',Decimal('1.0')],
                         ['000001.SZ','20240530',Decimal('125.049')]]}}}
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       return_value=(wrapped,cache)) as request:
                value = repair_missing_factor(job, 2024, '920002.BJ', '20240530')
            self.assertEqual(value, Decimal('1.0'))
            with factor_path.open(encoding='utf-8', newline='') as source:
                rows = list(csv.DictReader(source))
            self.assertEqual([(row['date'],row['adj_factor']) for row in rows],
                             [('20240530','1.0'),('20240603','1.0')])
            self.assertEqual(manifest['codes']['920002.BJ']['history_sha256'],sha(factor_path))
            self.assertEqual(request.call_count,1)
            self.assertIn(str(cache),job.annual_metadata.dependencies)
            audit = json.loads((job.reports/'2024/adj-factor-auto-repairs.jsonl').read_text())
            self.assertEqual((audit['code'],audit['trade_date'],audit['adj_factor']),
                             ('920002.BJ','20240530','1.0'))

    def test_missing_factor_without_exact_provider_row_stays_blocked(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            factor_dir = root/'factors'
            factor_dir.mkdir()
            factor_path = factor_dir/'920002.BJ.csv'
            original = 'code,date,adj_factor\n920002.BJ,20240603,1.0\n'
            factor_path.write_text(original, encoding='utf-8')
            job.paths['factor_dir'] = factor_dir
            cache = root/'response.json.gz'
            cache.write_bytes(b'empty response')
            wrapped = {'response': {'data': {'fields':['ts_code','trade_date','adj_factor'],
                'items':[['000001.SZ','20240530',Decimal('1.0')]]}}}
            with patch('modules.data_source.minute_history.pipeline.api_request',
                       return_value=(wrapped,cache)):
                with self.assertRaisesRegex(ValueError,'no exact source row'):
                    repair_missing_factor(job, 2024, '920002.BJ', '20240530')
            self.assertEqual(factor_path.read_text(encoding='utf-8'),original)
            self.assertFalse((job.reports/'2024/adj-factor-auto-repairs.jsonl').exists())

    def test_point_in_time_bse_factor_uses_mapped_archived_tushare_series(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            old_dir, canonical_dir = root/'historical', root/'tushare-factors'
            mapping_dir = root/'cache'/'bse_mapping'
            old_dir.mkdir()
            canonical_dir.mkdir()
            mapping_dir.mkdir(parents=True)
            job.c['point_in_time'] = True
            job.paths.update({'factor_dir': old_dir, 'canonical_factor_dir': canonical_dir,
                              'annual_cache_dir': root/'cache'})
            (old_dir/'838227.BJ.csv').write_text(
                'code,date,adj_factor\n838227.BJ,20230531,1.0554\n'
                '838227.BJ,20230601,989.996\n', encoding='utf-8')
            (canonical_dir/'920227.BJ.csv').write_text(
                'code,date,adj_factor\n920227.BJ,20230531,1.0554\n'
                '920227.BJ,20230601,1.0554\n', encoding='utf-8')
            wrapped = {'response': {'data': {'fields': ['o_code', 'n_code'],
                'items': [['838227.BJ', '920227.BJ']]}}}
            with gzip.open(mapping_dir/'838227.json.gz', 'wt', encoding='utf-8') as output:
                json.dump(wrapped, output)

            factors = job.factor_series('838227.BJ')

            self.assertEqual(factors, {'20230531': Decimal('1.0554'),
                                       '20230601': Decimal('1.0554')})
            self.assertEqual(job.factor_source('838227.BJ')['code'], '920227.BJ')
            self.assertEqual(job.factor_source('838227.BJ')['path'], canonical_dir/'920227.BJ.csv')
            self.assertNotEqual(job.factor_digest('838227.BJ'), sha(old_dir/'838227.BJ.csv'))
            with self.assertRaisesRegex(ValueError, 'missing BSE factor alias'):
                job.factor_series('838228.BJ')
            with patch('modules.data_source.minute_history.pipeline.api_request') as request:
                with self.assertRaisesRegex(ValueError, 'canonical BSE factor archive missing exact date'):
                    repair_missing_factor(job, 2023, '838227.BJ', '20230602')
                request.assert_not_called()

    def test_point_in_time_price_repair_replays_canonical_factor_and_keeps_turnover(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['ratio_tolerance'] = '1e-28'
            old_dir, canonical_dir = root/'historical', root/'tushare-factors'
            mapping_dir = root/'cache'/'bse_mapping'
            for path in (old_dir, canonical_dir, mapping_dir):
                path.mkdir(parents=True, exist_ok=True)
            job.c['point_in_time'] = True
            job.paths.update({'factor_dir': old_dir, 'canonical_factor_dir': canonical_dir,
                              'annual_cache_dir': root/'cache'})
            (old_dir/'838227.BJ.csv').write_text(
                'code,date,adj_factor\n838227.BJ,20230531,1\n838227.BJ,20230601,10\n',
                encoding='utf-8')
            (canonical_dir/'920227.BJ.csv').write_text(
                'code,date,adj_factor\n920227.BJ,20230531,1\n920227.BJ,20230601,1\n',
                encoding='utf-8')
            wrapped = {'response': {'data': {'fields':['o_code','n_code'],
                'items':[['838227.BJ','920227.BJ']]}}}
            with gzip.open(mapping_dir/'838227.json.gz','wt',encoding='utf-8') as output:
                json.dump(wrapped,output)
            raw = [
                ['09:31',Decimal('2'),Decimal('2.1'),Decimal('1.9'),Decimal('2'),
                 Decimal('100'),Decimal('200')],
                ['09:32',Decimal('2'),Decimal('2.2'),Decimal('2'),Decimal('2.1'),
                 Decimal('200'),Decimal('420')],
            ]
            anchor_date, anchor = '20230531', Decimal('1')
            record = legacy_transform_record(job,'838227.BJ','20230601',raw,
                Decimal('10'),anchor,{'daily':{'values':{'pre_close':None}},
                'tushare_status':{}},Decimal('10'),Decimal(0))['838227']
            record['i'].update({'adjustment_basis':'daily_adj_divided_by_first_adj',
                'adjustment_basis_uses_future_actions':False,
                'adjustment_anchor_date':anchor_date,'adjustment_anchor_factor':anchor,
                'front_adjusted':False,'minute_turnover_status':'no_verified_intraday_share_denominator',
                'point_in_time_reference_withheld':['name','industry_name','sector_list'],
                'provider_revision_history_verified':False})
            record['i']['post_close']={key:record['i'].pop(key)
                for key in sorted(POST_CLOSE_FIELDS) if key in record['i']}
            record['i']['minute_turnover_reference'] = {
                'source': 'tushare.daily_basic', 'trade_date': '20230531',
                'ts_code': '920227.BJ', 'float_share': Decimal('10000'),
                'precision': 4, 'cache_sha256': 'test'}
            record['i']['minute_turnover_status'] = 'estimated_prior_session_float_share'
            record['name']=''
            record['d']=record['d']
            for row in record['d']:
                for index in (1,2,3,4,7,9):
                    if row[index] is not None:
                        row[index] *= Decimal('10')
            for field in ('bar_open','bar_close','bar_high','bar_low','vwap'):
                if record['i']['post_close'][field] is not None:
                    record['i']['post_close'][field] *= Decimal('10')
            record['i']['adjustment_weight']=Decimal('10')
            record['i']['adj_factor']=Decimal('10')
            record['i']['adjustment_anchor_factor']=Decimal('1')
            record['code']='838227.BJ'
            record['name']=''
            record.setdefault('i',{})['name']=''
            record['d'][-1][10]=Decimal('0.0002')
            record['d'][0][10]=Decimal('0.0001')

            payload=repair_price_record(job,record,'838227.BJ','20230601',raw,
                                        Decimal('1'),anchor_date,anchor)
            repaired=json.loads(payload,parse_float=Decimal,parse_int=Decimal)['838227']

            self.assertEqual(repaired['i']['adjustment_factor_code'],'920227.BJ')
            self.assertEqual(repaired['i']['adjustment_factor_source'],'tushare_canonical_bse')
            self.assertEqual(repaired['d'][0][1],Decimal('2'))
            self.assertEqual(repaired['d'][-1][2],Decimal('2.1'))
            self.assertEqual(repaired['d'][-1][10],Decimal('0.0002'))

    def test_point_in_time_bse_factor_rejects_ambiguous_cached_mapping(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['point_in_time'] = True
            job.paths.update({'factor_dir': root/'historical',
                              'canonical_factor_dir': root/'tushare-factors',
                              'annual_cache_dir': root/'cache'})
            mapping_dir = root/'cache'/'bse_mapping'
            mapping_dir.mkdir(parents=True)
            for filename, new_code in (('one.json.gz', '920227.BJ'),
                                       ('two.json.gz', '920228.BJ')):
                wrapped = {'response': {'data': {'fields': ['o_code', 'n_code'],
                    'items': [['838227.BJ', new_code]]}}}
                with gzip.open(mapping_dir/filename, 'wt', encoding='utf-8') as output:
                    json.dump(wrapped, output)
            with self.assertRaisesRegex(ValueError, 'ambiguous BSE factor alias'):
                job.factor_path('838227.BJ')

    def test_known_source_price_anomaly_is_quarantined_only_on_exact_daily_fingerprint(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            rows = [
                ['09:31', Decimal('6.84'), Decimal('6.84'), Decimal('6.80'),
                 Decimal('6.80'), Decimal('100'), Decimal('680')],
                ['09:32', Decimal('6.80'), Decimal('6.90'), Decimal('6.76'),
                 Decimal('6.86'), Decimal('200'), Decimal('1372')],
            ]
            fingerprint = hashlib.sha256('\n'.join(
                ','.join(str(value) for value in row) for row in rows
            ).encode('utf-8')).hexdigest()
            job.c['source_price_quarantines'] = [{
                'year': 2002, 'code': '600580.SH', 'trade_date': '20020607',
                'minute_rows': 2, 'source_ohlc': ['6.84', '6.90', '6.76', '6.86'],
                'source_sha256': fingerprint,
                'reference_source': 'tushare.daily',
                'reference_ohlc': ['17.26', '17.63', '17.07', '17.46'],
                'reason': 'cached daily discrepancy; minute reconstruction unavailable',
            }]
            quality = source_price_quality(job, '600580.SH', '20020607', rows)
            self.assertEqual(quality['status'], 'quarantined')
            self.assertEqual(quality['reference_ohlc'], ['17.26', '17.63', '17.07', '17.46'])
            changed = [list(row) for row in rows]
            changed[-1][4] = Decimal('6.85')
            with self.assertRaisesRegex(ValueError, 'source day changed'):
                source_price_quality(job, '600580.SH', '20020607', changed)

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
                                 {'net_mf_amount': Decimal('-12.345679')})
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
            self.assertEqual(minute[6], Decimal('210292.308338'))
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
        job.config_path = Path('config/quant_etl.example.toml').resolve()
        job.started = time.monotonic()
        job.c = {'precision': 80, 'anchor_date': '20261130', 'start_year': 2024, 'end_year': 2025,
                 'source_encoding': 'utf-8-sig',
                 'output_precision': {'price': 4, 'adjustment': 16, 'percent': 4,
                    'volume': 18, 'amount_wan': 6, 'valuation': 4,
                    'market_value': 4, 'share_capital': 4},
                 'execution': {'max_runtime_seconds': 30, 'max_rows_per_day': 600},
                 'features': {'offline': True}}
        job.paths = {'cache_dir': root / 'cache', 'annual_cache_dir': root / 'cache'}
        job.reports = root / 'reports'
        job.credentials = {}
        return job

    def test_checked_in_exclusions_match_user_confirmed_non_equity_codes(self):
        job = Job(Path('config/quant_etl.example.toml').resolve())
        self.assertEqual(job.c['exclusions'], {
            '000022.SZ': '债券代码，按用户确认不纳入股票行情',
            '000043.SZ': '债券代码，按用户确认不纳入股票行情',
            '600849.SH': '按用户确认排除；同花顺客户端无法核验',
            '601313.SH': '按用户确认标记为源数据异常；历史ZIP证券代码无Tushare证券主表及复权因子支持',
        })

    def test_confirmed_early_metadata_gaps_are_explicit_and_date_limited(self):
        job = Job(Path('config/quant_etl.example.toml').resolve())
        exception = metadata_exception_for(job, '000611.SZ', '20051230')
        self.assertEqual(exception['missing_fields'], ['industry_name', 'sector_list'])
        self.assertIsNone(metadata_exception_for(job, '000611.SZ', '20060103'))
        self.assertIsNone(metadata_exception_for(job, '000001.SZ', '20051230'))

        raw = [['09:31', *(Decimal(10) for _ in range(4)), Decimal(100), Decimal(1000)]]
        record = legacy_transform_record(job, '000611.SZ', '20051230', raw,
            Decimal(1), Decimal(2), {'daily': {'values': {'pre_close': Decimal(10)}},
                'historical_name': {'name': '民族集团', 'start_date': '20000101'},
                'historical_industry': {'industry_name': 'future industry',
                    'sector_list': ['future board']}, 'metadata_exception': exception},
            Decimal('0.5'), Decimal(0))
        info = record['000611']['i']
        self.assertEqual(info['name'], '民族集团')
        self.assertIsNone(info['industry_name'])
        self.assertEqual(info['sector_list'], [])
        self.assertEqual(info['basic_metadata_status'], 'accepted_historical_source_gap')
        self.assertTrue(metadata_complete_for_record(job, '000611.SZ', info))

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
            with __import__('decimal').localcontext() as ctx:
                ctx.prec = job.c['precision']
                weight = Decimal('3') / Decimal('7')
            rec = legacy_transform_record(job, '000001.SZ', '20250102', rows, Decimal('3'), Decimal('7'),
                {'daily': {'values': {'pre_close': Decimal('11.7'), 'close': Decimal('11.43')}}},
                weight, Decimal('-1.207'))
            parsed = json.loads(json_text(rec), parse_float=Decimal)
            info = parsed['000001']['i']
            minute = parsed['000001']['d'][0]
            self.assertEqual(minute[5] * 100, rows[0][5])
            self.assertEqual(minute[6] * 10000, rows[0][6])
            self.assertEqual(set(parsed['000001']), {'i', 'd', 'code', 'name'})
            self.assertEqual(len(minute), 11)
            self.assertEqual(minute[:5], ['20250102093100', Decimal('3.8201'),
                            Decimal('3.833'), Decimal('3.8373'), Decimal('3.8159')])
            with __import__('decimal').localcontext() as ctx:
                ctx.prec = 60
                replayed = (minute[1] - info['adjustment_offset']) / info['adjustment_weight']
                replay_error_bound = Decimal('0.00005') / info['adjustment_weight'] + Decimal('1e-24')
                self.assertLessEqual(abs(replayed - rows[0][1]), replay_error_bound)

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

    def test_source_all_zero_volume_halt_days_are_skipped_but_read_through(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root/'2022.zip'
            header = 'trade_time,open,high,low,close,vol,amount\n'
            halt_rows = ''.join('2022-01-04 09:{:02d}:00,1,1,1,1,0,0\n'.format(minute)
                                for minute in range(31, 34))
            trading_rows = (
                '2022-01-05 09:31:00,1,1,1,1,0,0\n'
                '2022-01-05 09:32:00,1,1,1,1,5,10\n')
            with zipfile.ZipFile(path, 'w') as archive:
                archive.writestr('2022/000670.SZ.csv', header+halt_rows+trading_rows)
            with zipfile.ZipFile(path) as archive:
                result = list(read_days(self.job(root), archive, archive.infolist()[0], 2022))
            self.assertEqual(len(result), 1)
            self.assertEqual(result[0][0], '20220105')
            self.assertEqual(len(result[0][1]), 2)
            self.assertEqual(result[0][1][0][5], Decimal(0))
            self.assertEqual(result[0][1][1][5], Decimal(5))

    def test_zero_volume_1500_closing_price_may_differ_from_trade_range(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            path=root/'2021.zip'
            source=('trade_time,open,high,low,close,vol,amount\n'
                    '2021-01-07 14:58:00,14.46,14.46,14.46,14.46,100,1446\n'
                    '2021-01-07 14:59:00,14.46,14.46,14.46,14.46,0,0\n'
                    '2021-01-07 15:00:00,14.46,14.46,14.46,14.43,0,0\n')
            with zipfile.ZipFile(path,'w') as archive:
                archive.writestr('2021/000803.SZ.csv',source)
            with zipfile.ZipFile(path) as archive:
                result=list(read_days(self.job(root),archive,archive.infolist()[0],2021))
            self.assertEqual(len(result),1)
            self.assertEqual(result[0][1][-1][4],Decimal('14.43'))
            self.assertEqual(result[0][1][-1][5],Decimal(0))

    def test_nonzero_volume_1500_closing_auction_price_may_differ_from_trade_range(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / '2018.zip'
            source = ('trade_time,open,high,low,close,vol,amount\n'
                      '2018-08-13 14:59:00,9.02,9.02,9.02,9.02,100,902\n'
                      '2018-08-13 15:00:00,9.02,9.02,9.02,9.01,100,901\n')
            with zipfile.ZipFile(path, 'w') as archive:
                archive.writestr('2018/000065.SZ.csv', source)
            with zipfile.ZipFile(path) as archive:
                result = list(read_days(self.job(root), archive, archive.infolist()[0], 2018))
            self.assertEqual(result[0][1][-1][4], Decimal('9.01'))
            self.assertEqual(result[0][1][-1][5], Decimal(100))

    def test_zero_volume_close_outside_trade_range_is_not_allowed_before_1500(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            path=root/'2021.zip'
            source=('trade_time,open,high,low,close,vol,amount\n'
                    '2021-01-07 14:59:00,14.46,14.46,14.46,14.43,0,0\n')
            with zipfile.ZipFile(path,'w') as archive:
                archive.writestr('2021/000803.SZ.csv',source)
            with zipfile.ZipFile(path) as archive:
                with self.assertRaisesRegex(ValueError,'invalid OHLC envelope'):
                    list(read_days(self.job(root),archive,archive.infolist()[0],2021))

    def test_source_ohlc_exception_requires_exact_raw_values(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['source_ohlc_exceptions'] = [{
                'year': 2020, 'code': '000710.SZ',
                'trade_time': '2020-09-24 11:30:00',
                'values': ['56.78', '56.88', '56.64', '56.89', '10000', '568287'],
            }]
            archive_path = root / '2020.zip'
            header = 'trade_time,open,high,low,close,vol,amount\n'
            for close in ('56.89', '56.90'):
                with zipfile.ZipFile(archive_path, 'w') as archive:
                    archive.writestr('2020/000710.SZ.csv', header +
                        f'2020-09-24 11:30:00,56.78,56.88,56.64,{close},10000,568287\n')
                with zipfile.ZipFile(archive_path) as archive:
                    days = read_days(job, archive, archive.infolist()[0], 2020)
                    if close == '56.89':
                        self.assertEqual(list(days)[0][1][0][4], Decimal(close))
                    else:
                        with self.assertRaisesRegex(ValueError, 'invalid OHLC envelope'):
                            list(days)

    def test_exact_source_price_correction_replays_before_adjustment(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['source_price_corrections'] = [{
                'year': 2003, 'code': '600026.SH', 'trade_time': '2003-04-25 11:06:00',
                'values': ['5.63', '8.63', '5.63', '8.63', '0', '0'],
                'replacement_ohlc': ['5.63', '5.66', '5.63', '5.66'],
            }]
            archive_path = root / '2003.zip'
            source = ('trade_time,open,high,low,close,vol,amount\n'
                      '2003-04-25 11:05:00,5.63,5.65,5.63,5.65,14500,81864\n'
                      '2003-04-25 11:06:00,5.63,8.63,5.63,8.63,0,0\n'
                      '2003-04-25 11:07:00,5.64,5.66,5.64,5.66,44400,250815\n')
            member = '2003/600026.SH.csv'
            with zipfile.ZipFile(archive_path, 'w') as archive:
                archive.writestr(member, source)
            with zipfile.ZipFile(archive_path) as archive:
                [(day, rows)] = list(read_days(job, archive, archive.getinfo(member), 2003))
            self.assertEqual(rows[1], ['11:06', Decimal('5.63'), Decimal('5.66'),
                                      Decimal('5.63'), Decimal('5.66'), Decimal(0), Decimal(0)])
            record = legacy_transform_record(job, '600026.SH', day, rows, Decimal(1), Decimal(1),
                {'daily': {'values': {'pre_close': None}}}, Decimal(1), Decimal(0))['600026']
            self.assertEqual(record['i']['bar_high'], Decimal('5.66'))
            self.assertEqual(record['d'][1][2], Decimal('5.66'))
            self.assertEqual(record['d'][2][9], Decimal(0))
            with zipfile.ZipFile(archive_path, 'w') as archive:
                archive.writestr(member, source.replace('8.63', '8.62'))
            with zipfile.ZipFile(archive_path) as archive:
                with self.assertRaisesRegex(ValueError, 'correction no longer matches'):
                    list(read_days(job, archive, archive.getinfo(member), 2003))

    def test_negative_source_amount_requires_exact_numeric_exception(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['source_numeric_exceptions'] = [{
                'year': 2004, 'code': '000159.SZ',
                'trade_time': '2004-09-27 15:00:00',
                'values': ['5.64', '5.64', '5.64', '5.64', '0.0', '-1.25'],
                'reason': 'Preserve the source correction reconciled against cached daily amount',
            }]
            archive_path = root / '2004.zip'
            header = 'trade_time,open,high,low,close,vol,amount\n'
            for amount in ('-1.25', '-1.26'):
                row = ('2004-09-27 15:00:00,5.64,5.64,5.64,5.64,0.0,' + amount + '\n')
                with zipfile.ZipFile(archive_path, 'w') as archive:
                    archive.writestr('2004/000159.SZ.csv', header + row)
                with zipfile.ZipFile(archive_path) as archive:
                    days = read_days(job, archive, archive.infolist()[0], 2004)
                    if amount == '-1.25':
                        self.assertEqual(list(days)[0][1][0][6], Decimal('-1.25'))
                    else:
                        with self.assertRaisesRegex(ValueError, 'invalid numeric value'):
                            list(days)

    def test_source_share_volume_float_tail_is_rounded_only_within_configured_tolerance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['source_volume_integer_tolerance'] = '1e-8'
            archive_path = root / '2000.zip'
            header = 'trade_time,open,high,low,close,vol,amount\n'
            rows = (
                '2000-01-04 09:31:00,10,10,10,10,3479.9999999999995,34799.0\n'
                '2000-01-04 09:32:00,10,10,10,10,3479.999,34799.0\n')
            with zipfile.ZipFile(archive_path, 'w') as archive:
                archive.writestr('2000/000001.SZ.csv', header + rows)
            with zipfile.ZipFile(archive_path) as archive:
                days = read_days(job, archive, archive.infolist()[0], 2000)
                values = [row[5] for row in next(days)[1]]
                list(days)
            self.assertEqual(values, [Decimal('3480'), Decimal('3479.999')])
            self.assertEqual(job.source_volume_normalization['rows'], 1)
            self.assertEqual(job.source_volume_normalization['max_abs_delta_shares'],
                             Decimal('5e-13'))

    def test_2003_negative_source_amount_exceptions_require_exact_rows(self):
        cases = [
            ('600350.SH', '2003-01-03 13:44:00',
             ['4.1', '4.1', '4.1', '4.1', '500.0', '-846.0']),
            ('600383.SH', '2003-01-29 10:52:00',
             ['18.8', '18.8', '18.65', '18.65', '500.0', '-25057.0']),
            ('600383.SH', '2003-10-22 14:20:00',
             ['11.37', '11.37', '11.35', '11.35', '800.0', '-23684.0']),
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['source_numeric_exceptions'] = [
                {'year': 2003, 'code': code, 'trade_time': trade_time,
                 'values': values, 'reason': 'verified cached daily reconciliation'}
                for code, trade_time, values in cases]
            header = 'trade_time,open,high,low,close,vol,amount\n'
            archive_path = root / '2003.zip'
            for code, trade_time, values in cases:
                for amount, accepted in ((values[5], True), (str(Decimal(values[5]) - 1), False)):
                    row_values = values[:5] + [amount]
                    row = trade_time + ',' + ','.join(row_values) + '\n'
                    with zipfile.ZipFile(archive_path, 'w') as archive:
                        archive.writestr('2003/' + code + '.csv', header + row)
                    with zipfile.ZipFile(archive_path) as archive:
                        days = read_days(job, archive, archive.infolist()[0], 2003)
                        if accepted:
                            self.assertEqual(list(days)[0][1][0][6], Decimal(values[5]))
                        else:
                            with self.assertRaisesRegex(ValueError, 'invalid numeric value'):
                                list(days)

    def test_2014_000562_known_source_close_envelope_exception(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            values = ['12.01', '12.02', '12.01', '12.0', '38600.0', '463136.0']
            job.c['source_ohlc_exceptions'] = [{
                'year': 2014, 'code': '000562.SZ',
                'trade_time': '2014-08-18 11:30:00', 'values': values,
                'reason': 'source close is 0.01 below reported low; preserve exact source values'}]
            path = root / '2014.zip'
            header = 'trade_time,open,high,low,close,vol,amount\n'
            for close, volume in (('12.0', '38600.0'), ('12.0', '38601.0')):
                row = ('2014-08-18 11:30:00,12.01,12.02,12.01,' + close +
                       ',' + volume + ',463136.0\n')
                with zipfile.ZipFile(path, 'w') as archive:
                    archive.writestr('2014/000562.SZ.csv', header + row)
                with zipfile.ZipFile(path) as archive:
                    days = read_days(job, archive, archive.infolist()[0], 2014)
                    if volume == '38600.0':
                        self.assertEqual(list(days)[0][1][0][4], Decimal('12.0'))
                    else:
                        with self.assertRaisesRegex(ValueError, 'invalid OHLC envelope'):
                            list(days)

    def test_2014_000562_second_known_source_close_envelope_exception(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            job.c['source_ohlc_exceptions'] = [{
                'year': 2014, 'code': '000562.SZ',
                'trade_time': '2014-09-03 11:30:00',
                'values': ['12.2', '12.21', '12.2', '12.19', '305600.0', '3726400.0'],
            }]
            archive_path = root / '2014.zip'
            header = 'trade_time,open,high,low,close,vol,amount\n'
            for volume in ('305600.0', '305601.0'):
                row = ('2014-09-03 11:30:00,12.2,12.21,12.2,12.19,' + volume +
                       ',3726400.0\n')
                with zipfile.ZipFile(archive_path, 'w') as archive:
                    archive.writestr('2014/000562.SZ.csv', header + row)
                with zipfile.ZipFile(archive_path) as archive:
                    days = read_days(job, archive, archive.infolist()[0], 2014)
                    if volume == '305600.0':
                        self.assertEqual(list(days)[0][1][0][4], Decimal('12.19'))
                    else:
                        with self.assertRaisesRegex(ValueError, 'invalid OHLC envelope'):
                            list(days)

    def test_2013_000522_known_source_close_envelope_exception(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            job = self.job(root)
            values = ['19.99', '20.03', '19.99', '20.08', '12500.0', '250960.0']
            job.c['source_ohlc_exceptions'] = [{
                'year': 2013, 'code': '000522.SZ',
                'trade_time': '2013-01-09 11:30:00', 'values': values,
                'reason': '2013 source OHLC envelope anomaly at 11:30; preserve exact raw values'}]
            path = root / '2013.zip'
            header = 'trade_time,open,high,low,close,vol,amount\n'
            for close in ('20.08', '20.09'):
                row = ('2013-01-09 11:30:00,19.99,20.03,19.99,' + close +
                       ',12500.0,250960.0\n')
                with zipfile.ZipFile(path, 'w') as archive:
                    archive.writestr('2013/000522.SZ.csv', header + row)
                with zipfile.ZipFile(path) as archive:
                    days = read_days(job, archive, archive.infolist()[0], 2013)
                    if close == '20.08':
                        self.assertEqual(list(days)[0][1][0][4], Decimal(close))
                    else:
                        with self.assertRaisesRegex(ValueError, 'invalid OHLC envelope'):
                            list(days)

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

    def test_api_request_negotiates_and_decodes_gzip(self):
        with tempfile.TemporaryDirectory() as directory:
            job = self.job(Path(directory))
            job.c['features'] = {'offline': False, 'max_attempts': 1, 'interval_seconds': 0,
                'backoff_seconds': 0, 'timeout_seconds': 5, 'max_response_bytes': 1024}
            job.credentials = {'tushare_token': 'unit-test-token', 'tushare_url': 'https://example.invalid'}
            payload = json.dumps({'code': 0, 'data': {'fields': ['ts_code'],
                'items': [['000001.SZ']]}}).encode()
            compressed = gzip.compress(payload)

            class Response:
                headers = {'Content-Encoding': 'gzip'}
                def __enter__(self): return self
                def __exit__(self, *_args): return False
                def read(self, _size): return compressed

            with patch('modules.data_source.minute_history.pipeline.urllib.request.urlopen',
                       return_value=Response()) as network:
                wrapped, _ = api_request(job, 'daily_basic', {'trade_date': '20250102'}, 'ts_code')

            request = network.call_args.args[0]
            self.assertEqual(request.get_header('Accept-encoding'), 'gzip')
            self.assertEqual(api_rows(wrapped), [{'ts_code': '000001.SZ'}])
            self.assertEqual(wrapped['decoded_response_sha256'], hashlib.sha256(payload).hexdigest())

    def test_tushare_request_spacing_is_shared_by_jobs(self):
        from modules.data_source.minute_history.pipeline import wait_for_tushare_slot

        with tempfile.TemporaryDirectory() as directory:
            first = self.job(Path(directory))
            second = self.job(Path(directory))
            second.c['features']['tushare_requests_per_minute'] = 400
            module = 'modules.data_source.minute_history.pipeline.time'
            with patch(module + '.time_ns', side_effect=[1_000_000_000, 1_050_000_000, 1_150_000_000]), \
                 patch(module + '.sleep') as pause:
                wait_for_tushare_slot(first)
                wait_for_tushare_slot(second)
            pause.assert_called_once_with(0.1)

    def test_successful_empty_reference_response_is_reused_from_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            job=self.job(Path(directory))
            job.c['features']={'offline':False,'max_attempts':1,'interval_seconds':0,
                'backoff_seconds':0,'timeout_seconds':5,'max_response_bytes':1024}
            job.credentials={'tushare_token':'unit-test-token','tushare_url':'https://example.invalid'}
            payload=json.dumps({'code':0,'data':{'fields':['ts_code','in_date'],'items':[]}}).encode()
            class Response:
                headers={}
                def __enter__(self): return self
                def __exit__(self,*_args): return False
                def read(self,_size): return payload
            with patch('modules.data_source.minute_history.pipeline.urllib.request.urlopen',
                       return_value=Response()) as network:
                first,path=api_request(job,'index_member_all',{'ts_code':'000001.SZ','is_new':'N'})
                second,cached_path=api_request(job,'index_member_all',{'ts_code':'000001.SZ','is_new':'N'})
            self.assertEqual(network.call_count,1)
            self.assertEqual(path,cached_path)
            self.assertEqual(api_rows(first),[])
            self.assertEqual(api_rows(second),[])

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
            template = Job(Path('config/quant_etl.example.toml').resolve())
            job.config_path = template.config_path
            job.c['annual'] = template.c['annual']
            job.c['features'] = dict(template.c['features'])
            job.c['features']['local_metadata_reference_file'] = 'configured-for-fixture'
            job.reports = root / 'reports'
            job.paths.update({'source_root': root, 'factor_dir': root / 'factors',
                              'anchor_file': root / 'anchor.csv', 'output_root': root / 'output',
                              'annual_cache_dir': root / 'cache'})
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
            with zipfile.ZipFile(root / '2025.zip', 'w') as z:
                z.writestr('2025/000001.SZ.csv', 'trade_time,open,high,low,close,vol,amount\n2025-01-02 09:31:00,1,1,1,1,2,2\n')
            batch_calls = []
            def batch_request(_job, api, params, fields):
                batch_calls.append((api, dict(params), fields))
                if api == 'daily':
                    values = dict(daily)
                elif 'volume_ratio' in fields:
                    values = {
                    'ts_code': '000001.SZ', 'trade_date': '20250102',
                    'turnover_rate': Decimal('.5'), 'turnover_rate_f': Decimal('.6'),
                    'volume_ratio': Decimal('1.2'), 'float_share': Decimal('100')}
                else:
                    values = {'ts_code': '000001.SZ', 'trade_date': '20250102',
                        'pe_ttm': Decimal('20'), 'total_mv': Decimal('1000000'),
                        'circ_mv': Decimal('900000')}
                field_names = fields.split(',')
                wrapped = {'request': {'api_name': api, 'params': params, 'fields': fields},
                    'response': {'data': {'fields': field_names,
                                          'items': [[values.get(field) for field in field_names]]}}}
                path = root/'cache'/api/('daily-{}.json.gz'.format(len(batch_calls)))
                path.parent.mkdir(parents=True, exist_ok=True)
                with gzip.open(path, 'wt', encoding='utf-8') as target:
                    target.write(json_text(wrapped))
                return wrapped, path
            with patch('modules.data_source.minute_history.pipeline.local_basic_metadata', return_value=({
                    '000001.SZ': {'name':'Example Bank','industry_name':'Bank',
                                  'sector_list':['Bank','Joint stock bank','Commercial bank'],
                                  'name_source':'test','industry_source':'test','sector_list_source':'test',
                                  'name_date':'20250102','industry_date':'20250102','sector_list_date':'20250102'}}, [])), \
                 patch('modules.data_source.minute_history.pipeline.api_request', side_effect=batch_request):
                result = sample(job, 2025)
            self.assertEqual(result['security_days'], 1)
            self.assertEqual([call[1] for call in batch_calls], [
                {'trade_date': '20250102'}, {'trade_date': '20250102'}, {'trade_date': '20250102'}])
            self.assertEqual(validate_sample(job, 2025)['status'], 'automatic_sample_pass')
            data = job.paths['output_root'] / '2025-sample/hs_quant_base_20250102.json'
            sample_record = next(iter(json.loads(data.read_text(encoding='utf-8').splitlines()[0],
                                                parse_float=Decimal).values()))
            self.assertEqual(sample_record['i']['volume_ratio'], Decimal('1.2'))
            self.assertEqual(sample_record['i']['turnover_pct'], Decimal('.5'))
            self.assertEqual(sample_record['i']['turnover_free_pct'], Decimal('.6'))
            self.assertEqual(sample_record['i']['total_mv'], Decimal('100'))
            self.assertEqual(sample_record['i']['circ_mv'], Decimal('90'))
            self.assertEqual(sample_record['i']['pe_ttm'], Decimal('20'))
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
