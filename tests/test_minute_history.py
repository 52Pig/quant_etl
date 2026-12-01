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
    Job, api_request, json_text, make_record, members, number, read_days, save,
    sample, validate_sample, build_year, sha,
)


class MinuteHistoryTests(unittest.TestCase):
    def job(self, root):
        job = object.__new__(Job)
        import time
        job.started = time.monotonic()
        job.c = {'precision': 40, 'anchor_date': '20261130', 'source_encoding': 'utf-8-sig',
                 'execution': {'max_runtime_seconds': 30, 'max_rows_per_day': 600},
                 'features': {'offline': True}}
        job.paths = {'cache_dir': root / 'cache'}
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
            rec = make_record(job, '000001.SZ', '20250102', rows, Decimal('3'), Decimal('7'), {})
            parsed = json.loads(json_text(rec), parse_float=Decimal)
            self.assertEqual(parsed['minutes'][0][5:], rows[0][5:])
            self.assertNotIn('open_raw', parsed)
            self.assertEqual(parsed['adjustment']['anchor_date'], '20261130')
            with __import__('decimal').localcontext() as ctx:
                ctx.prec = 60
                self.assertLess(abs(parsed['minutes'][0][1] / parsed['adjustment']['ratio'] - rows[0][1]), Decimal('1e-35'))

    def test_zero_volume_has_null_vwap(self):
        with tempfile.TemporaryDirectory() as directory:
            rows = [['09:31', *(Decimal(1) for _ in range(4)), Decimal(0), Decimal(0)]]
            self.assertIsNone(make_record(self.job(Path(directory)), '000001.SZ', '20250102',
                                         rows, Decimal(1), Decimal(1), {})['daily']['vwap_raw'])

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
                     'open': 1, 'high': 1, 'low': 1, 'close': 1,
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
            data = job.paths['output_root'] / '2025-sample/minutes.jsonl'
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
