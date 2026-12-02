"""Bounded ZIP-streaming minute ETL with exact decimal JSON and offline provenance."""
import argparse
import csv
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
import zipfile
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from decimal import Decimal, localcontext, ROUND_HALF_UP
from pathlib import Path
from threading import Event, Lock

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

FIELDS = ('open', 'high', 'low', 'close', 'vol', 'amount')
CODE = re.compile(r'^[0-9]{6}\.(SH|SZ|BJ)$')


class ApiUnavailable(RuntimeError):
    """Bounded transport/provider failure; distinct from data-integrity errors."""


PIPELINE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def json_text(value):
    """Emit Decimal as JSON numbers without converting through binary float."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError('nonfinite decimal')
        if value == 0:
            return '0'
        text = format(value, 'f')
        return text.rstrip('0').rstrip('.') if '.' in text else text
    if isinstance(value, dict):
        return '{' + ','.join(json.dumps(k, ensure_ascii=False) + ':' + json_text(v)
                              for k, v in value.items()) + '}'
    if isinstance(value, (tuple, list)):
        return '[' + ','.join(map(json_text, value)) + ']'
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + '.tmp')
    temp.write_text(json_text(value) + '\n', encoding='utf-8')
    os.replace(temp, path)


def decimal_places(job, category, default):
    return job.c.get('output_precision', {}).get(category, default)


def quantized(value, places):
    if value is None:
        return None
    return value.quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)


def replay_rounding_bound(job, raw_price, weight):
    if weight == 0:
        raise ValueError('zero adjustment ratio')
    price_half_unit = Decimal('0.5').scaleb(-decimal_places(job, 'price', 4))
    ratio_half_unit = Decimal('0.5').scaleb(-decimal_places(job, 'adjustment', 16))
    ratio = abs(weight)
    safety = Decimal(job.c.get('raw_price_tolerance', '1e-24'))
    return (price_half_unit + abs(raw_price) * ratio_half_unit) / ratio + safety


def amount_rounding_tolerance(job):
    configured = job.c.get('annual', {}).get('amount_rounding_tolerance_yuan')
    if configured is not None:
        return Decimal(configured)
    return Decimal('0.5').scaleb(-decimal_places(job, 'amount_wan', 6)) * 10000 + Decimal('1e-24')


def local_basic_metadata(job, codes):
    """Read only the requested securities from configured local snapshots."""
    settings = job.c['features']
    reference_path = Path(settings['local_metadata_reference_file'])
    sectors_path = Path(settings['local_sector_reference_file'])
    wanted = set(codes)
    found = {}
    if not reference_path.is_file():
        raise FileNotFoundError('local basic metadata snapshot missing: ' + str(reference_path))
    with reference_path.open(encoding=settings.get('local_metadata_encoding', 'utf-8')) as source:
        for line in source:
            if not line.strip():
                continue
            wrapped = json.loads(line)
            for symbol, data in wrapped.items():
                code = str(data.get('code') or (symbol + '.' + data.get('market', ''))).upper()
                if code not in wanted:
                    continue
                info = data.get('i', {})
                found[code] = {
                    'name': info.get('name') or data.get('name'),
                    'industry_name': info.get('industry_name'),
                    'sector_list': info.get('sector_list') if isinstance(info.get('sector_list'), list) else None,
                    'industry_source': 'local_quant_data_snapshot',
                    'industry_date': settings['local_metadata_reference_date'],
                    'name_source': 'local_quant_data_snapshot',
                    'name_date': settings['local_metadata_reference_date'],
                    'sector_list_source': 'local_quant_data_snapshot',
                    'sector_list_date': settings['local_metadata_reference_date'],
                }
                wanted.remove(code)
            if not wanted:
                break
    if wanted:
        raise ValueError('local basic metadata missing requested securities: ' + ','.join(sorted(wanted)))
    if sectors_path.is_file():
        with sectors_path.open(encoding=settings.get('local_sector_encoding', 'utf-8')) as source:
            sectors = json.load(source)
        for code, row in sectors.items():
            if code not in found or not isinstance(row, dict):
                continue
            boards = row.get('xt_bk')
            if not isinstance(boards, list):
                continue
            sector_list = []
            industry = found[code].get('industry_name')
            for level in (1, 2, 3):
                matches = [item[len('SW{}'.format(level)):].strip()
                           for item in boards if isinstance(item, str) and item.startswith('SW{}'.format(level))
                           and '加权' not in item]
                if level == 1 and industry and matches:
                    found[code]['industry_name'] = matches[0]
                    found[code]['industry_source'] = 'local_stock_base_info_snapshot'
                    found[code]['industry_date'] = settings['local_sector_reference_date']
                for value in matches:
                    if value and value not in sector_list:
                        sector_list.append(value)
            if sector_list:
                found[code]['sector_list'] = sector_list
                found[code]['sector_list_source'] = 'local_stock_base_info_snapshot'
                found[code]['sector_list_date'] = settings['local_sector_reference_date']
    evidence = [{'path': str(reference_path), 'sha256': sha(reference_path)}]
    if sectors_path.is_file():
        evidence.append({'path': str(sectors_path), 'sha256': sha(sectors_path)})
    return found, evidence


def sha(path):
    h = hashlib.sha256()
    with path.open('rb') as source:
        for block in iter(lambda: source.read(1048576), b''):
            h.update(block)
    return h.hexdigest()


class Job:
    def __init__(self, path):
        with path.open('rb') as source:
            root = tomllib.load(source)
        self.config_path = path
        self.c = root['tasks']['minute_history']
        self.credentials = root.get('credentials', {})
        self.started = time.monotonic()
        self.paths = {k: Path(v) for k, v in self.c['paths'].items()}
        self.reports = self.paths['report_dir']
        if not (2000 <= self.c['start_year'] <= self.c['end_year'] <= 9999):
            raise ValueError('invalid year range')
        if self.c['precision'] < 28 or self.c['execution']['max_runtime_seconds'] <= 0:
            raise ValueError('precision/runtime settings invalid')
        if any(isinstance(v, bool) or not isinstance(v, int) or not 0 <= v <= 40
               for v in self.c.get('output_precision', {}).values()):
            raise ValueError('output precision must be an integer between 0 and 40')
        if self.c['execution']['max_workers'] != 1 or self.c['execution']['max_open_files'] < 4:
            raise ValueError('this streaming implementation supports one worker and requires at least four file slots')
        fs = self.c['features']
        if fs['max_attempts'] not in range(1, 6) or fs['timeout_seconds'] <= 0 or fs['interval_seconds'] < 0:
            raise ValueError('API limits invalid')

    def check(self):
        if getattr(self, 'cancelled', None) is not None and self.cancelled.is_set():
            raise RuntimeError('task cancelled after a worker failure')
        if time.monotonic() - self.started > self.c['execution']['max_runtime_seconds']:
            raise TimeoutError('configured task runtime exceeded')

    def years(self):
        return range(self.c['end_year'], self.c['start_year'] - 1, -1)

    def anchors(self):
        prepared = self.paths.get('latest_factor_file')
        if prepared is not None:
            if not prepared.is_file():
                raise RuntimeError('Run prepare-factors before parsing: latest factor mapping missing')
            manifest_path = prepared.with_suffix('.manifest.json')
            manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
            if (manifest['output_sha256'] != sha(prepared) or
                    manifest['anchor_date'] != self.c['anchor_date'] or
                    manifest['anchor_sha256'] != sha(self.paths['anchor_file'])):
                raise ValueError('prepared latest factor inputs/hash changed; rerun prepare-factors')
            self.prepared_factor_manifest = manifest
            return {code: number(value, positive=True) for code, value in
                    json.loads(prepared.read_text(encoding='utf-8'), parse_float=Decimal).items()}
        values = {}
        with self.paths['anchor_file'].open(encoding=self.c['anchor_encoding'], newline='') as source:
            for row in csv.DictReader(source):
                code = row['code'].strip().upper()
                if not CODE.fullmatch(code):
                    continue
                if row['date'].replace('-', '') != self.c['anchor_date']:
                    raise ValueError('anchor date mismatch')
                factor = number(row['adj_factor'], positive=True)
                if code in values:
                    raise ValueError('duplicate anchor: ' + code)
                values[code] = factor
        if not values:
            raise ValueError('empty anchor')
        return values

    def factor_series(self, code):
        values = {}
        path = self.paths['factor_dir'] / (code + '.csv')
        manifest = getattr(self, 'prepared_factor_manifest', None)
        if manifest is not None and (code not in manifest['codes'] or
                sha(path) != manifest['codes'][code]['history_sha256']):
            raise ValueError('history changed after prepare-factors: ' + code)
        with path.open(encoding='utf-8-sig', newline='') as source:
            for row in csv.DictReader(source):
                if row['code'] != code:
                    raise ValueError('factor file code mismatch')
                date = row['date']
                if date in values:
                    raise ValueError('duplicate factor date')
                values[date] = number(row['adj_factor'], positive=True)
        return values

    def archive(self, year):
        return self.paths['source_root'] / (str(year) + '.zip')


def prepare_factors(job):
    """Persist latest adj by code; ratio calculation remains in the parser.

    Prefer the explicit as-of snapshot. Missing codes use their last local
    history on/before the cutoff, with the actual date recorded, never factor 1.
    """
    snapshot = {}
    with job.paths['anchor_file'].open(encoding=job.c['anchor_encoding'], newline='') as f:
        for row in csv.DictReader(f):
            code = row['code'].strip().upper()
            if not CODE.fullmatch(code):
                raise ValueError('invalid snapshot security code')
            if row['date'].replace('-', '') != job.c['anchor_date'] or code in snapshot:
                raise ValueError('snapshot date/duplicate mismatch')
            snapshot[code] = number(row['adj_factor'], positive=True)
    if not snapshot:
        raise ValueError('empty latest factor snapshot')
    latest, lineage = dict(snapshot), {}
    non_equity_files = []
    paths = sorted(job.paths['factor_dir'].glob('*.csv'))
    for index, path in enumerate(paths, 1):
        job.check()
        code = path.stem
        if not CODE.fullmatch(code):
            non_equity_files.append(path.name)
            continue
        series = job.factor_series(code)
        if not series or max(series) > job.c['anchor_date']:
            raise ValueError('empty history or factor newer than cutoff: ' + code)
        day = max(series)
        if code in snapshot and job.c['anchor_date'] in series and series[job.c['anchor_date']] != snapshot[code]:
            raise ValueError('snapshot/history factor conflict: ' + code)
        if code not in snapshot:
            latest[code] = series[day]
        lineage[code] = {'source': 'dated_snapshot' if code in snapshot else 'last_history_on_or_before_cutoff',
                         'factor_date': job.c['anchor_date'] if code in snapshot else day,
                         'history_sha256': sha(path)}
        if index % 1000 == 0:
            print('Prepared latest factors {}/{}'.format(index, len(paths)), flush=True)
    output = job.paths['latest_factor_file']
    save(output, latest)
    save(output.with_suffix('.manifest.json'), {'anchor_date': job.c['anchor_date'],
         'anchor_sha256': sha(job.paths['anchor_file']), 'output_sha256': sha(output),
         'codes': lineage, 'snapshot_codes': len(snapshot), 'output_codes': len(latest),
         'non_equity_history_files': non_equity_files})
    return {'status': 'latest_factors_prepared', 'codes': len(latest),
            'history_fallback_codes': sum(v['source'] != 'dated_snapshot' for v in lineage.values()),
            'output': str(output)}


def number(text, positive=False):
    value = Decimal(str(text))
    if not value.is_finite() or value < 0 or (positive and value == 0):
        raise ValueError('invalid numeric value: ' + str(text))
    return value


def members(archive):
    result = []
    seen = set()
    for member in archive.infolist():
        if member.is_dir():
            continue
        code = Path(member.filename).stem.upper()
        if not member.filename.lower().endswith('.csv') or not CODE.fullmatch(code):
            raise ValueError('unrecognized source member: ' + member.filename)
        if code in seen:
            raise ValueError('duplicate security member: ' + code)
        seen.add(code)
        result.append((code, member))
    return sorted(result)


def inventory(job):
    anchors = job.anchors()
    excluded = job.c.get('exclusions', {})
    years = []
    gaps = []
    for year in job.years():
        job.check()
        path = job.archive(year)
        with zipfile.ZipFile(path) as archive:
            entries = members(archive)
            coverage = []
            for code, info in entries:
                reason = excluded.get(code)
                missing = []
                if code not in anchors:
                    missing.append('missing_anchor')
                if not (job.paths['factor_dir'] / (code + '.csv')).is_file():
                    missing.append('missing_history')
                if missing and not reason:
                    gaps.append({'year': year, 'code': code, 'reasons': missing})
                coverage.append({'code': code, 'member': info.filename, 'bytes': info.file_size,
                                 'crc32': info.CRC, 'excluded_reason': reason, 'factor_gaps': missing})
            years.append({'year': year, 'path': str(path), 'sha256': sha(path),
                          'members': coverage, 'uncompressed_bytes': sum(i.file_size for _, i in entries)})
        print('Inventoried {}: {} securities'.format(year, len(entries)), flush=True)
    result = {'schema_version': 1, 'status': 'blocked' if gaps else 'inventory_ready',
              'scope': 'archive directory and factor file presence; minute dates checked during conversion',
              'anchor_sha256': sha(job.paths['anchor_file']), 'anchor_date': job.c['anchor_date'],
              'free_bytes': shutil.disk_usage(job.paths['source_root']).free,
              'factor_gaps': gaps, 'years': years}
    save(job.reports / 'inventory.json', result)
    with (job.reports / 'anchor_gaps.csv').open('w', encoding='utf-8-sig', newline='') as output:
        writer = csv.writer(output)
        writer.writerow(['year', 'code', 'reasons'])
        writer.writerows((item['year'], item['code'], ';'.join(item['reasons'])) for item in gaps)
    return {'status': result['status'], 'years': len(years), 'unresolved_security_years': len(gaps), 'report': str(job.reports / 'inventory.json')}


def read_days(job, archive, member, year):
    """Read full members to EOF for ZIP CRC; never invent or reorder source rows."""
    prior = None
    day = None
    rows = []
    with archive.open(member) as raw, io.TextIOWrapper(raw, encoding=job.c['source_encoding'], newline='') as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames or not {'trade_time', *FIELDS}.issubset(reader.fieldnames):
            raise ValueError('missing minute columns: ' + member.filename)
        for index, item in enumerate(reader, 2):
            if index % 4096 == 0:
                job.check()
            stamp = datetime.fromisoformat(item['trade_time'])
            if stamp.year != year or stamp.second != 0:
                raise ValueError('minute date/year mismatch: ' + member.filename)
            if prior is not None and stamp <= prior:
                raise ValueError('duplicate or unsorted source minute: {} {}'.format(member.filename, stamp))
            date = item['trade_time'][:10].replace('-', '')
            if date != day and rows:
                yield day, rows
                rows = []
            day = date
            values = [number(item[f], positive=f in FIELDS[:4]) for f in FIELDS]
            o, h, low, c, vol, amount = values
            if not low <= min(o, c) <= max(o, c) <= h:
                raise ValueError('invalid OHLC envelope: {} {}'.format(member.filename, stamp))
            rows.append([item['trade_time'][11:16], *values])
            if len(rows) > job.c['execution']['max_rows_per_day']:
                raise ValueError('minute day exceeds configured row bound')
            prior = stamp
        if rows:
            yield day, rows


def api_request(job, api, params, fields=''):
    """Cache successful raw responses; errors are explicit and never empty data."""
    request_key = {'api_name': api, 'params': params, 'fields': fields}
    key = hashlib.sha256(json_text(request_key).encode('utf-8')).hexdigest()
    path = job.paths['cache_dir'] / api / (key + '.json.gz')
    if path.is_file():
        with gzip.open(path, 'rt', encoding='utf-8') as source:
            return json.load(source, parse_float=Decimal), path
    if job.c['features']['offline']:
        raise RuntimeError('offline cache missing: ' + api)
    settings = job.c['features']
    token = job.credentials.get('tushare_token', '')
    if not token:
        raise RuntimeError('Tushare token unavailable')
    body = json.dumps(dict(request_key, token=token)).encode('utf-8')
    status = None
    for attempt in range(settings['max_attempts']):
        job.check()
        time.sleep(settings['interval_seconds'] + attempt * settings['backoff_seconds'])
        request = urllib.request.Request(job.credentials['tushare_url'], data=body,
                                         headers={'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(request, timeout=settings['timeout_seconds']) as response:
                payload = response.read(settings['max_response_bytes'] + 1)
            if len(payload) > settings['max_response_bytes']:
                raise RuntimeError('API response exceeds byte limit')
            result = json.loads(payload, parse_float=Decimal)
            if result.get('code') != 0:
                # Do not echo server text: gateways can include credentials in errors.
                if result.get('code') in (429, 500, 502, 503, 504) and attempt + 1 < settings['max_attempts']:
                    status = 'server_error_{}'.format(result.get('code'))
                    continue
                raise RuntimeError('API returned error code {}'.format(result.get('code')))
            data = result.get('data')
            if not isinstance(data, dict) or not isinstance(data.get('fields'), list) or not isinstance(data.get('items'), list):
                raise RuntimeError('API returned invalid data schema')
            if any(len(row) != len(data['fields']) for row in data['items']):
                raise RuntimeError('API response row width mismatch')
            wrapped = {'request': request_key, 'fetched_at': datetime.now(timezone.utc).isoformat(),
                       'response_sha256': hashlib.sha256(payload).hexdigest(), 'response': result}
            path.parent.mkdir(parents=True, exist_ok=True)
            temp = path.with_name(path.name + '.tmp')
            with gzip.open(temp, 'wt', encoding='utf-8') as target:
                target.write(json_text(wrapped))
            os.replace(temp, path)
            return wrapped, path
        except (urllib.error.URLError, TimeoutError, OSError) as error:
            status = type(error).__name__
    raise RuntimeError('API request failed after bounded attempts: ' + str(status))


def api_rows(wrapped):
    data = wrapped['response']['data']
    return [dict(zip(data['fields'], values)) for values in data['items']]


def feature_request(job, api, params):
    provider = getattr(job, 'annual_metadata', None)
    if provider is not None:
        return provider.request(api, params)
    return api_request(job, api, params)


def cached_sha(job, path):
    if not hasattr(job, 'dependency_hashes'):
        job.dependency_hashes = {}
    key = str(path)
    if key not in job.dependency_hashes:
        job.dependency_hashes[key] = sha(path)
    return job.dependency_hashes[key]


def features(job):
    results = []
    for spec in job.c['features']['probes']:
        job.check()
        try:
            wrapped, path = api_request(job, spec['api'], spec['params'])
            rows = api_rows(wrapped)
            results.append({'api': spec['api'], 'params': spec['params'],
                            'status': 'available_sample' if rows else 'empty_valid_response',
                            'rows': len(rows), 'fields': wrapped['response']['data']['fields'],
                            'cache': str(path), 'cache_sha256': sha(path),
                            'scope': 'probe only; not full historical coverage or PIT proof'})
        except (RuntimeError, ValueError) as error:
            results.append({'api': spec['api'], 'params': spec['params'],
                            'status': 'request_failed', 'reason': str(error)})
        print('Feature probe {}: {}'.format(spec['api'], results[-1]['status']), flush=True)
    save(job.reports / 'feature_coverage.json', {'status': 'probe_complete', 'interfaces': results,
         'full_historical_coverage': False, 'note': 'available_sample is not permission/coverage certification'})
    catalog = []
    for item in results:
        for field in item.get('fields', []):
            catalog.append({'api': item['api'], 'field': field, 'probe_params': json_text(item['params']),
                            'status': item['status'], 'full_history_verified': False,
                            'availability': 'unverified; financial revision/PIT review required' if item['api'] in ('income', 'balancesheet', 'cashflow', 'fina_indicator', 'top10_holders') else 'daily end-of-day or interface-specific; not intraday known',
                            'unit_status': 'document and verify before research use'})
    with (job.reports / 'feature_catalog.csv').open('w', encoding='utf-8-sig', newline='') as output:
        writer = csv.DictWriter(output, fieldnames=['api', 'field', 'probe_params', 'status', 'full_history_verified', 'availability', 'unit_status'])
        writer.writeheader()
        writer.writerows(catalog)
    save(job.reports / 'unresolved_features.json', {'full_historical_coverage': False,
         'interfaces': [x for x in results if x['status'] != 'available_sample'],
         'field_semantics_review_pending': True, 'PIT_revision_history_verified': False})
    return {'interfaces': len(results), 'available': sum(x['status'] == 'available_sample' for x in results),
            'field_observations': len(catalog), 'full_historical_coverage': False}


def daily_metadata(job, code, date):
    if job.c.get('annual', {}).get('skip_tushare_enrichment', False):
        apis = list(dict.fromkeys(job.c['features']['sample_daily_apis'] +
                                  job.c['features']['training_daily_apis'] +
                                  ['namechange', 'index_member_all']))
        return ({'daily': {'source': 'unavailable', 'values': {'pre_close': None}},
                 'tushare_status': {api: 'deferred_performance' for api in apis},
                 'historical_name_status': 'deferred_performance', 'historical_name': None,
                 'historical_industry_status': 'deferred_performance', 'historical_industry': None,
                 'training_features': {api: {'status': 'deferred_performance', 'values': {}, 'units': {}}
                                       for api in job.c['features']['training_daily_apis']},
                 'local_reference': getattr(job, 'local_basic_metadata', {}).get(code)}, [])
    result = {}
    evidence = []
    result['tushare_status'] = {}
    for api in job.c['features']['sample_daily_apis']:
        wrapped, path = feature_request(job, api, {'ts_code': code, 'trade_date': date})
        rows = api_rows(wrapped)
        result['tushare_status'][api] = (wrapped.get('acquisition_status', 'request_failed') if wrapped.get('acquisition_error') else
                                        'available' if rows else 'no_matching_records')
        if not rows and getattr(job, 'annual_metadata', None) is not None:
            if api == 'daily':
                result['daily'] = {'source': 'unavailable', 'values': {'pre_close': None}}
            evidence.append({'path': str(path), 'sha256': cached_sha(job, path)})
            continue
        if len(rows) != 1 or rows[0].get('ts_code') != code or rows[0].get('trade_date') != date:
            raise ValueError('missing or ambiguous exact daily metadata: {} {} {}'.format(api, code, date))
        result[api] = {'source': 'tushare.' + api, 'as_of_date': date,
                       'availability': 'end_of_day_retrospective', 'values': rows[0]}
        evidence.append({'path': str(path), 'sha256': cached_sha(job, path)})
    wrapped, path = feature_request(job, 'namechange', {'ts_code': code})
    result['historical_name_status'] = (wrapped.get('acquisition_status', 'request_failed') if wrapped.get('acquisition_error') else
                                        'available' if api_rows(wrapped) else 'no_matching_records')
    names = [row for row in api_rows(wrapped)
             if row.get('ts_code') == code and row.get('start_date') and row['start_date'] <= date
             and (not row.get('end_date') or row['end_date'] >= date)]
    if len(names) > 1:
        if getattr(job, 'annual_metadata', None) is None:
            raise ValueError('overlapping historical security names')
        result['historical_name_status'] = 'ambiguous_records'
        names = []
    result['historical_name'] = names[0] if names else None
    result['tushare_status']['namechange'] = (result['historical_name_status']
        if not names else 'available')
    if not names and result['tushare_status']['namechange'] == 'available':
        result['tushare_status']['namechange'] = 'no_matching_records'
    evidence.append({'path': str(path), 'sha256': cached_sha(job, path)})
    industry_rows = []
    industry_failed = False
    for is_new in ('Y', 'N'):
        wrapped, path = feature_request(job, 'index_member_all', {'ts_code': code, 'is_new': is_new})
        rows = api_rows(wrapped)
        industry_failed = industry_failed or bool(wrapped.get('acquisition_error'))
        if len(rows) >= 2000:
            raise ValueError('industry response may be truncated')
        industry_rows.extend(rows)
        evidence.append({'path': str(path), 'sha256': cached_sha(job, path)})
    valid = {json_text(row): row for row in industry_rows if row.get('ts_code') == code
             and row.get('in_date') and row['in_date'] <= date
             and (not row.get('out_date') or date < row['out_date'])}
    if len(valid) > 1:
        if getattr(job, 'annual_metadata', None) is None:
            raise ValueError('ambiguous dated industry membership')
        valid = {}
        industry_failed = True
    if industry_failed:
        valid = {}
    result['tushare_status']['index_member_all'] = ('unavailable_or_ambiguous' if industry_failed else
                                                   'available' if valid else 'no_matching_records')
    result['historical_industry'] = next(iter(valid.values()), None)
    if job.c['features'].get('enrich_training_samples', False):
        result['training_features'], extra = training_features(job, code, date)
        result['tushare_status'].update({api: group['status'] for api, group in result['training_features'].items()})
        evidence.extend(extra)
    return result, evidence


def training_features(job, code, date):
    """Emit bounded daily numeric features; historical archives belong elsewhere.

    A successful empty response is not evidence of a zero balance or zero flow.
    Unsupported API groups are rejected before any request is made.
    """
    allowed = {'moneyflow', 'margin_detail', 'block_trade', 'stk_limit'}
    apis = job.c['features']['training_daily_apis']
    if len(apis) != len(set(apis)) or set(apis) - allowed:
        raise ValueError('quant_data daily API allowlist: moneyflow, margin_detail, block_trade, stk_limit')
    groups, evidence = {}, []
    precision = job.c.get('output_precision', {})
    for api in apis:
        job.check()
        try:
            wrapped, path = feature_request(job, api, {'ts_code': code, 'trade_date': date})
            if wrapped.get('acquisition_error'):
                groups[api] = {'status': wrapped.get('acquisition_status', 'request_failed'), 'values': {}, 'units': {}}
                evidence.append({'path': str(path), 'sha256': cached_sha(job, path)})
                continue
            rows = api_rows(wrapped)
            if len(rows) >= job.c['features']['max_rows_per_response']:
                raise RuntimeError('possible truncated response; pagination required')
            if any(r.get('ts_code') != code or r.get('trade_date') != date for r in rows):
                raise ValueError('daily feature security/date mismatch: ' + api)
            if api != 'block_trade' and len(rows) > 1:
                raise ValueError('ambiguous daily feature: ' + api)
            evidence.append({'path': str(path), 'sha256': cached_sha(job, path)})
            values, units = {}, {}
            def put(field, value, unit, divisor=1):
                if value is None:
                    values[field] = None
                else:
                    places = (precision.get('percent', 4) if unit == 'percent' else
                              precision.get('market_value', 4) if unit == 'CNY_100000000' else
                              precision.get('amount_wan', 8) if unit == 'CNY_10000' else
                              precision.get('price', 4) if unit == 'CNY' else
                              precision.get('volume', 18) if unit == 'lot_100_shares' else
                              precision.get('share_capital', 4))
                    with localcontext() as context:
                        context.prec = job.c['precision']
                        numeric = Decimal(str(value))
                        if not numeric.is_finite():
                            raise ValueError('nonfinite daily feature: ' + field)
                        values[field] = (numeric / Decimal(divisor)).quantize(
                            Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)
                units[field] = unit
            if rows:
                row = rows[0]
                if api == 'moneyflow':
                    for side in ('buy', 'sell'):
                        for size in ('sm', 'md', 'lg', 'elg'):
                            for suffix, unit in (('vol', 'lot_100_shares'), ('amount', 'CNY_10000')):
                                field = side + '_' + size + '_' + suffix
                                if field in row:
                                    put(field, row[field], unit)
                    for field, unit in (('net_mf_vol', 'lot_100_shares'), ('net_mf_amount', 'CNY_10000')):
                        if field in row:
                            put(field, row[field], unit)
                elif api == 'margin_detail':
                    for field in ('rzye', 'rqye', 'rzmre', 'rzche', 'rzrqye'):
                        if field in row:
                            put(field, row[field], 'CNY_100000000', 100000000)
                    for field in ('rqyl', 'rqchl', 'rqmcl'):
                        if field in row:
                            put(field, row[field], 'shares_10000', 10000)
                elif api == 'stk_limit':
                    for field in ('up_limit', 'down_limit'):
                        if field in row:
                            put(field, row[field], 'CNY')
                else:
                    # No institution names or transaction lists in daily output.
                    # Identical rows lack stable transaction identity; refuse to guess.
                    if len({json_text(r) for r in rows}) != len(rows):
                        groups[api] = {'status': 'ambiguous_duplicate_records', 'values': {}, 'units': {}}
                        continue
                    values['record_count'] = len(rows)
                    units['record_count'] = 'records'
                    for field, unit, divisor in (('vol', 'lot_100_shares', Decimal('.01')),
                                                 ('amount', 'CNY_10000', 1)):
                        total = (sum((number(r[field]) for r in rows), Decimal(0))
                                 if all(r.get(field) is not None for r in rows) else None)
                        put('total_' + field, total, unit, divisor)
            groups[api] = {'status': 'available' if rows else 'no_matching_records',
                           'values': values, 'units': units}
        except RuntimeError as error:
            groups[api] = {'status': 'request_failed', 'values': {}, 'reason': str(error)}
    return groups, evidence


def working_set_bytes():
    if os.name != 'nt':
        import resource
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    import ctypes
    from ctypes import wintypes
    class Counters(ctypes.Structure):
        _fields_ = [('cb', wintypes.DWORD), ('faults', wintypes.DWORD)] + [
            (name, ctypes.c_size_t) for name in ('peak_working', 'working', 'peak_paged',
            'paged', 'peak_nonpaged', 'nonpaged', 'pagefile', 'peak_pagefile', 'private')]
    counters = Counters()
    counters.cb = ctypes.sizeof(counters)
    if not ctypes.windll.psapi.GetProcessMemoryInfo(ctypes.c_void_p(-1),
                                                   ctypes.byref(counters), counters.cb):
        raise RuntimeError('cannot monitor annual process memory')
    return counters.working


class AnnualMetadata:
    """Bounded bulk request cache; raw row arrays indexed in memory, no extra dataset."""
    def __init__(self, job, year):
        self.job, self.year = job, year
        self.settings = job.c['annual']
        self.tables, self.dependencies, self.failure_statuses = {}, {}, {}
        self.lock = Lock()
        self.completed = 0
        self.row_count = 0
        self.dates = []
        self.cache_job = Job(job.config_path)
        self.cache_job.c['features']['offline'] = job.c['features']['offline']
        if set(job.c['features'].get('sample_daily_apis', []) + job.c['features'].get('training_daily_apis', []) +
               ['namechange', 'index_member_all']).issubset(set(self.settings.get('cache_only_apis', []))):
            self.cache_job.c['features']['offline'] = True
        self.cache_job.paths['cache_dir'] = job.paths['annual_cache_dir']
        self.cache_job.started = job.started
        job.cancelled = self.cache_job.cancelled = Event()

    def fetch(self, spec):
        """Use only described parameters; split date intervals at documented caps."""
        api, params = spec
        cap = self.settings['response_limits'][api]
        fields = self.settings.get('fields', {}).get(api, '')
        calls = [0]
        def partition(query):
            self.job.check()
            calls[0] += 1
            if calls[0] > self.settings['max_partitions_per_query']:
                raise RuntimeError('date partition bound exceeded: ' + api)
            try:
                if api in self.settings.get('cache_only_apis', []):
                    request_key = {'api_name': api, 'params': query, 'fields': fields}
                    key = hashlib.sha256(json_text(request_key).encode('utf-8')).hexdigest()
                    if not (self.cache_job.paths['cache_dir'] / api / (key+'.json.gz')).is_file():
                        raise ApiUnavailable('deferred_performance: no exact local successful response')
                wrapped, path = api_request(self.cache_job, api, query, fields)
            except RuntimeError as error:
                raise ApiUnavailable('annual {} {} failed: {}'.format(api, params['ts_code'], error)) from error
            data = wrapped['response']['data']
            rows = api_rows(wrapped)
            if len(rows) > cap:
                raise ValueError('documented response limit exceeded: ' + api)
            if api in self.daily_apis and api != 'block_trade' and len({r.get('trade_date') for r in rows}) != len(rows):
                raise ValueError('duplicate daily security key: ' + api)
            for row in rows:
                if row.get('ts_code') != params['ts_code']:
                    raise ValueError('security filter ignored: ' + api)
                if api in self.daily_apis:
                    day = row.get('trade_date', '')
                    if not query['start_date'] <= day <= query['end_date']:
                        raise ValueError('date filter ignored: ' + api)
            with self.lock:
                self.dependencies[str(path)] = {'path': str(path), 'sha256': sha(path)}
                self.completed += 1
                progress = {'phase': 'fetching_security_metadata', 'year': self.year,
                    'pid': os.getpid(), 'code': params['ts_code'], 'last_api': api,
                    'requests_completed': self.completed, 'rows': self.row_count,
                    'working_set_bytes': working_set_bytes()}
                save(self.job.reports / str(self.year) / 'metadata_progress.json', progress)
            if len(rows) == cap:
                start, end = query.get('start_date'), query.get('end_date')
                if not start or not end or start >= end:
                    raise RuntimeError('possible truncation without splittable date range: ' + api)
                first = datetime.strptime(start, '%Y%m%d')
                last = datetime.strptime(end, '%Y%m%d')
                middle = first + (last - first) // 2
                next_day = middle + timedelta(days=1)
                left, left_path = partition(dict(query, end_date=middle.strftime('%Y%m%d')))
                right, _ = partition(dict(query, start_date=next_day.strftime('%Y%m%d')))
                return left + right, left_path
            return rows, path
        try:
            rows, path = partition(params)
        except (RuntimeError, ValueError) as error:
            optional = {'namechange', 'stk_limit', 'moneyflow', 'margin_detail', 'block_trade',
                        'daily', 'daily_basic', 'index_member_all'}
            if api not in optional or api not in self.settings.get('nonblocking_apis', []):
                raise
            # Failure evidence is separate from successful API caches. Never
            # cache a failed request as a valid empty supplier response.
            self.job.check()
            path = self.job.reports / str(self.year) / 'metadata_failures' / (
                params['ts_code']+'.'+api+'.'+params.get('is_new','all')+'.json')
            status = 'deferred_performance' if 'deferred_performance:' in str(error) else 'request_failed'
            failure = {'status': status, 'api': api, 'params': params,
                       'reason': str(error), 'observed_at': datetime.now(timezone.utc).isoformat()}
            save(path, failure)
            with self.lock:
                self.dependencies[str(path)] = {'path': str(path), 'sha256': sha(path)}
                self.failure_statuses[str(path)] = status
            print('Nonblocking metadata failure: {} {}; recorded explicitly'.format(api, params['ts_code']), flush=True)
            return (api, params.get('is_new', 'all')), ({}, path)
        indexed, seen = {}, set()
        for row in rows:
            key = row.get('trade_date', 'all') if api in self.daily_apis else 'all'
            if api in self.daily_apis and api != 'block_trade':
                if key in seen:
                    raise ValueError('duplicate daily security key: ' + api)
                seen.add(key)
            indexed.setdefault(key, []).append(row)
        with self.lock:
            self.row_count += len(rows)
            if (self.row_count > self.settings['max_total_rows'] or
                    working_set_bytes() > self.settings['max_memory_bytes']):
                raise RuntimeError('annual metadata memory/row budget exceeded')
        return (api, params.get('is_new', 'all')), (indexed, path)

    def prepare(self):
        self.job.check()
        self.daily_apis = list(dict.fromkeys(self.job.c['features']['sample_daily_apis'] +
                                           self.job.c['features']['training_daily_apis']))
        try:
            wrapped, path = api_request(self.cache_job, 'trade_cal', {
                'exchange': 'SSE', 'start_date': str(self.year)+'0101', 'end_date': str(self.year)+'1231'})
            rows = api_rows(wrapped)
        except (RuntimeError, ValueError) as error:
            self.job.check()
            path = self.job.reports / str(self.year) / 'metadata_failures' / 'trade_cal.json'
            save(path, {'status': 'request_failed', 'reason': str(error)})
            # Dates come from actual source rows; this domain is not an invented
            # trading calendar or a claim that every calendar day was traded.
            first = datetime(self.year, 1, 1)
            last = datetime(self.year + 1, 1, 1)
            rows = [{'cal_date': (first + timedelta(days=i)).strftime('%Y%m%d'), 'is_open': 1}
                    for i in range((last-first).days)]
            self.calendar_verified = False
        else:
            self.calendar_verified = True
        calendar = [r['cal_date'] for r in rows if str(r['is_open']) == '1']
        if (len(set(calendar)) != len(calendar) or not calendar or
                any(not re.fullmatch(str(self.year)+r'\d{4}', d) for d in calendar)):
            raise ValueError('invalid annual trading calendar')
        self.dates = sorted(calendar)
        self.dependencies[str(path)] = {'path': str(path), 'sha256': sha(path)}
        self.active_code = None
        self.total_queries = 0
        manifest = {'year': self.year, 'status': 'calendar_prepared_security_metadata_on_demand',
            'dates': self.dates, 'queries': self.completed, 'rows': self.row_count,
            'dependencies': list(self.dependencies.values()),
            'acquisition': 'single_security_year_documented_date_splitting',
            'historical_revisions_certified': False}
        save(self.job.reports / str(self.year) / 'metadata_manifest.json', manifest)
        return manifest

    def ensure_code(self, code):
        if self.active_code == code:
            return
        specs = [(api, {'ts_code': code, 'start_date': str(self.year)+'0101',
                         'end_date': str(self.year)+'1231'}) for api in self.daily_apis]
        specs += [('namechange', {'ts_code': code}),
                  ('index_member_all', {'ts_code': code, 'is_new': 'Y'}),
                  ('index_member_all', {'ts_code': code, 'is_new': 'N'})]
        if self.settings.get('skip_tushare_enrichment', False):
            self.tables.clear()
            path = self.job.reports / str(self.year) / 'metadata_failures' / 'enrichment_deferred.json'
            if not path.exists():
                save(path, {'status': 'deferred_performance', 'apis': sorted({api for api, _ in specs}),
                    'reason': 'Tushare enrichment disabled for this run; source minute prices, volume, amount and adjustment factors remain strictly validated.'})
            self.dependencies[str(path)] = {'path': str(path), 'sha256': sha(path)}
            self.failure_statuses[str(path)] = 'deferred_performance'
            for api, params in specs:
                self.tables[(api, params.get('is_new', 'all'))] = ({}, path)
            self.active_code = code
            print('Tushare enrichment deferred for {}'.format(code), flush=True)
            return
        workers = self.settings['api_workers']
        if not 1 <= workers <= 8:
            raise ValueError('annual API workers must be between 1 and 8')
        self.total_queries += len(specs)
        self.tables.clear()  # Only the current security's metadata lives in memory.
        with ThreadPoolExecutor(max_workers=workers) as pool:
            try:
                for key, table in pool.map(self.fetch, specs):
                    self.tables[key] = table
            except BaseException:
                self.job.cancelled.set()
                raise
        self.active_code = code
        print('Annual security metadata ready: {} requests={} rows={}'.format(
            code, self.completed, self.row_count), flush=True)

    def request(self, api, params):
        self.ensure_code(params['ts_code'])
        key = (api, params.get('is_new', 'all'))
        if key not in self.tables:
            raise ValueError('annual metadata query was not prepared: ' + str(key))
        indexed, path = self.tables[key]
        rows = indexed.get(params.get('trade_date', 'all'), [])
        fields = list(rows[0]) if rows else []
        wrapped = {'response': {'data': {'fields': fields,
                'items': [[r.get(k) for k in fields] for r in rows]}}}
        if Path(path).parent.name == 'metadata_failures':
            wrapped['acquisition_error'] = True
            wrapped['acquisition_status'] = self.failure_statuses.get(str(path))
            if wrapped['acquisition_status'] is None:
                wrapped['acquisition_status'] = json.loads(Path(path).read_text(encoding='utf-8'))['status']
        return wrapped, Path(path)


def prepare_year(job, year):
    provider = AnnualMetadata(job, year)
    manifest = provider.prepare()
    return {'status': manifest['status'], 'year': year, 'dates': len(manifest['dates']),
            'queries': manifest['queries'], 'rows': manifest['rows']}


def verify_annual_day(job, code, date, raw, payload, factor, anchor):
    """Independent source-backed arithmetic on the exact serialized output."""
    parsed = json.loads(payload, parse_float=Decimal, parse_int=Decimal)
    record = parsed[code.split('.')[0]]
    info, minutes = record['i'], record['d']
    if record['code'] != code or info['trade_date'] != date or len(raw) != len(minutes):
        raise ValueError('annual output identity/coverage mismatch')
    with localcontext() as context:
        context.prec = job.c['precision'] + 16
        expected_weight = quantized(factor / anchor, decimal_places(job, 'adjustment', 16))
        if (abs(info['adjustment_weight'] - expected_weight) > Decimal(job.c['ratio_tolerance']) or
                info['adjustment_offset'] != 0):
            raise ValueError('annual adjustment ratio mismatch')
        volume, amount = Decimal(0), Decimal(0)
        for source, output in zip(raw, minutes):
            if len(output) != 11 or output[0] != date + source[0].replace(':', '') + '00':
                raise ValueError('annual timestamp/column mismatch')
            for source_index, output_index in ((1, 1), (2, 3), (3, 4), (4, 2)):
                price = quantized(source[source_index] * factor / anchor,
                                  decimal_places(job, 'price', 4))
                replay = output[output_index] / info['adjustment_weight']
                if (output[output_index] != price or
                        abs(replay - source[source_index]) > replay_rounding_bound(
                            job, source[source_index], info['adjustment_weight'])):
                    raise ValueError('annual source price/replay mismatch')
            if output[5] * 100 != source[5]:
                raise ValueError('annual source volume changed')
            if abs(output[6] * 10000 - source[6]) > amount_rounding_tolerance(job):
                raise ValueError('annual source amount rounding exceeded')
            volume += source[5]
            amount += source[6]
        if info['daily_volume'] * 100 != volume:
            raise ValueError('annual daily volume changed')
        if abs(info['daily_amount'] * 10000 - amount) > amount_rounding_tolerance(job):
            raise ValueError('annual daily amount rounding exceeded')
    return record


def validate_year(job, year, target=None, manifest=None):
    target = target or job.paths['output_root'] / str(year)
    report_dir = job.reports / str(year)
    if manifest is None:
        manifest = json.loads((report_dir / 'manifest.json').read_text(encoding='utf-8'))
    if manifest.get('source_arithmetic_checked') is not True:
        raise ValueError('annual source-backed arithmetic evidence missing')
    if (sha(job.archive(year)) != manifest['source_sha256'] or
            sha(job.paths['latest_factor_file']) != manifest['latest_factor_sha256']):
        raise ValueError('annual source/latest mapping changed')
    if {p.name for p in target.iterdir()} != set(manifest['outputs']):
        raise ValueError('annual daily file coverage mismatch')
    count, minutes = 0, 0
    for index, (name, expected) in enumerate(sorted(manifest['outputs'].items()), 1):
        job.check()
        path = target / name
        if sha(path) != expected['sha256']:
            raise ValueError('annual output hash mismatch: ' + name)
        prior, lines = '', 0
        with path.open('r', encoding='utf-8') as source:
            for line in source:
                # Serialized records were arithmetically checked before writing;
                # exact hashes above prove the final bytes match those records.
                symbol = line[2:8]
                if not symbol.isdigit() or symbol <= prior:
                    raise ValueError('annual duplicate/unsorted security records')
                prior, lines = symbol, lines + 1
        if lines != expected['security_days']:
            raise ValueError('annual security-day count differs')
        count += lines
        minutes += expected['minutes']
        if index % 10 == 0:
            save(report_dir / 'progress.json', {'phase': 'validating_output', 'pid': os.getpid(),
                'files_checked': index, 'files_total': len(manifest['outputs'])})
            print('Annual read-back validation {}/{}'.format(index, len(manifest['outputs'])), flush=True)
    if count != manifest['security_days'] or minutes != manifest['minutes']:
        raise ValueError('annual aggregate coverage differs')
    for code, digest in manifest['factor_hashes'].items():
        job.check()
        if sha(job.paths['factor_dir'] / (code + '.csv')) != digest:
            raise ValueError('annual historical factors changed')
    for evidence in manifest['dependencies']:
        job.check()
        if sha(Path(evidence['path'])) != evidence['sha256']:
            raise ValueError('annual dependency changed')
    return {'status': 'full_year_source_pass', 'year': year, 'files': len(manifest['outputs']),
            'source_securities': manifest['source_securities'], 'security_days': count,
            'minutes': minutes, 'source_price_replay_pass': True,
            'source_volume_amount_pass': True, 'output_readback_hashes_pass': True,
            'supplier_differences': manifest['supplier_differences'],
            'missing_daily_metadata': manifest['missing_daily_metadata'],
            'missing_daily_basic': manifest['missing_daily_basic'],
            'provider_parity_pass': manifest['supplier_differences'] == 0 and
                                    manifest['missing_daily_metadata'] == 0}


def build_year(job, year):
    """Bulk-enrich, stream ZIP members, independently verify, atomically publish."""
    if not job.c['approval']['sample_manually_accepted'] or not job.c['approval']['feature_coverage_accepted']:
        raise RuntimeError('Manual sample and feature-coverage acceptance are required in local configuration')
    if year not in job.years():
        raise ValueError('year outside configured scope')
    settings = job.c['annual']
    if settings['supplier_difference_policy'] not in ('block', 'report_source_preserved'):
        raise ValueError('unknown supplier difference policy')
    sample_acceptance = json.loads((job.reports / (str(job.c['end_year'])+'-sample') /
                                   'acceptance.json').read_text(encoding='utf-8'))
    source_amount_pass = (sample_acceptance.get('source_volume_amount_exact_pass') or
                          (sample_acceptance.get('source_volume_exact_pass') and
                           sample_acceptance.get('amount_rounding_pass')))
    if not (sample_acceptance.get('price_transform_pass') and
            sample_acceptance.get('price_replay_pass') and source_amount_pass):
        raise RuntimeError('sample arithmetic/conservation has not passed')
    if settings['supplier_difference_policy'] == 'block' and sample_acceptance['status'] != 'automatic_sample_pass':
        raise RuntimeError('sample supplier differences blocked by configured policy')
    for previous in range(job.c['end_year'], year, -1):
        prior = job.reports / str(previous) / 'acceptance.json'
        if not prior.is_file() or json.loads(prior.read_text(encoding='utf-8')).get('status') != 'full_year_source_pass':
            raise RuntimeError('descending order requires prior year acceptance')
    target = job.paths['output_root'] / str(year)
    if target.exists():
        raise FileExistsError('annual output already exists; validate it, do not append/overwrite')
    stage = target.with_name('.' + str(year) + '.staging-' + str(os.getpid()))
    if stage.exists():
        raise FileExistsError('annual staging already exists')
    anchors = job.anchors()
    with zipfile.ZipFile(job.archive(year)) as archive:
        entries = members(archive)
        missing = [c for c, _ in entries if c not in anchors or
                   not (job.paths['factor_dir'] / (c + '.csv')).is_file()]
        if missing:
            save(job.reports / str(year) / 'missing_factors.json', missing)
            raise ValueError('annual factors missing for {} source securities'.format(len(missing)))
        estimated = sum(m.file_size for _, m in entries) * settings['output_source_multiplier']
    if shutil.disk_usage(job.paths['output_root']).free < estimated + job.c['execution']['min_free_bytes']:
        raise RuntimeError('annual disk budget insufficient')
    report_dir = job.reports / str(year)
    report_dir.mkdir(parents=True, exist_ok=True)
    provider = AnnualMetadata(job, year)
    try:
        provider.prepare()
    except BaseException as error:
        save(report_dir / 'progress.json', {'phase': 'failed_preparing_metadata', 'pid': os.getpid(),
             'error_type': type(error).__name__, 'reason': str(error),
             'queries_completed': provider.completed, 'queries_total': provider.total_queries})
        raise
    job.annual_metadata = provider
    calendar = set(provider.dates)
    handles, outputs, factor_hashes = OrderedDict(), {}, {}
    stock_stats = []
    differences = missing_daily = missing_basic = total_days = total_minutes = 0
    difference_examples = []
    metadata_gaps = {}
    def write_gap_document():
        lines = ['# {} Tushare缺失与失败记录'.format(year), '',
            '随解析更新；缺失不等于0，也不表示无交易。行情源价格、量额和因子错误仍阻止发布。', '',
            '逐股票、交易日、接口/字段和状态见 tushare_metadata_gaps.csv。', '',
            '| 接口/字段及状态 | 受影响证券日数 |', '| --- | ---: |']
        lines.extend('| {} | {} |'.format(key, count) for key, count in sorted(metadata_gaps.items()))
        lines.extend(['', '交易日历供应商已校验：{}'.format(getattr(provider, 'calendar_verified', False)),
                      '当前已完成证券日：{}'.format(total_days), ''])
        path = report_dir / 'tushare-missing-data.md'
        temporary = path.with_suffix('.md.tmp')
        temporary.write_text('\n'.join(lines), encoding='utf-8')
        os.replace(temporary, path)
    stage.mkdir()
    started = time.monotonic()
    try:
        with zipfile.ZipFile(job.archive(year)) as archive, (report_dir / 'supplier_differences.csv').open(
                'w', encoding='utf-8-sig', newline='') as discrepancy_file, (
                report_dir / 'tushare_metadata_gaps.csv').open('w', encoding='utf-8-sig', newline='') as gap_file:
            writer = csv.writer(discrepancy_file)
            gap_writer = csv.writer(gap_file)
            gap_writer.writerow(['code', 'trade_date', 'interface_or_field', 'status'])
            writer.writerow(['code', 'date', 'field', 'source', 'supplier', 'difference', 'unit'])
            for stock_index, (code, member) in enumerate(entries, 1):
                job.check()
                factors = job.factor_series(code)
                factor_hashes[code] = sha(job.paths['factor_dir'] / (code + '.csv'))
                stock_days = stock_minutes = 0
                for date, raw in read_days(job, archive, member, year):
                    if date not in calendar or date not in factors:
                        raise ValueError('source date missing calendar/exact factor: {} {}'.format(code, date))
                    metadata, _ = daily_metadata(job, code, date)
                    gaps = [(api, status) for api, status in metadata.get('tushare_status', {}).items()
                            if status != 'available']
                    for api in ('daily', 'daily_basic'):
                        for field, value in metadata.get(api, {}).get('values', {}).items():
                            if value is None:
                                gaps.append((api+'.'+field, 'null_field'))
                    for api, status in gaps:
                        gap_writer.writerow([code, date, api, status])
                        key = api + ': ' + status
                        metadata_gaps[key] = metadata_gaps.get(key, 0) + 1
                    if any(group['status'] == 'request_failed' and
                           api not in settings.get('nonblocking_apis', [])
                           for api, group in metadata.get('training_features', {}).items()):
                        raise RuntimeError('annual feature request failed')
                    missing_daily += metadata['daily']['source'] == 'unavailable'
                    missing_basic += 'daily_basic' not in metadata
                    record, _ = legacy_record(job, code, date, raw, factors[date], anchors[code], metadata)
                    info = record[code.split('.')[0]]['i']
                    for field in info['daily_basic_coverage']['missing_source_fields']:
                        gap_writer.writerow([code, date, 'daily_basic.'+field, 'missing_field'])
                        key = 'daily_basic.'+field+': missing_field'
                        metadata_gaps[key] = metadata_gaps.get(key, 0) + 1
                    payload = json_text(record)
                    verify_annual_day(job, code, date, raw, payload, factors[date], anchors[code])
                    name = 'hs_quant_base_' + date + '.json'
                    if name not in handles:
                        if len(handles) >= job.c['execution']['max_open_files'] - 4:
                            _, old = handles.popitem(last=False)
                            old.close()
                        handles[name] = (stage / name).open('a', encoding='utf-8', newline='\n',
                                                          buffering=65536)
                    handles.move_to_end(name)
                    handles[name].write(payload + '\n')
                    state = outputs.setdefault(name, {'hash': hashlib.sha256(), 'security_days': 0, 'minutes': 0})
                    state['hash'].update((payload + '\n').encode('utf-8'))
                    state['security_days'] += 1
                    state['minutes'] += len(raw)
                    stock_days += 1
                    stock_minutes += len(raw)
                    supplier = metadata['daily']['values']
                    observed = {'open': raw[0][1], 'high': max(r[2] for r in raw),
                                'low': min(r[3] for r in raw), 'close': raw[-1][4],
                                'vol': sum((r[5] for r in raw), Decimal(0)),
                                'amount': sum((r[6] for r in raw), Decimal(0))}
                    for field, value in observed.items():
                        if supplier.get(field) is None:
                            continue
                        reference = Decimal(str(supplier[field])) * (100 if field == 'vol' else 1000 if field == 'amount' else 1)
                        tolerance = Decimal(job.c['supplier_volume_tolerance'] if field == 'vol' else
                            job.c['supplier_amount_tolerance'] if field == 'amount' else job.c['supplier_price_tolerance'])
                        if abs(value-reference) > tolerance:
                            differences += 1
                            writer.writerow([code, date, field, value, reference, value-reference,
                                             'shares' if field == 'vol' else 'CNY'])
                            if len(difference_examples) < settings['max_difference_examples']:
                                difference_examples.append({'code': code, 'date': date, 'field': field,
                                                            'source': value, 'supplier': reference})
                    total_days += 1
                    total_minutes += len(raw)
                if not stock_days:
                    raise ValueError('empty source security: ' + code)
                stock_stats.append({'code': code, 'days': stock_days, 'minutes': stock_minutes})
                gap_file.flush()
                write_gap_document()
                if shutil.disk_usage(stage).free < job.c['execution']['min_free_bytes']:
                    raise RuntimeError('annual disk reserve reached')
                if working_set_bytes() > settings['max_memory_bytes']:
                    raise RuntimeError('annual process memory bound reached')
                elapsed = time.monotonic() - started
                progress = {'phase': 'parsing', 'year': year, 'pid': os.getpid(),
                    'securities_completed': stock_index, 'securities_total': len(entries),
                    'security_days': total_days, 'minutes': total_minutes, 'last_code': code,
                    'elapsed_seconds': int(elapsed), 'supplier_differences': differences,
                    'missing_daily_metadata': missing_daily, 'missing_daily_basic': missing_basic,
                    'staging': str(stage), 'target': str(target)}
                save(report_dir / 'progress.json', progress)
                print('Annual parsed {}/{}: {} days={} minutes={}'.format(
                    stock_index, len(entries), code, total_days, total_minutes), flush=True)
        for handle in handles.values():
            handle.close()
        handles.clear()
        if differences and settings['supplier_difference_policy'] == 'block':
            raise RuntimeError('annual supplier differences blocked by configured policy')
        manifest = {'year': year, 'source': str(job.archive(year)),
            'pipeline_sha256': PIPELINE_SHA256,
            'task_config_sha256': hashlib.sha256(json_text(job.c).encode('utf-8')).hexdigest(),
            'source_sha256': sha(job.archive(year)),
            'latest_factor_sha256': sha(job.paths['latest_factor_file']),
            'source_securities': len(entries), 'source_security_stats': stock_stats,
            'security_days': total_days, 'minutes': total_minutes,
            'supplier_differences': differences, 'supplier_difference_examples': difference_examples,
            'supplier_difference_policy': settings['supplier_difference_policy'],
            'missing_daily_metadata': missing_daily, 'missing_daily_basic': missing_basic,
            'tushare_metadata_gaps': metadata_gaps,
            'source_arithmetic_checked': True, 'adjustment_basis': 'daily_adj_divided_by_latest_adj',
            'outputs': {name: {'sha256': state['hash'].hexdigest(),
                       'security_days': state['security_days'], 'minutes': state['minutes']}
                        for name, state in outputs.items()}, 'factor_hashes': factor_hashes,
            'dependencies': list(provider.dependencies.values())}
        save(report_dir / 'manifest.json', manifest)
        accepted = validate_year(job, year, stage, manifest)
        os.replace(stage, target)
        save(report_dir / 'acceptance.json', accepted)
        save(report_dir / 'progress.json', dict(accepted, phase='complete', pid=os.getpid(), target=str(target)))
        return accepted
    except BaseException as error:
        write_gap_document()
        for handle in handles.values():
            handle.close()
        save(report_dir / 'progress.json', {'phase': 'failed', 'pid': os.getpid(),
             'error_type': type(error).__name__, 'reason': str(error),
             'security_days': total_days, 'minutes': total_minutes, 'last_code': code if stock_stats else None})
        # Only our explicitly named staging path under the configured output root.
        if (stage.parent.resolve() == job.paths['output_root'].resolve() and
                stage.name == '.' + str(year) + '.staging-' + str(os.getpid()) and stage.exists()):
            shutil.rmtree(stage)
        raise
    finally:
        del job.annual_metadata






def legacy_record(job, code, date, raw, factor, anchor, metadata):
    with localcontext() as context:
        context.prec = job.c['precision']
        weight = factor / anchor
    path = job.paths.get('latest_factor_file', job.paths['anchor_file'])
    record = legacy_transform_record(job, code, date, raw, factor, anchor, metadata,
                                     weight, Decimal(0))
    lineage = getattr(job, 'prepared_factor_manifest', {}).get('codes', {}).get(code, {})
    record[code.split('.')[0]]['i'].update({
        'adjustment_anchor_date': job.c['anchor_date'],
        'latest_adj_factor_date': lineage.get('factor_date', job.c['anchor_date']),
        'latest_adj_factor_source': lineage.get('source', 'dated_snapshot')})
    return record, {'path': str(path), 'sha256': cached_sha(job, path)}


def legacy_transform_record(job, code, date, raw, factor, anchor, metadata, weight, offset):
    """The original {code: {i,d,code,name}} contract; d has the original 11 columns."""
    info = {'name': '', 'industry_name': None, 'total_mv': None, 'circ_mv': None,
            'pe_ttm': None, 'pb_mrq': None, 'schema_version': 3,
            'metadata_source': 'tushare.daily_basic', 'turnover_pct': None}
    market = code.rsplit('.', 1)[1]
    info.update({'name': '', 'trade_date': date, 'exchange': {'SH': 'SSE', 'SZ': 'SZSE', 'BJ': 'BSE'}[market], 'market': market,
                 'feature_frequency': 'daily', 'feature_cutoff': 'after_close',
                 'schema_version': 3, 'front_adjusted': True,
                 'units': {'price': 'CNY', 'minute_volume': 'lot_100_shares',
                           'minute_amount': 'CNY_10000', 'daily_volume': 'lot_100_shares',
                           'daily_amount': 'CNY_10000', 'market_value': 'CNY_100000000',
                           'share_capital': 'shares_10000', 'turnover': 'percent'},
                 'adjustment_basis': 'daily_adj_divided_by_latest_adj',
                 'adjustment_basis_uses_future_actions': True,
                 'adjustment_weight': weight, 'adjustment_offset': offset,
                 'adj_factor': factor, 'latest_adj_factor': anchor,
                 'sector_list': None, 'metadata_source': 'tushare.daily_basic',
                 'daily_basic_available': 'daily_basic' in metadata,
                 'metadata_as_of_date': date, 'name_as_of_date': '', 'industry_as_of_date': '',
                 'name_source': '', 'industry_source': '', 'industry_name': None,
                 'sector_list_as_of_date': '', 'sector_list_source': ''})
    historical_name = metadata.get('historical_name')
    if 'tushare_status' in metadata:
        info['tushare_status'] = metadata['tushare_status']
    if 'historical_name_status' in metadata:
        info['historical_name_status'] = metadata['historical_name_status']
    if historical_name:
        info.update({'name': historical_name['name'], 'name_as_of_date': historical_name['start_date'],
                     'name_source': 'tushare.namechange'})
    industry = metadata.get('historical_industry')
    if industry:
        info.update({'industry_name': industry['l1_name'], 'industry_as_of_date': industry['in_date'],
                     'industry_source': 'tushare.index_member_all:SW',
                     'sector_list': ['SW{}:{}'.format(level, industry['l{}_name'.format(level)])
                                     for level in (2, 3) if industry.get('l{}_name'.format(level))],
                     'sector_list_as_of_date': industry['in_date'],
                     'sector_list_source': 'tushare.index_member_all:SW',
                     'sector_list_scope': 'dated_SW_industry_only; historical concept/regional memberships unverified'})
    reference = metadata.get('local_reference')
    if reference:
        if not historical_name and reference.get('name'):
            info.update({'name': reference['name'], 'name_as_of_date': reference['name_date'],
                         'name_source': reference['name_source']})
        if not industry and reference.get('industry_name'):
            info.update({'industry_name': reference['industry_name'],
                         'industry_as_of_date': reference['industry_date'],
                         'industry_source': reference['industry_source']})
        if not industry and reference.get('sector_list'):
            info.update({'sector_list': reference['sector_list'],
                         'sector_list_as_of_date': reference['sector_list_date'],
                         'sector_list_source': reference['sector_list_source'],
                         'sector_list_scope': 'local_reference_snapshot; not_point_in_time'})
        info['basic_metadata_status'] = 'local_snapshot_not_point_in_time'
    else:
        info['basic_metadata_status'] = 'historical_provider_unavailable'
    if 'training_features' in metadata:
        info['features'] = metadata['training_features']
        info['features_schema_version'] = 2
    minutes = []
    previous = None
    with localcontext() as ctx:
        ctx.prec = job.c['precision']
        basic = metadata.get('daily_basic', {}).get('values', {})
        float_shares = Decimal(str(basic['float_share'])) * 10000 if basic.get('float_share') is not None else None
        if float_shares is not None and float_shares <= 0:
            raise ValueError('invalid dated circulating shares')
        for row in raw:
            o, h, low, close = (x * weight + offset for x in row[1:5])
            delta = close - previous if previous is not None else Decimal(0)
            pct = delta / abs(previous) * 100 if previous else Decimal(0)
            minute_turnover = row[5] / float_shares * 100 if float_shares else None
            minutes.append([date + row[0].replace(':', '') + '00', o, close, h, low,
                            row[5] / 100, row[6] / 10000, abs(h-low), pct, delta, minute_turnover])
            previous = close
        vol = sum((r[5] for r in raw), Decimal(0))
        amount = sum((r[6] for r in raw), Decimal(0))
        daily = metadata['daily']['values']
        preclose = (Decimal(str(daily['pre_close'])) * weight + offset
                    if daily.get('pre_close') is not None else None)
        info.update({'bar_open': minutes[0][1], 'bar_close': minutes[-1][2],
                     'bar_high': max(r[3] for r in minutes), 'bar_low': min(r[4] for r in minutes),
                     'daily_volume': vol / 100, 'daily_amount': amount / 10000, 'pre_close': preclose,
                     'daily_pct_chg': (minutes[-1][2] - preclose) / abs(preclose) * 100 if preclose else None,
                     'amplitude_pct': (max(r[3] for r in minutes)-min(r[4] for r in minutes)) / abs(preclose) * 100 if preclose else None,
                     'vwap': (amount / vol) * weight + offset if vol else None,
                     'turnover_source': 'dated_daily_basic' if 'daily_basic' in metadata else 'unavailable'})
        mapping = {'turnover_pct': 'turnover_rate', 'turnover_free_pct': 'turnover_rate_f',
                   'volume_ratio': 'volume_ratio', 'pe': 'pe', 'pe_ttm': 'pe_ttm',
                   'pb_mrq': 'pb', 'ps': 'ps', 'ps_ttm': 'ps_ttm',
                   'dividend_yield_pct': 'dv_ratio', 'dividend_yield_ttm_pct': 'dv_ttm'}
        for target, source in mapping.items():
            info[target] = basic.get(source)
        for field in ('total_mv', 'circ_mv'):
            info[field] = Decimal(str(basic[field])) / 10000 if basic.get(field) is not None else None
        for field in ('total_share', 'float_share', 'free_share'):
            info[field] = basic.get(field)
        expected_basic = {'ts_code', 'trade_date', 'close', *mapping.values(),
                          'total_mv', 'circ_mv', 'total_share', 'float_share', 'free_share'}
        info['daily_basic_coverage'] = {'source_fields': sorted(basic),
                'missing_source_fields': sorted(expected_basic-set(basic)),
                'intentionally_not_duplicated': ['ts_code', 'trade_date', 'close'],
                'unmapped_source_fields': sorted(set(basic)-expected_basic)}
        info['metadata_source'] = 'tushare.daily_basic' if 'daily_basic' in metadata else 'unavailable'
        info['daily_basic_available'] = 'daily_basic' in metadata
        digits = job.c.get('output_precision', {})
        def rounded(value, category, default):
            return value.quantize(Decimal(1).scaleb(-digits.get(category, default)), rounding=ROUND_HALF_UP) if value is not None else None
        for field in ('daily_pct_chg', 'amplitude_pct', 'turnover_pct', 'turnover_free_pct',
                      'dividend_yield_pct', 'dividend_yield_ttm_pct'):
            info[field] = rounded(Decimal(str(info[field])), 'percent', 4) if info.get(field) is not None else None
        for field in ('pe', 'pe_ttm', 'pb_mrq', 'ps', 'ps_ttm', 'volume_ratio'):
            info[field] = rounded(Decimal(str(info[field])), 'valuation', 4) if info.get(field) is not None else None
        for field in ('total_mv', 'circ_mv'):
            info[field] = rounded(info[field], 'market_value', 4)
        for field in ('bar_open', 'bar_close', 'bar_high', 'bar_low', 'pre_close', 'vwap'):
            info[field] = rounded(info[field], 'price', 28)
        for field in ('adjustment_weight', 'adjustment_offset', 'adj_factor', 'latest_adj_factor'):
            info[field] = rounded(info[field], 'adjustment', 28)
        for field in ('total_share', 'float_share', 'free_share'):
            info[field] = rounded(Decimal(str(info[field])), 'share_capital', 4) if info[field] is not None else None
        info['daily_volume'] = rounded(info['daily_volume'], 'volume', 18)
        for row in minutes:
            for index in (1, 2, 3, 4, 7, 9):
                row[index] = rounded(row[index], 'price', 28)
            row[5] = rounded(row[5], 'volume', 18)
            row[8] = rounded(row[8], 'percent', 4)
            row[10] = rounded(row[10], 'percent', 4)
            row[6] = rounded(row[6], 'amount_wan', 8)
        info['daily_amount'] = rounded(info['daily_amount'], 'amount_wan', 8)
        for source, row in zip(raw, minutes):
            for source_index, output_index in ((1, 1), (2, 3), (3, 4), (4, 2)):
                replay = (row[output_index] - info['adjustment_offset']) / info['adjustment_weight']
                expected_price = quantized(source[source_index] * weight + offset,
                                           decimal_places(job, 'price', 4))
                if (row[output_index] != expected_price or
                        abs(replay - source[source_index]) > replay_rounding_bound(
                            job, source[source_index], info['adjustment_weight'])):
                    raise ValueError('configured decimal caps exceed raw price replay tolerance')
        # Final fail-closed guard: a future numeric field cannot bypass the cap.
        def check_caps(value):
            if isinstance(value, dict):
                for child in value.values():
                    check_caps(child)
            elif isinstance(value, list):
                for child in value:
                    check_caps(child)
            elif isinstance(value, float):
                raise ValueError('binary float in quant output')
            elif isinstance(value, Decimal) and (not value.is_finite() or
                    -value.as_tuple().exponent > max(digits.values(), default=28)):
                raise ValueError('output decimal exceeds configured maximum')
        check_caps(info)
        check_caps(minutes)
    return {code.split('.')[0]: {'i': info, 'd': minutes, 'code': code, 'name': info['name']}}


def budget(job):
    """Conservative sample extrapolation, explicitly not a guaranteed upper bound."""
    target = job.paths['output_root'] / (str(job.c['end_year']) + '-sample')
    manifest = json.loads((job.reports / (str(job.c['end_year']) + '-sample') / 'manifest.json').read_text(encoding='utf-8'))
    wanted = {(c, d) for c, d in manifest['samples']}
    source_bytes = 0
    count = 0
    with zipfile.ZipFile(job.archive(job.c['end_year'])) as archive:
        for code, member in members(archive):
            if code not in {c for c, _ in wanted}:
                continue
            with archive.open(member) as source:
                source.readline()
                for row in source:
                    if (code, row[:10].decode('ascii').replace('-', '')) in wanted:
                        source_bytes += len(row)
                        count += 1
    if not count or not source_bytes:
        raise ValueError('budget sample has no source rows')
    output_bytes = sum(p.stat().st_size for p in target.glob('hs_quant_base_*.json'))
    with localcontext() as ctx:
        ctx.prec = 28
        expansion = Decimal(output_bytes) / source_bytes
        years = []
        for year in job.years():
            job.check()
            with zipfile.ZipFile(job.archive(year)) as archive:
                raw_bytes = sum(i.file_size for _, i in members(archive))
            estimated = int(Decimal(raw_bytes) * expansion * Decimal(job.c['disk_safety_multiplier']))
            years.append({'year': year, 'source_bytes': raw_bytes, 'estimated_output_bytes': estimated})
    free = shutil.disk_usage(job.paths['output_root']).free
    total = sum(x['estimated_output_bytes'] for x in years)
    result = {'status': 'budget_preflight_pass' if total + job.c['execution']['min_free_bytes'] <= free else 'blocked_disk_budget',
              'sample_minutes': count, 'sample_source_bytes': source_bytes, 'sample_output_bytes': output_bytes,
              'output_source_expansion': expansion, 'safety_multiplier': job.c['disk_safety_multiplier'],
              'free_bytes': free, 'required_estimated_bytes': total,
              'reserve_bytes': job.c['execution']['min_free_bytes'], 'years': years,
              'assumption': 'sample extrapolation only; feature growth/cache requires additional checks',
              'full_run_approved': False}
    save(job.reports / 'disk_budget.json', result)
    return result


def sample(job, year, refresh=False):
    if year != job.c['end_year']:
        raise ValueError('initial sample must use latest configured year')
    target = job.paths['output_root'] / (str(year) + '-sample')
    if target.exists() and not refresh:
        raise FileExistsError('sample output exists; validate or choose a new configured destination')
    if target.exists() and refresh:
        old_path = target / 'manifest.json'
        if not old_path.is_file():
            old_path = job.reports / (str(year) + '-sample') / 'manifest.json'
        old = json.loads(old_path.read_text(encoding='utf-8'))
        hashes = old.get('outputs', {'minutes.jsonl': old.get('output_sha256')})
        if (old['source'] != str(job.archive(year)) or
                any(sha(target / name) != digest for name, digest in hashes.items()) or
                {p.name for p in target.iterdir()} != set(hashes)):
            raise ValueError('cannot refresh unrecognized or modified sample')
    stage = target.with_name(target.name + '.staging-' + str(os.getpid()))
    if stage.exists():
        raise FileExistsError('staging exists')
    if shutil.disk_usage(job.paths['output_root'].parent).free < job.c['execution']['min_free_bytes']:
        raise RuntimeError('disk reserve requirement failed')
    anchors = job.anchors()
    requested = {(s['code'], d) for s in job.c['samples'] for d in s['dates']}
    found = set()
    evidence = {}
    if job.c['features'].get('local_metadata_reference_file'):
        job.local_basic_metadata, local_evidence = local_basic_metadata(
            job, {code for code, _ in requested})
    else:
        job.local_basic_metadata, local_evidence = {}, []
    evidence.update({item['path']: item for item in local_evidence})
    stage.mkdir(parents=True)
    try:
        with zipfile.ZipFile(job.archive(year)) as archive:
            for code, member in members(archive):
                if code not in {s for s, _ in requested}:
                    continue
                if code not in anchors:
                    raise ValueError('sample anchor missing: ' + code)
                factors = job.factor_series(code)
                # Scan the selected security's full member to EOF so CRC/order/year are checked.
                for date, raw in read_days(job, archive, member, year):
                    if (code, date) not in requested:
                        continue
                    if date not in factors:
                        raise ValueError('exact factor missing: {} {}'.format(code, date))
                    metadata, dependencies = daily_metadata(job, code, date)
                    for item in dependencies:
                        evidence[item['path']] = item
                    record, action_evidence = legacy_record(job, code, date, raw, factors[date], anchors[code], metadata)
                    evidence[action_evidence['path']] = {'path': action_evidence['path'], 'sha256': action_evidence['sha256']}
                    with (stage / ('hs_quant_base_' + date + '.json')).open('a', encoding='utf-8', newline='\n') as output:
                        output.write(json_text(record) + '\n')
                    found.add((code, date))
                print('Sampled and CRC-checked ' + code, flush=True)
        if found != requested:
            raise ValueError('sample dates unavailable: ' + repr(sorted(requested - found)))
        save(stage / 'manifest.json', {'schema_version': 1, 'status': 'awaiting_independent_acceptance',
             'year': year, 'samples': sorted(found), 'source': str(job.archive(year)),
             'source_sha256': sha(job.archive(year)), 'anchor_sha256': sha(job.paths['anchor_file']),
             'factor_files': [{'code': code, 'sha256': sha(job.paths['factor_dir'] / (code + '.csv'))}
                              for code in sorted({c for c, _ in found})],
             'dependencies': list(evidence.values()),
             'outputs': {p.name: sha(p) for p in sorted(stage.glob('hs_quant_base_*.json'))},
             'precision': job.c['precision'], 'raw_price_tolerance': job.c['raw_price_tolerance'],
             'metadata_mode': 'local_reference_only_tushare_deferred',
             'adjustment_method': 'daily_adj_divided_by_latest_adj', 'format': 'legacy_i_d_11cols_volume_hands',
             'sample_only': True, 'manual_approval': False})
        if target.exists():
            # Refresh only our hash-verified sample, one data file; diagnostics live elsewhere.
            for path in sorted(stage.iterdir()):
                os.replace(path, target / path.name)
            new_names = {'hs_quant_base_' + d + '.json' for _, d in found}
            for name in hashes:
                if name not in new_names:
                    (target / name).unlink()
            stage.rmdir()
        else:
            os.replace(stage, target)
        report_target = job.reports / (str(year) + '-sample')
        report_target.mkdir(parents=True, exist_ok=True)
        for name in ('manifest.json', 'acceptance.json', 'human_comparison.csv', 'daily_comparison.csv'):
            path = target / name
            if path.is_file():
                os.replace(path, report_target / name)
        rows_count = len(found)
        source_total = 0
        with zipfile.ZipFile(job.archive(year)) as sizing_archive:
            source_total = sum(info.file_size for _, info in members(sizing_archive))
        # Use actual selected source rows, not compressed ZIP bytes, for size expansion.
        sample_minutes = 0
        data_files = sorted(target.glob('hs_quant_base_*.json'))
        for data_path in data_files:
            with data_path.open(encoding='utf-8') as result_file:
                for line in result_file:
                    sample_minutes += len(next(iter(json.loads(line).values()))['d'])
        bytes_per_minute = Decimal(sum(p.stat().st_size for p in data_files)) / sample_minutes
        save(job.reports / 'disk_budget.json', {'sample_year': year, 'sample_days': rows_count,
             'sample_minutes': sample_minutes, 'output_bytes_per_minute': bytes_per_minute,
             'source_year_uncompressed_bytes': source_total,
             'free_bytes': shutil.disk_usage(target).free,
             'status': 'estimate_pending_full_source_minute_count',
             'full_run_approved': False,
             'note': 'Not a certified total forecast; sample size and dependency cache must be included before full run.'})
        return {'sample_dir': str(target), 'security_days': len(found), 'status': 'awaiting_validation'}
    except BaseException:
        if stage.exists():
            shutil.rmtree(stage)
        raise


def validate_sample(job, year):
    """Independent arithmetic: division identities, source rows and supplier daily checks."""
    target = job.paths['output_root'] / (str(year) + '-sample')
    manifest = json.loads((job.reports / (str(year) + '-sample') / 'manifest.json').read_text(encoding='utf-8'))
    if sha(job.archive(year)) != manifest['source_sha256'] or sha(job.paths['anchor_file']) != manifest['anchor_sha256']:
        raise ValueError('validation inputs changed')
    for item in manifest['dependencies']:
        if sha(Path(item['path'])) != item['sha256']:
            raise ValueError('feature cache changed')
    for item in manifest['factor_files']:
        if sha(job.paths['factor_dir'] / (item['code'] + '.csv')) != item['sha256']:
            raise ValueError('historical factor changed')
    paths = sorted(target.glob('hs_quant_base_*.json'))
    if {p.name for p in paths} != set(manifest['outputs']):
        raise ValueError('output daily file coverage mismatch')
    output = {}
    for path in paths:
        if sha(path) != manifest['outputs'][path.name]:
            raise ValueError('output hash mismatch')
        with path.open(encoding='utf-8') as source:
            for line in source:
                wrapped = json.loads(line, parse_float=Decimal, parse_int=Decimal)
                if len(wrapped) != 1:
                    raise ValueError('legacy JSONL line must have exactly one security key')
                symbol, data = next(iter(wrapped.items()))
                code = data['code']
                info = data['i']
                if symbol != code.split('.')[0] or path.name != 'hs_quant_base_' + info['trade_date'] + '.json':
                    raise ValueError('legacy symbol/date/file mismatch')
                if any(len(row) != 11 for row in data['d']):
                    raise ValueError('legacy minute row width mismatch')
                record = {'code': code, 'trade_date': info['trade_date'],
                          'adjustment': {'ratio': info['adjustment_weight'], 'offset': info['adjustment_offset']},
                          'minutes': [[r[0][8:10]+':'+r[0][10:12], r[1], r[3], r[4], r[2], r[5] * 100, r[6] * 10000] for r in data['d']],
                          'daily': {'volume_shares': info['daily_volume'] * 100, 'amount_yuan': info['daily_amount'] * 10000},
                          'minute_turnover': [row[10] for row in data['d']]}
                if 'xt_bk' in info or 'daily_close' in info or 'industry_level1' in info:
                    raise ValueError('removed or duplicated metadata field')
                if info.get('schema_version') != 3:
                    raise ValueError('unexpected output unit schema')
                if manifest.get('metadata_mode') != 'local_reference_only_tushare_deferred':
                    cached, _ = api_request(job, 'daily', {'ts_code': code, 'trade_date': info['trade_date']})
                    record['metadata'] = {'daily': {'values': api_rows(cached)[0]}}
                key = (record['code'], record['trade_date'])
                if key in output:
                    raise ValueError('duplicate output security day')
                output[key] = record
    expected = {(c, d) for c, d in manifest['samples']}
    if set(output) != expected:
        raise ValueError('output sample coverage differs from manifest')
    discrepancies = []
    minutes = 0
    comparisons = []
    daily_comparisons = []
    largest_replay_error = Decimal(0)
    with zipfile.ZipFile(job.archive(year)) as archive, localcontext() as ctx:
        ctx.prec = job.c['precision'] + 16
        # Independent CSV reading, not read_days/make_record.
        for code, member in members(archive):
            selected = {d for c, d in expected if c == code}
            if not selected:
                continue
            with (job.paths['factor_dir'] / (code + '.csv')).open(encoding='utf-8-sig', newline='') as factors_file:
                factor_map = {r['date']: Decimal(r['adj_factor']) for r in csv.DictReader(factors_file)}
            latest_path = job.paths.get('latest_factor_file')
            if latest_path is not None:
                anchor = json.loads(latest_path.read_text(encoding='utf-8'), parse_float=Decimal)[code]
            else:
                with job.paths['anchor_file'].open(encoding=job.c['anchor_encoding'], newline='') as anchor_file:
                    anchor = next(Decimal(r['adj_factor']) for r in csv.DictReader(anchor_file) if r['code'] == code)
            source_days = {d: [] for d in selected}
            with archive.open(member) as raw, io.TextIOWrapper(raw, encoding=job.c['source_encoding'], newline='') as source:
                for row in csv.DictReader(source):
                    date = row['trade_time'][:10].replace('-', '')
                    if date in selected:
                        source_days[date].append(row)
            for date in sorted(selected):
                rec = output[(code, date)]
                rows = source_days[date]
                if len(rows) != len(rec['minutes']):
                    raise ValueError('minute coverage differs')
                ratio = rec['adjustment']['ratio']
                offset = rec['adjustment']['offset']
                factor = factor_map[date]
                expected_ratio = quantized(factor / anchor, decimal_places(job, 'adjustment', 16))
                if abs(ratio - expected_ratio) > Decimal(job.c['ratio_tolerance']) or offset != 0:
                    raise ValueError('output does not use historical/latest factor ratio')
                max_replay = Decimal(0)
                basic_rows = []
                if manifest.get('metadata_mode') != 'local_reference_only_tushare_deferred':
                    daily_basic_cache, _ = api_request(job, 'daily_basic', {'ts_code': code, 'trade_date': date})
                    basic_rows = api_rows(daily_basic_cache)
                float_shares = (Decimal(str(basic_rows[0]['float_share'])) * 10000
                                if basic_rows and basic_rows[0].get('float_share') is not None else None)
                for index, (src, dst) in enumerate(zip(rows, rec['minutes'])):
                    if src['trade_time'][11:16] != dst[0]:
                        raise ValueError('minute timestamp differs')
                    for col, field in enumerate(FIELDS[:4], 1):
                        raw_price = Decimal(src[field])
                        expected_price = quantized(raw_price * factor / anchor,
                                                   decimal_places(job, 'price', 4))
                        error = abs(dst[col] - expected_price)
                        replay_error = abs((dst[col] - offset) / ratio - raw_price)
                        if (error != 0 or replay_error > replay_rounding_bound(job, raw_price, ratio)):
                            raise ValueError('price transformation/replay error')
                        max_replay = max(max_replay, replay_error)
                        largest_replay_error = max(largest_replay_error, replay_error)
                    if (dst[5] != Decimal(src['vol']) or
                            abs(dst[6] - Decimal(src['amount'])) >
                            amount_rounding_tolerance(job)):
                        raise ValueError('raw volume/amount changed')
                    expected_turnover = Decimal(src['vol']) / float_shares * 100 if float_shares else None
                    actual_turnover = rec['minute_turnover'][index]
                    if expected_turnover is None:
                        if actual_turnover is not None:
                            raise ValueError('unjustified minute turnover')
                    elif actual_turnover is None or actual_turnover != expected_turnover.quantize(Decimal(1).scaleb(-job.c.get('output_precision', {}).get('percent', 4)), rounding=ROUND_HALF_UP):
                        raise ValueError('minute turnover differs from dated float shares')
                    minutes += 1
                    if index in (0, len(rows)-1):
                        comparisons.append({'code': code, 'date': date, 'time': dst[0],
                            'raw_close': src['close'], 'factor': str(factor), 'anchor': str(anchor),
                            'ratio': str(ratio), 'offset': str(offset), 'qfq_close': str(dst[4]), 'replay_close': str((dst[4]-offset)/ratio),
                            'raw_volume': src['vol'], 'raw_amount': src['amount']})
                vol = sum((Decimal(r['vol']) for r in rows), Decimal(0))
                amount = sum((Decimal(r['amount']) for r in rows), Decimal(0))
                if (rec['daily']['volume_shares'] != vol or
                        abs(rec['daily']['amount_yuan'] - amount) >
                        amount_rounding_tolerance(job)):
                    raise ValueError('daily sums differ')
                if manifest.get('metadata_mode') != 'local_reference_only_tushare_deferred':
                    daily = rec['metadata']['daily']['values']
                    cached, _ = api_request(job, 'daily', {'ts_code': code, 'trade_date': date})
                    cached_rows = api_rows(cached)
                    if len(cached_rows) != 1 or daily != cached_rows[0]:
                        raise ValueError('embedded daily metadata differs from cached response')
                    observed = {'open': Decimal(rows[0]['open']), 'high': max(Decimal(r['high']) for r in rows),
                                'low': min(Decimal(r['low']) for r in rows), 'close': Decimal(rows[-1]['close']),
                                'vol': vol, 'amount': amount}
                    for field, value in observed.items():
                        supplier = Decimal(str(daily[field])) * (Decimal(100) if field == 'vol' else Decimal(1000) if field == 'amount' else Decimal(1))
                        diff = value - supplier
                        tolerance = Decimal(job.c['supplier_price_tolerance'] if field in FIELDS[:4] else job.c['supplier_volume_tolerance'] if field == 'vol' else job.c['supplier_amount_tolerance'])
                        daily_comparisons.append({'code': code, 'date': date, 'field': field,
                                                  'source': value, 'supplier': supplier, 'difference': diff,
                                                  'unit': 'shares' if field == 'vol' else 'yuan',
                                                  'within_tolerance': abs(diff) <= tolerance})
                        if abs(diff) > tolerance:
                            discrepancies.append({'code': code, 'date': date, 'field': field,
                                'source': value, 'supplier': supplier, 'difference': diff, 'status': 'unexplained'})
    report = {'status': 'blocked_source_differences' if discrepancies else 'automatic_sample_pass',
              'security_days': len(output), 'minutes': minutes, 'discrepancies': discrepancies,
              'price_transform_pass': True, 'price_replay_pass': True,
              'source_volume_exact_pass': True, 'amount_rounding_pass': True,
              'source_volume_amount_exact_pass': False,
              'price_tolerance': 'configured_output_rounding_bound',
              'max_raw_price_replay_error': largest_replay_error,
              'supplier_parity_verified': manifest.get('metadata_mode') != 'local_reference_only_tushare_deferred',
              'metadata_mode': manifest.get('metadata_mode', 'tushare_cache_or_sample'),
              'manual_approval': False, 'full_year_ready': False}
    report_target = job.reports / (str(year) + '-sample')
    save(report_target / 'acceptance.json', report)
    save(job.reports / 'source_differences.json', report)
    with (report_target / 'human_comparison.csv').open('w', encoding='utf-8-sig', newline='') as target_file:
        writer = csv.DictWriter(target_file, fieldnames=list(comparisons[0]) if comparisons else
                                ['code', 'date', 'time', 'raw_close', 'factor', 'anchor', 'ratio', 'offset', 'qfq_close', 'replay_close', 'raw_volume', 'raw_amount'])
        writer.writeheader()
        writer.writerows(comparisons)
    with (report_target / 'daily_comparison.csv').open('w', encoding='utf-8-sig', newline='') as target_file:
        writer = csv.DictWriter(target_file, fieldnames=list(daily_comparisons[0]) if daily_comparisons else
                                ['code', 'date', 'field', 'source', 'supplier', 'difference', 'unit', 'within_tolerance'])
        writer.writeheader()
        writer.writerows(daily_comparisons)
    return report


def main(argv=None):
    p = argparse.ArgumentParser(prog='quant-etl minute-history')
    p.add_argument('command', choices=['prepare-factors', 'prepare-year', 'validate-year', 'inventory', 'features', 'sample', 'validate', 'budget', 'build', 'run'])
    p.add_argument('--config', type=Path, default=Path(__file__).resolve().parents[4] / 'config/quant_etl.toml')
    p.add_argument('--year', type=int)
    p.add_argument('--refresh-sample', action='store_true', help='Replace only a hash-verified existing sample')
    p.add_argument('--supervise', action='store_true', help='Run an owned child with a hard process-tree timeout')
    args = p.parse_args(argv)
    job = Job(args.config)
    if args.supervise:
        year = args.year or job.c['end_year']
        command = [sys.executable, '-u', '-m', 'modules', 'minute-history', args.command,
                   '--year', str(year), '--config', str(args.config.resolve())]
        if args.refresh_sample:
            command.append('--refresh-sample')
        child = subprocess.Popen(command)
        ownership = {'supervisor_pid': os.getpid(), 'worker_pid': child.pid,
                     'started_at': datetime.now(timezone.utc).isoformat(), 'command': command,
                     'timeout_seconds': job.c['execution']['max_runtime_seconds'] + 60}
        path = job.reports / str(year) / 'execution.json'
        save(path, dict(ownership, status='running'))
        try:
            result = child.wait(timeout=ownership['timeout_seconds'])
        except BaseException:
            if os.name == 'nt':
                subprocess.run(['taskkill', '/PID', str(child.pid), '/T', '/F'],
                               timeout=15, capture_output=True)
            else:
                child.kill()
            child.wait(timeout=15)
            save(path, dict(ownership, status='terminated', exit_code=124))
            raise
        save(path, dict(ownership, status='complete' if result == 0 else 'failed', exit_code=result,
                        finished_at=datetime.now(timezone.utc).isoformat()))
        return result
    if args.command == 'prepare-factors':
        result = prepare_factors(job)
    elif args.command == 'prepare-year':
        result = prepare_year(job, args.year or job.c['end_year'])
    elif args.command == 'inventory':
        result = inventory(job)
    elif args.command == 'features':
        result = features(job)
    elif args.command == 'sample':
        result = sample(job, args.year or job.c['end_year'], args.refresh_sample)
    elif args.command == 'validate':
        result = validate_sample(job, args.year or job.c['end_year'])
    elif args.command == 'budget':
        result = budget(job)
    elif args.command == 'build':
        result = build_year(job, args.year or job.c['end_year'])
    elif args.command == 'validate-year':
        result = validate_year(job, args.year or job.c['end_year'])
    else:
        result = {'years': []}
        for year in job.years():
            result['years'].append(build_year(job, year))
    print(json_text(result), flush=True)
    return 1 if result.get('status', '').startswith('blocked') else 0


if __name__ == '__main__':
    raise SystemExit(main())
