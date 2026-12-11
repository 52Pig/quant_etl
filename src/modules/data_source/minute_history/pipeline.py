"""Bounded ZIP-streaming minute ETL with exact decimal JSON and offline provenance."""
import argparse
import contextlib
import csv
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.request
import zipfile
import uuid
from collections import OrderedDict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone, timedelta
from decimal import Decimal, localcontext, ROUND_HALF_UP
from pathlib import Path
from threading import Event, Lock

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

from .point_in_time import minute_turnover, protect_record_metadata

POINT_IN_TIME_BASIS = 'daily_adj_divided_by_first_adj'
POST_CLOSE_FIELDS = frozenset({
    'bar_open', 'bar_close', 'bar_high', 'bar_low', 'daily_volume', 'daily_amount',
    'pre_close', 'daily_pct_chg', 'amplitude_pct', 'vwap', 'turnover_source',
    'turnover_pct', 'turnover_free_pct', 'volume_ratio', 'pe', 'pe_ttm', 'pb_mrq',
    'ps', 'ps_ttm', 'dividend_yield_pct', 'dividend_yield_ttm_pct', 'total_mv',
    'circ_mv', 'total_share', 'float_share', 'free_share', 'daily_basic_coverage',
    'daily_basic_available', 'metadata_source', 'tushare_status', 'features',
    'features_schema_version',
})

FIELDS = ('open', 'high', 'low', 'close', 'vol', 'amount')
CODE = re.compile(r'^[0-9]{6}\.(SH|SZ|BJ)$')


class ApiUnavailable(RuntimeError):
    """Bounded transport/provider failure; distinct from data-integrity errors."""


_API_REQUEST_LOCKS = {}
_API_REQUEST_LOCKS_GUARD = Lock()


PIPELINE_SHA256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
POINT_IN_TIME_RULES_SHA256 = hashlib.sha256(
    Path(__file__).with_name('point_in_time.py').read_bytes()).hexdigest()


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
    for attempt in range(5):
        try:
            os.replace(temp, path)
            return
        except PermissionError:
            if attempt == 4:
                raise
            time.sleep(0.2 * (attempt + 1))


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


def float32_half_ulp(value):
    """Return the IEEE-754 float32 rounding bound when value is on that grid."""
    try:
        packed = struct.pack('<f', float(value))
        bits = struct.unpack('<I', packed)[0]
        represented = Decimal.from_float(struct.unpack('<f', packed)[0])
    except (OverflowError, struct.error, ValueError):
        return None
    if represented != value:
        return None
    if bits == 0:
        return Decimal(0)
    lower = Decimal.from_float(struct.unpack('<f', struct.pack('<I', bits - 1))[0])
    upper = Decimal.from_float(struct.unpack('<f', struct.pack('<I', bits + 1))[0])
    return max(represented - lower, upper - represented) / 2


def volume_quantization_matches(rows, source_total, supplier_total, quantum=Decimal(100)):
    volumes = [Decimal(row['vol']) for row in rows]
    if not volumes or any(value % quantum for value in volumes):
        return False
    rounded_supplier = (supplier_total / quantum).quantize(Decimal(1), rounding=ROUND_HALF_UP) * quantum
    return rounded_supplier == source_total


def float32_amount_rounding_bound(rows, supplier_amount_raw, supplier_scale=Decimal(1000)):
    bounds = [float32_half_ulp(Decimal(row['amount'])) for row in rows]
    if not bounds or any(bound is None for bound in bounds):
        return None
    provider_value = Decimal(str(supplier_amount_raw))
    provider_quantum = Decimal(1).scaleb(provider_value.as_tuple().exponent) * supplier_scale
    return sum(bounds, Decimal(0)) + provider_quantum / 2


def local_basic_metadata(job, codes, require_all=True):
    """Read only the requested securities from configured local snapshots."""
    settings = job.c['features']
    reference_path = Path(settings['local_metadata_reference_file'])
    sectors_path = Path(settings['local_sector_reference_file'])
    wanted = set(codes)
    requested = set(wanted)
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
    if require_all and wanted:
        raise ValueError('local basic metadata missing requested securities: ' + ','.join(sorted(wanted)))
    if sectors_path.is_file():
        with sectors_path.open(encoding=settings.get('local_sector_encoding', 'utf-8')) as source:
            sectors = json.load(source)
        for code, row in sectors.items():
            if code not in requested or not isinstance(row, dict):
                continue
            reference = found.setdefault(code, {
                'name': None, 'industry_name': None, 'sector_list': None,
                'industry_source': '', 'industry_date': '', 'name_source': '',
                'name_date': '', 'sector_list_source': '', 'sector_list_date': ''})
            if not reference.get('name') and row.get('name'):
                reference.update({'name': row['name'], 'name_source': 'local_stock_base_info_snapshot',
                                  'name_date': settings['local_sector_reference_date']})
            boards = row.get('xt_bk')
            if not isinstance(boards, list):
                continue
            sector_list = []
            for level in (1, 2, 3):
                matches = [item[len('SW{}'.format(level)):].strip()
                           for item in boards if isinstance(item, str) and item.startswith('SW{}'.format(level))
                           and '加权' not in item]
                if level == 1 and matches:
                    reference['industry_name'] = matches[0]
                    reference['industry_source'] = 'local_stock_base_info_snapshot'
                    reference['industry_date'] = settings['local_sector_reference_date']
                for value in matches:
                    if value and value not in sector_list:
                        sector_list.append(value)
            if sector_list:
                reference['sector_list'] = sector_list
                reference['sector_list_source'] = 'local_stock_base_info_snapshot'
                reference['sector_list_date'] = settings['local_sector_reference_date']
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
        self.api_unavailable_until = {}
        self.paths = {k: Path(v) for k, v in self.c['paths'].items()}
        self._bse_factor_aliases = None
        self.reports = self.paths['report_dir']
        if not (2000 <= self.c['start_year'] <= self.c['end_year'] <= 9999):
            raise ValueError('invalid year range')
        if self.c['precision'] < 28 or self.c['execution']['max_runtime_seconds'] <= 0:
            raise ValueError('precision/runtime settings invalid')
        volume_tolerance = number(self.c.get('source_volume_integer_tolerance', '0'))
        if volume_tolerance < 0 or volume_tolerance > Decimal('0.001'):
            raise ValueError('source_volume_integer_tolerance must be between 0 and 0.001 shares')
        if any(isinstance(v, bool) or not isinstance(v, int) or not 0 <= v <= 40
               for v in self.c.get('output_precision', {}).values()):
            raise ValueError('output precision must be an integer between 0 and 40')
        if self.c['execution']['max_workers'] != 1 or self.c['execution']['max_open_files'] < 4:
            raise ValueError('this streaming implementation supports one worker and requires at least four file slots')
        fs = self.c['features']
        rate = fs.get('tushare_requests_per_minute', 200)
        if type(rate) is not int or not 1 <= rate <= 500:
            raise ValueError('tushare_requests_per_minute must be an integer between 1 and 500')
        if (fs['max_attempts'] not in range(1, 6) or fs['timeout_seconds'] <= 0 or
                fs['interval_seconds'] < 0 or fs['sample_max_attempts'] not in range(1, 6) or
                fs['sample_timeout_seconds'] <= 0 or fs['sample_interval_seconds'] < 0 or
                fs.get('provider_cooldown_seconds', 60) < 0):
            raise ValueError('API limits invalid')
        sample_basic_fields = set(fs['sample_daily_basic_fields'].split(','))
        if not {'ts_code', 'trade_date', 'turnover_rate', 'turnover_rate_f',
                'volume_ratio', 'float_share'}.issubset(sample_basic_fields):
            raise ValueError('sample_daily_basic_fields must include keys, both turnover rates, volume_ratio, and float_share')
        sample_market_fields = set(fs['sample_daily_market_fields'].split(','))
        if not {'ts_code', 'trade_date', 'pe_ttm', 'total_mv', 'circ_mv'}.issubset(sample_market_fields):
            raise ValueError('sample_daily_market_fields must include keys, PE(TTM), total market value, and circulating market value')

    def check(self):
        if getattr(self, 'cancelled', None) is not None and self.cancelled.is_set():
            raise RuntimeError('task cancelled after a worker failure')
        if time.monotonic() - self.started > self.c['execution']['max_runtime_seconds']:
            raise TimeoutError('configured task runtime exceeded')

    def use_point_in_time(self):
        self.c['point_in_time'] = True
        self.c['features']['offline'] = True
        self.paths['output_root'] /= 'point-in-time'
        self.reports /= 'point-in-time'
        self.paths['report_dir'] = self.reports
        self.paths['output_root'].mkdir(parents=True, exist_ok=True)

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

    def bse_factor_aliases(self):
        if getattr(self, '_bse_factor_aliases', None) is not None:
            return self._bse_factor_aliases
        mappings = {}
        annual_cache = self.paths.get('annual_cache_dir')
        if annual_cache is not None:
            cache_dir = annual_cache / 'bse_mapping'
            for path in sorted(cache_dir.glob('*.json.gz')):
                self.check()
                with gzip.open(path, 'rt', encoding='utf-8') as source:
                    wrapped = json.load(source)
                for row in api_rows(wrapped):
                    old, new = row.get('o_code'), row.get('n_code')
                    if (not isinstance(old, str) or not old.endswith('.BJ') or
                            old.startswith('920') or not isinstance(new, str) or
                            not re.fullmatch(r'920[0-9]{3}\.BJ', new)):
                        continue
                    prior = mappings.get(old)
                    if prior is not None and prior['code'] != new:
                        raise ValueError('ambiguous BSE factor alias: ' + old)
                    if prior is None:
                        mappings[old] = {'code': new, 'path': path, 'sha256': sha(path)}
        self._bse_factor_aliases = mappings
        return mappings

    def factor_source(self, code):
        local_path = self.paths['factor_dir'] / (code + '.csv')
        if not self.c.get('point_in_time') or not code.endswith('.BJ'):
            return {'code': code, 'path': local_path, 'mapping': None}
        canonical_dir = self.paths.get('canonical_factor_dir')
        if canonical_dir is None:
            return {'code': code, 'path': local_path, 'mapping': None}
        alias = None
        if code.startswith('920'):
            alias = {'code': code, 'path': None, 'sha256': None}
        else:
            alias = self.bse_factor_aliases().get(code)
        if alias is None:
            raise ValueError('missing BSE factor alias: ' + code)
        path = canonical_dir / (alias['code'] + '.csv')
        if not path.is_file():
            raise FileNotFoundError('mapped Tushare PIT factor file missing: ' + str(path))
        return {'code': alias['code'], 'path': path, 'mapping': alias if alias['path'] else None}

    def factor_path(self, code):
        return self.factor_source(code)['path']

    def factor_digest(self, code):
        source = self.factor_source(code)
        digest = sha(source['path'])
        mapping = source['mapping']
        if mapping is None:
            return digest
        identity = {'source_code': code, 'mapped_code': source['code'],
                    'factor_path': str(source['path']), 'factor_sha256': digest,
                    'mapping_path': str(mapping['path']),
                    'mapping_sha256': mapping['sha256']}
        return hashlib.sha256(json_text(identity).encode('utf-8')).hexdigest()

    def factor_series(self, code):
        values = {}
        source = self.factor_source(code)
        path = source['path']
        storage_code = source['code']
        manifest = getattr(self, 'prepared_factor_manifest', None)
        if (not self.c.get('point_in_time') and manifest is not None and
                (code not in manifest['codes'] or
                 sha(path) != manifest['codes'][code]['history_sha256'])):
            raise ValueError('history changed after prepare-factors: ' + code)
        with path.open(encoding='utf-8-sig', newline='') as source:
            for row in csv.DictReader(source):
                if row['code'] != storage_code:
                    raise ValueError('factor file code mismatch')
                date = row['date']
                if date in values:
                    raise ValueError('duplicate factor date')
                values[date] = number(row['adj_factor'], positive=True)
        return values

    def archive(self, year):
        return self.paths['source_root'] / (str(year) + '.zip')


def first_factor(factors):
    first_date = min(factors)
    if not re.fullmatch(r'[0-9]{8}', first_date):
        raise ValueError('invalid historical factor anchor date: ' + first_date)
    return first_date, factors[first_date]


def latest_factor_digest(job):
    return None if job.c.get('point_in_time') else sha(job.paths['latest_factor_file'])


def metadata_exception_for(job, code, date):
    """Return a configured historical metadata gap accepted for this security/date."""
    for rule in job.c.get('metadata_exceptions', []):
        if (code in rule.get('codes', []) and
                rule.get('start_date', '') <= date <= rule.get('end_date', '')):
            return {'missing_fields': list(rule.get('missing_fields', [])),
                    'reason': rule['reason'], 'source': 'configured_historical_source_gap'}
    return None


def metadata_complete_for_record(job, code, info):
    """Check required identity fields while honoring only explicit dated exceptions."""
    if not info.get('name'):
        return False
    missing = set()
    if not info.get('industry_name'):
        missing.add('industry_name')
    if not isinstance(info.get('sector_list'), list) or not info['sector_list']:
        missing.add('sector_list')
    if not missing:
        return True
    exception = metadata_exception_for(job, code, info.get('trade_date', ''))
    recorded = info.get('basic_metadata_exception')
    return bool(exception and missing.issubset(exception['missing_fields']) and
                isinstance(recorded, dict) and recorded.get('reason') == exception['reason'])


def basic_metadata_year_accepted(result):
    return result.get('status') in ('complete', 'complete_with_exceptions')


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


def number(text, positive=False, allow_negative=False):
    value = Decimal(str(text))
    if not value.is_finite() or (value < 0 and not allow_negative) or (positive and value == 0):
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


def included_members(job, entries):
    exclusions = job.c.get('exclusions', {})
    return [(code, member) for code, member in entries if code not in exclusions]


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
                if not (job.factor_path(code)).is_file():
                    missing.append('missing_history')
                if missing and not reason:
                    gaps.append({'year': year, 'code': code, 'reasons': missing})
                coverage.append({'code': code, 'member': info.filename, 'bytes': info.file_size,
                                 'crc32': info.CRC, 'excluded_reason': reason, 'factor_gaps': missing})
            years.append({'year': year, 'path': str(path), 'sha256': sha(path),
                          'source_securities': len(entries),
                          'included_securities': len(included_members(job, entries)),
                          'excluded_securities': sum(code in excluded for code, _ in entries),
                          'members': coverage, 'uncompressed_bytes': sum(i.file_size for _, i in entries)})
        print('Inventoried {}: {} source securities, {} included, {} excluded'.format(
            year, len(entries), len(included_members(job, entries)),
            sum(code in excluded for code, _ in entries)), flush=True)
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


def source_price_corrections(job, code, year):
    corrections = {}
    for rule in job.c.get('source_price_corrections', []):
        if rule['year'] != year or rule['code'] != code:
            continue
        timestamp = rule['trade_time']
        if timestamp in corrections:
            raise ValueError('duplicate source price correction: {} {}'.format(code, timestamp))
        corrections[timestamp] = rule
    return corrections


def corrected_source_prices(row, rule):
    actual = [Decimal(row[field]) for field in FIELDS]
    expected = [Decimal(value) for value in rule['values']]
    prices = [number(value, positive=True) for value in rule['replacement_ohlc']]
    if actual != expected:
        raise ValueError('source price correction no longer matches: {} {}'.format(
            rule['code'], rule['trade_time']))
    if len(prices) != 4 or not (prices[2] <= min(prices[0], prices[3]) <=
                                max(prices[0], prices[3]) <= prices[1]):
        raise ValueError('invalid replacement OHLC: {} {}'.format(rule['code'], rule['trade_time']))
    return dict(row, **dict(zip(FIELDS[:4], map(str, prices))))


def read_days(job, archive, member, year):
    """Read full members to EOF for ZIP CRC; never invent or reorder source rows."""
    code = Path(member.filename).stem.upper()
    blank_dates = set(job.c.get('source_blank_days', {}).get(code, []))
    corrections = source_price_corrections(job, code, year)
    blank_rows = 0

    def check_blank_day():
        if blank_rows and (rows or blank_rows != 240):
            raise ValueError('incomplete or mixed blank source day: {} {}'.format(member.filename, day))

    prior = None
    day = None
    rows = []
    rows_seen = 0
    has_trading_activity = False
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
            if date != day:
                check_blank_day()
                blank_rows = 0
                if rows and has_trading_activity:
                    yield day, rows
                rows = []
                rows_seen = 0
                has_trading_activity = False
            day = date
            rows_seen += 1
            if rows_seen > job.c['execution']['max_rows_per_day']:
                raise ValueError('minute day exceeds configured row bound')
            prior = stamp
            if date in blank_dates and all(item[f] == '' for f in FIELDS):
                blank_rows += 1
                continue
            if corrections and item['trade_time'] in corrections:
                item = corrected_source_prices(item, corrections[item['trade_time']])
            raw_values = [item[f] for f in FIELDS]
            numeric_exception = any(
                exception.get('year') == year and exception.get('code') == code and
                exception.get('trade_time') == item['trade_time'] and
                len(exception.get('values', [])) == len(raw_values) and
                [Decimal(str(value)) for value in exception['values']] ==
                [Decimal(str(value)) for value in raw_values]
                for exception in job.c.get('source_numeric_exceptions', [])
            )
            values = [
                number(item[field], positive=field in FIELDS[:4],
                       allow_negative=field == 'amount' and numeric_exception)
                for field in FIELDS
            ]
            o, h, low, c, vol, amount = values
            integer_volume = vol.to_integral_value()
            volume_delta = abs(vol - integer_volume)
            if volume_delta and volume_delta <= Decimal(str(job.c.get(
                    'source_volume_integer_tolerance', '0'))):
                vol = integer_volume
                if not hasattr(job, 'source_volume_normalization'):
                    job.source_volume_normalization = {'rows': 0, 'max_abs_delta_shares': Decimal(0)}
                job.source_volume_normalization['rows'] += 1
                job.source_volume_normalization['max_abs_delta_shares'] = max(
                    job.source_volume_normalization['max_abs_delta_shares'], volume_delta)
                values[4] = vol
            regular_envelope = low <= min(o, c) <= max(o, c) <= h
            # The source's 15:00 record is the closing-auction record. Its
            # close can be the official auction price outside that record's
            # intraminute high/low even when the auction has nonzero volume.
            # Keep the envelope strict for open/high/low and all other times.
            closing_auction_close = (stamp.strftime('%H:%M') == '15:00' and
                                     low <= o <= h)
            if not regular_envelope and not closing_auction_close:
                trade_time = stamp.strftime('%Y-%m-%d %H:%M:%S')
                source_exception = any(
                    item.get('year') == year and item.get('code') == code and
                    item.get('trade_time') == trade_time and
                    values == [Decimal(value) for value in item.get('values', [])]
                    for item in job.c.get('source_ohlc_exceptions', [])
                )
                if not source_exception:
                    raise ValueError('invalid OHLC envelope: {} {}'.format(member.filename, stamp))
            has_trading_activity = has_trading_activity or vol != 0 or amount != 0
            rows.append([item['trade_time'][11:16], *values])
        check_blank_day()
        if rows and has_trading_activity:
            yield day, rows


def wait_for_tushare_slot(job):
    """Pace all network attempts sharing the same reports directory."""
    rate = job.c['features'].get('tushare_requests_per_minute', 200)
    spacing_ns = (60_000_000_000 + rate - 1) // rate
    job.reports.mkdir(parents=True, exist_ok=True)
    with contextlib.closing(sqlite3.connect(job.reports / 'tushare-rate.sqlite3', timeout=2)) as db:
        db.execute('CREATE TABLE IF NOT EXISTS pacing (id INTEGER PRIMARY KEY, last_ns INTEGER NOT NULL)')
        while True:
            job.check()
            with db:
                db.execute('BEGIN IMMEDIATE')
                now = time.time_ns()
                previous = db.execute('SELECT last_ns FROM pacing WHERE id = 1').fetchone()
                remaining = previous[0] + spacing_ns - now if previous else 0
                if remaining <= 0:
                    db.execute('INSERT OR REPLACE INTO pacing VALUES (1, ?)', (now,))
                    return
            time.sleep(min(remaining / 1_000_000_000, 0.25))


def api_request(job, api, params, fields='', refresh_empty=False):
    """Cache successful raw responses; errors are explicit and never empty data."""
    request_key = {'api_name': api, 'params': params, 'fields': fields}
    key = hashlib.sha256(json_text(request_key).encode('utf-8')).hexdigest()
    path = job.paths['cache_dir'] / api / (key + '.json.gz')
    with _API_REQUEST_LOCKS_GUARD:
        lock = _API_REQUEST_LOCKS.setdefault(str(path), Lock())
    with lock:
        return _api_request_locked(job, api, params, fields, refresh_empty, request_key, path)


def _api_request_locked(job, api, params, fields, refresh_empty, request_key, path):
    if path.is_file():
        with gzip.open(path, 'rt', encoding='utf-8') as source:
            cached = json.load(source, parse_float=Decimal)
        cached_items = cached.get('response', {}).get('data', {}).get('items', [])
        if cached_items or not refresh_empty or job.c['features']['offline']:
            return cached, path
    if job.c['features']['offline']:
        raise RuntimeError('offline cache missing: ' + api)
    settings = job.c['features']
    unavailable = getattr(job, 'api_unavailable_until', {}).get(api)
    if unavailable and time.monotonic() < unavailable[0]:
        raise ApiUnavailable('API transient circuit open code {}'.format(unavailable[1]))
    token = job.credentials.get('tushare_token', '')
    if not token:
        raise RuntimeError('Tushare token unavailable')
    body = json.dumps(dict(request_key, token=token)).encode('utf-8')
    status = None
    for attempt in range(settings['max_attempts']):
        job.check()
        time.sleep(settings['interval_seconds'] + attempt * settings['backoff_seconds'])
        request = urllib.request.Request(job.credentials['tushare_url'], data=body,
                                         headers={'Content-Type': 'application/json',
                                                  'Accept-Encoding': 'gzip'})
        wait_for_tushare_slot(job)
        try:
            with urllib.request.urlopen(request, timeout=settings['timeout_seconds']) as response:
                wire_payload = response.read(settings['max_response_bytes'] + 1)
                encoding = response.headers.get('Content-Encoding', '').lower()
            if len(wire_payload) > settings['max_response_bytes']:
                raise RuntimeError('API response exceeds byte limit')
            payload = gzip.decompress(wire_payload) if encoding == 'gzip' else wire_payload
            if len(payload) > settings['max_response_bytes']:
                raise RuntimeError('decompressed API response exceeds byte limit')
            result = json.loads(payload, parse_float=Decimal)
            response_code = result.get('code')
            try:
                normalized_code = int(response_code)
            except (TypeError, ValueError):
                normalized_code = response_code
            if normalized_code != 0:
                # Do not echo server text: gateways can include credentials in errors.
                if normalized_code in (429, 500, 502, 503, 504):
                    status = 'provider_unavailable_{}'.format(normalized_code)
                    if attempt + 1 < settings['max_attempts']:
                        continue
                    if not hasattr(job, 'api_unavailable_until'):
                        job.api_unavailable_until = {}
                    job.api_unavailable_until[api] = (time.monotonic() + settings.get(
                        'provider_cooldown_seconds', 60), normalized_code)
                    raise ApiUnavailable('API returned transient error code {}'.format(normalized_code))
                raise RuntimeError('API returned error code {}'.format(normalized_code))
            data = result.get('data')
            if not isinstance(data, dict) or not isinstance(data.get('fields'), list) or not isinstance(data.get('items'), list):
                raise RuntimeError('API returned invalid data schema')
            if any(len(row) != len(data['fields']) for row in data['items']):
                raise RuntimeError('API response row width mismatch')
            wrapped = {'request': request_key, 'fetched_at': datetime.now(timezone.utc).isoformat(),
                       'response_sha256': hashlib.sha256(wire_payload).hexdigest(),
                       'decoded_response_sha256': hashlib.sha256(payload).hexdigest(), 'response': result}
            path.parent.mkdir(parents=True, exist_ok=True)
            temp = path.with_name(path.name + '.' + uuid.uuid4().hex + '.tmp')
            try:
                with gzip.open(temp, 'wt', encoding='utf-8') as target:
                    target.write(json_text(wrapped))
                os.replace(temp, path)
            finally:
                temp.unlink(missing_ok=True)
            getattr(job, 'api_unavailable_until', {}).pop(api, None)
            return wrapped, path
        except (urllib.error.URLError, TimeoutError, OSError) as error:
            status = type(error).__name__
    raise RuntimeError('API request failed after bounded attempts: ' + str(status))


def api_rows(wrapped):
    data = wrapped['response']['data']
    return [dict(zip(data['fields'], values)) for values in data['items']]


def restore_factor_repair_dependencies(job, year, provider):
    path = job.reports / str(year) / 'adj-factor-auto-repairs.jsonl'
    if not path.is_file():
        return
    with path.open(encoding='utf-8') as source:
        for line_number, line in enumerate(source, 1):
            item = json.loads(line)
            cache = Path(item['cache_path'])
            if sha(cache) != item['cache_sha256']:
                raise ValueError('cached adj_factor response hash changed at repair record {}'.format(line_number))
            provider.dependencies[str(cache)] = {'path': str(cache), 'sha256': item['cache_sha256']}


def refresh_later_year_factor_hashes(job, active_year, code, date, digest):
    """Keep already-published later years valid when an earlier factor row is added."""
    refreshed = []
    for year in job.years():
        if year == active_year:
            continue
        report_dir = job.reports / str(year)
        manifest_path = report_dir / 'manifest.json'
        if not manifest_path.is_file():
            continue
        output_dir = job.paths['output_root'] / str(year)
        if not output_dir.is_dir():
            continue
        manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        if code not in manifest.get('factor_hashes', {}):
            continue
        if date[:4] >= str(year):
            raise ValueError('new factor date intersects an already-published year; rebuild required: {} {}'.format(
                code, date))
        old_hash = manifest['factor_hashes'][code]
        if old_hash == digest:
            continue
        manifest['factor_hashes'][code] = digest
        save(manifest_path, manifest)
        refreshed.append({'year': year, 'code': code, 'old_sha256': old_hash,
                          'new_sha256': digest, 'inserted_date': date})
        audit_path = report_dir / 'factor-hash-refresh.jsonl'
        with audit_path.open('a', encoding='utf-8', newline='\n') as output:
            output.write(json_text(refreshed[-1]) + '\n')
            output.flush()
            os.fsync(output.fileno())
    return refreshed


def repair_missing_factor(job, active_year, code, date):
    """Backfill one exact missing daily factor from a cached market-wide Tushare response."""
    if (job.c.get('point_in_time') and code.endswith('.BJ') and
            job.paths.get('canonical_factor_dir') is not None):
        raise ValueError('canonical BSE factor archive missing exact date: {} {}'.format(code, date))
    date_cache = getattr(job, 'adj_factor_by_date', {})
    if date not in date_cache:
        wrapped, cache_path = api_request(job, 'adj_factor', {'trade_date': date})
        if wrapped.get('acquisition_error'):
            raise RuntimeError('Tushare adj_factor unavailable for source date {}'.format(date))
        data = wrapped.get('response', {}).get('data', {})
        if not {'ts_code', 'trade_date', 'adj_factor'}.issubset(data.get('fields', [])):
            raise ValueError('Tushare adj_factor response is missing required fields')
        indexed = {}
        for row in api_rows(wrapped):
            row_code, row_date = row.get('ts_code'), row.get('trade_date')
            if row_date != date or not isinstance(row_code, str) or not CODE.fullmatch(row_code):
                raise ValueError('Tushare adj_factor returned a malformed market-wide row')
            if row_code in indexed:
                raise ValueError('Tushare adj_factor returned duplicate code/date: {} {}'.format(row_code, date))
            indexed[row_code] = number(row.get('adj_factor'), positive=True)
        if not indexed:
            raise ValueError('Tushare adj_factor returned no factors for trade date ' + date)
        job.adj_factor_by_date = date_cache
        date_cache[date] = (indexed, cache_path)
    indexed, cache_path = date_cache[date]
    factor_source = (job.factor_source(code) if hasattr(job, 'factor_source') else
                     {'code': code, 'path': job.paths['factor_dir'] / (code + '.csv'),
                      'mapping': None})
    provider_code = factor_source['code']
    if provider_code not in indexed:
        raise ValueError('Tushare adj_factor has no exact source row: {} {}'.format(provider_code, date))
    factor = indexed[provider_code]
    factor_path = factor_source['path']
    manifest = getattr(job, 'prepared_factor_manifest', None)
    if manifest is not None and code not in manifest['codes']:
        raise ValueError('repaired factor code missing from prepared factor manifest: ' + code)
    for published_year in job.years():
        manifest_path = job.reports / str(published_year) / 'manifest.json'
        if published_year == active_year or not manifest_path.is_file():
            continue
        prior = json.loads(manifest_path.read_text(encoding='utf-8'))
        if code in prior.get('factor_hashes', {}) and date[:4] >= str(published_year):
            raise ValueError('new factor date intersects an already-published year; rebuild required: {} {}'.format(
                code, date))
    old_hash = sha(factor_path)
    with factor_path.open(encoding='utf-8-sig', newline='') as source:
        reader = csv.DictReader(source)
        fields, rows = reader.fieldnames, list(reader)
    if fields != ['code', 'date', 'adj_factor'] or any(row.get('code') != provider_code for row in rows):
        raise ValueError('unexpected historical factor CSV schema/code: ' + provider_code)
    existing = [row for row in rows if row.get('date') == date]
    if existing:
        raise ValueError('factor changed while repairing exact missing date: {} {}'.format(code, date))
    rows.append({'code': provider_code, 'date': date, 'adj_factor': str(factor)})
    rows.sort(key=lambda row: row['date'])
    temp = factor_path.with_name('.' + factor_path.name + '.adj-factor.tmp')
    try:
        with temp.open('w', encoding='utf-8', newline='') as output:
            writer = csv.DictWriter(output, fieldnames=fields, lineterminator='\n')
            writer.writeheader()
            writer.writerows(rows)
        os.replace(temp, factor_path)
    except BaseException:
        temp.unlink(missing_ok=True)
        raise
    with factor_path.open(encoding='utf-8', newline='') as source:
        verified = [row for row in csv.DictReader(source) if row.get('date') == date]
    if len(verified) != 1 or Decimal(verified[0]['adj_factor']) != factor:
        raise ValueError('inserted adj_factor failed read-back verification: {} {}'.format(code, date))
    if manifest is not None:
        manifest['codes'][code]['history_sha256'] = sha(factor_path)
        save(job.paths['latest_factor_file'].with_suffix('.manifest.json'), manifest)
    refreshed_years = refresh_later_year_factor_hashes(
        job, active_year, code, date, job.factor_digest(code))
    cache_hash = sha(cache_path)
    provider = getattr(job, 'annual_metadata', None)
    if provider is not None:
        provider.dependencies[str(cache_path)] = {'path': str(cache_path), 'sha256': cache_hash}
    audit_path = job.reports / str(active_year) / 'adj-factor-auto-repairs.jsonl'
    audit_path.parent.mkdir(parents=True, exist_ok=True)
    audit = {'year': active_year, 'code': code, 'provider_code': provider_code,
             'trade_date': date, 'adj_factor': str(factor),
             'source': 'tushare.adj_factor', 'cache_path': str(cache_path),
             'cache_sha256': cache_hash, 'factor_path': str(factor_path),
             'factor_sha256_before': old_hash, 'factor_sha256_after': sha(factor_path),
             'refreshed_later_year_manifests': refreshed_years}
    with audit_path.open('a', encoding='utf-8', newline='\n') as output:
        output.write(json_text(audit) + '\n')
        output.flush()
        os.fsync(output.fileno())
    return factor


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


def baostock_reference_metadata(job, code, date):
    """Read a verified same-day BaoStock metadata snapshot when available."""
    root = job.c.get('features', {}).get('historical_metadata_root')
    if not root:
        return None, None, []
    compact = str(date).replace('-', '')
    path = Path(root) / compact[:4] / ('metadata_' + compact + '.jsonl')
    if not path.is_file():
        return None, None, []
    cache = getattr(job, 'baostock_metadata_cache', None)
    if cache is None:
        cache = job.baostock_metadata_cache = OrderedDict()
    cache_key = str(path)
    if cache_key not in cache:
        requested = datetime.strptime(compact, '%Y%m%d').date()
        requested_date = requested.isoformat()
        indexed = {}
        with path.open(encoding='utf-8-sig') as source:
            for line_number, line in enumerate(source, 1):
                if not line.strip():
                    continue
                row = json.loads(line)
                if row.get('asof_date') != requested_date:
                    raise ValueError('BaoStock snapshot date does not match requested date: ' + str(path))
                source_date = datetime.strptime(str(row.get('source_update_date', '')), '%Y-%m-%d').date()
                if source_date > requested:
                    raise ValueError('BaoStock metadata source date is in the future: {} line {}'.format(
                        path, line_number))
                symbol = str(row.get('code', '')).strip()
                if not re.fullmatch(r'\d{6}', symbol):
                    raise ValueError('BaoStock snapshot has an invalid security code: {} line {}'.format(
                        path, line_number))
                if symbol in indexed:
                    raise ValueError('BaoStock snapshot has a duplicate security code: {} {}'.format(
                        path, symbol))
                indexed[symbol] = row
        cache[cache_key] = indexed
        while len(cache) > 32:
            cache.popitem(last=False)
    else:
        cache.move_to_end(cache_key)
    row = cache[cache_key].get(str(code).split('.', 1)[0])
    if not row:
        return None, None, []
    evidence = [{'path': str(path), 'sha256': cached_sha(job, path)}]
    source_date = row['source_update_date'].replace('-', '')
    name = None
    if row.get('name'):
        name = {'name': row['name'], 'start_date': compact,
                'source': row.get('source', 'baostock.query_stock_industry'),
                'reference_scope': 'point_in_time_daily_snapshot',
                'source_update_date': row.get('source_update_date')}
    industry = None
    if row.get('industry'):
        classification = row.get('industry_classification') or ''
        sector = 'BaoStock:{}{}'.format(classification + ':' if classification else '', row['industry'])
        industry = {'industry_name': row['industry'], 'industry_source': row.get(
                        'source', 'baostock.query_stock_industry'),
                    'source': row.get('source', 'baostock.query_stock_industry'),
                    'as_of_date': source_date, 'source_update_date': row['source_update_date'],
                    'sector_list': [sector], 'sector_list_source': row.get(
                        'source', 'baostock.query_stock_industry'),
                    'sector_list_scope': 'single_point_in_time_industry_classification'}
    return name, industry, evidence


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


def dated_reference_metadata(job, provider, code, date, reference):
    """Resolve missing metadata from dated industry, backup and current snapshots."""
    cache = getattr(job, 'historical_reference_cache', {})
    job.historical_reference_cache = cache
    failures = getattr(job, 'historical_reference_failures', {})
    job.historical_reference_failures = failures
    fetch_dates = getattr(job, 'historical_reference_fetch_dates', {})
    job.historical_reference_fetch_dates = fetch_dates
    evidence = []

    def response(api, params, fields=''):
        query_code = (params.get('ts_code') or params.get('con_code') or
                      params.get('o_code') or params.get('n_code') or code)
        key = (api, json_text(params), fields)
        if key not in cache:
            provider.cache_job.c['features']['offline'] = job.c['features']['offline']
            try:
                # A schema-valid successful empty response is reusable cache data.
                # Only failed requests are retried, and failures are never cached here.
                wrapped, path = api_request(provider.cache_job, api, params, fields)
                fetched_at = wrapped.get('fetched_at', '')
                fetch_dates[(code, api)] = fetched_at[:10].replace('-', '')
            except RuntimeError as error:
                if job.c.get('point_in_time') and str(error) == 'offline cache missing: ' + api:
                    cache[key] = ([], None, 'offline_cache_missing')
                    failures[(code, api)] = 'offline_cache_missing'
                    return []
                if not isinstance(error, ApiUnavailable):
                    raise
                status = str(error).rsplit(' ', 1)[-1]
                failure_status = 'provider_unavailable_' + status
                cache[key] = ([], None, failure_status)
                failures[(code, api)] = failure_status
                failure_path = job.reports / str(provider.year) / 'historical_metadata_failures.jsonl'
                failure_path.parent.mkdir(parents=True, exist_ok=True)
                entry = {'year': provider.year, 'code': code, 'query_code': query_code,
                         'trade_date': date, 'api': api, 'status': failure_status}
                with failure_path.open('a', encoding='utf-8', newline='\n') as output:
                    output.write(json_text(entry) + '\n')
                    output.flush()
                    os.fsync(output.fileno())
                return []
            rows = api_rows(wrapped)
            identity_field = ('o_code' if api == 'bse_mapping' else
                              'con_code' if api in ('ths_member', 'dc_member', 'tdx_member') else
                              'ts_code')
            if api == 'dc_index' and params.get('ts_code'):
                expected_codes = set(params['ts_code'].split(','))
                invalid_rows = any(row.get(identity_field) not in expected_codes for row in rows)
            else:
                invalid_rows = (not (api == 'ths_index' and not params) and
                                any(row.get(identity_field) != query_code for row in rows))
            if invalid_rows:
                raise ValueError('historical metadata response contains another security: {} {}'.format(api, code))
            if api == 'index_member_all' and len(rows) >= 2000:
                raise ValueError('historical industry response may be truncated: ' + code)
            if api == 'bak_basic' and len(rows) >= 7000:
                raise ValueError('historical backup-basic response may be truncated: ' + code)
            cache[key] = (rows, path, 'available')
        rows, path, status = cache[key]
        if path is None:
            return rows
        digest = sha(path)
        provider.dependencies[str(path)] = {'path': str(path), 'sha256': digest}
        evidence.append({'path': str(path), 'sha256': digest})
        return rows

    point_in_time = job.c.get('point_in_time', False)
    lookup_code = code
    if code.endswith('.BJ') and not code.split('.', 1)[0].startswith('920'):
        mappings = [row for row in response('bse_mapping', {'o_code': code})
                    if row.get('o_code') == code and row.get('n_code')]
        if len(mappings) > 1:
            raise ValueError('ambiguous BSE security code mapping: ' + code)
        if mappings:
            lookup_code = mappings[0]['n_code']
            if not CODE.fullmatch(lookup_code) or not lookup_code.startswith('920'):
                raise ValueError('invalid mapped BSE security code: ' + lookup_code)

    historical_name = historical_industry = None
    name_events = []
    if point_in_time and failures.get((code, 'namechange')) == 'ambiguous_historical_name':
        failures.pop((code, 'namechange'))
    if not reference.get('name') or point_in_time:
        name_events = [row for row in response('namechange', {'ts_code': lookup_code})
                 if row.get('name') and row.get('start_date') and row['start_date'] <= date
                 and (not row.get('end_date') or date <= row['end_date'])
                 and (not point_in_time or (row.get('ann_date') or '') < date and row.get('ann_date'))]
        if len(name_events) > 1:
            if not point_in_time:
                raise ValueError('ambiguous historical security name: {} {}'.format(code, date))
            if len({row['name'] for row in name_events}) == 1:
                # An unchanged name can be reaffirmed by multiple disclosures.
                name_events = [min(name_events, key=lambda row: (row['ann_date'], row['start_date']))]
            else:
                failures[(code, 'namechange')] = 'ambiguous_historical_name'
                return None, None, evidence
        if name_events:
            historical_name = dict(name_events[0], source='tushare.namechange')
    if not reference.get('industry_name') or not reference.get('sector_list'):
        rows = (response('index_member_all', {'ts_code': lookup_code, 'is_new': 'Y'}) +
                response('index_member_all', {'ts_code': lookup_code, 'is_new': 'N'}))
        valid = {json_text(row): row for row in rows if row.get('in_date') and row['in_date'] <= date
                 and (not row.get('out_date') or date <= row['out_date'])}
        if len(valid) > 1:
            raise ValueError('ambiguous dated industry membership: {} {}'.format(code, date))
        member = next(iter(valid.values()), None)
        if member:
            sectors = ['SW{}:{}'.format(level, member['l{}_name'.format(level)])
                       for level in (1, 2, 3) if member.get('l{}_name'.format(level))]
            historical_industry = dict(member, industry_name=member.get('l1_name'),
                source='tushare.index_member_all:SW', as_of_date=member['in_date'],
                sector_list=sectors, sector_list_source='tushare.index_member_all:SW',
                sector_list_scope='dated_SW_industry_only')
    if point_in_time:
        return historical_name, historical_industry, evidence
    if not reference.get('name') and not historical_name:
        if historical_industry and historical_industry.get('name'):
            historical_name = dict(historical_industry,
                start_date=historical_industry.get('in_date') or date,
                source='tushare.index_member_all:SW')

    if ((not reference.get('name') and not historical_name) or
            (not reference.get('industry_name') and not historical_industry) or
            (not reference.get('sector_list') and not historical_industry)):
        backup_rows = [row for row in response('bak_basic', {'ts_code': lookup_code})
                       if row.get('ts_code') == lookup_code and row.get('trade_date') and
                       row['trade_date'] <= date]
        if backup_rows:
            latest_date = max(row['trade_date'] for row in backup_rows)
            latest = {json_text(row): row for row in backup_rows if row['trade_date'] == latest_date}
            if len(latest) > 1:
                raise ValueError('ambiguous dated backup-basic record: {} {}'.format(code, latest_date))
            backup = next(iter(latest.values()))
            if not reference.get('name') and not historical_name and backup.get('name'):
                historical_name = dict(backup, start_date=latest_date,
                    source='tushare.bak_basic', reference_scope='dated_daily_snapshot')
            if not reference.get('industry_name') and not historical_industry and backup.get('industry'):
                industry = backup['industry']
                historical_industry = dict(backup, industry_name=industry,
                    source='tushare.bak_basic.industry', as_of_date=latest_date,
                    sector_list=[industry], sector_list_source='tushare.bak_basic.industry',
                    sector_list_scope='single_dated_provider_industry; not_SW_membership')

    if ((not reference.get('name') and not historical_name) or
            (not reference.get('industry_name') and not historical_industry)):
        baostock_name, baostock_industry, baostock_evidence = baostock_reference_metadata(
            job, lookup_code, date)
        for item in baostock_evidence:
            evidence.append(item)
            provider.dependencies[item['path']] = item
        if not reference.get('name') and not historical_name and baostock_name:
            historical_name = baostock_name
        if not reference.get('industry_name') and not historical_industry and baostock_industry:
            historical_industry = baostock_industry

    needs_current_basic = (
        (not reference.get('name') and not historical_name) or
        (not reference.get('industry_name') and not historical_industry))
    if needs_current_basic:
        basic_rows = [row for row in response('stock_basic', {'ts_code': lookup_code})
                      if row.get('ts_code') == lookup_code and (row.get('name') or row.get('industry'))]
        if len(basic_rows) > 1:
            raise ValueError('ambiguous stock_basic security: {} {}'.format(code, date))
        if basic_rows:
            basic = basic_rows[0]
            fetched_date = fetch_dates.get((code, 'stock_basic')) or date
            if not reference.get('name') and not historical_name and basic.get('name'):
                historical_name = dict(basic, start_date=fetched_date,
                    source='tushare.stock_basic', reference_scope='current_name_not_point_in_time')
            if not reference.get('industry_name') and not historical_industry and basic.get('industry'):
                industry = basic['industry']
                historical_industry = dict(basic, industry_name=industry,
                    source='tushare.stock_basic.industry', as_of_date=fetched_date,
                    sector_list=[industry], sector_list_source='tushare.stock_basic.industry',
                    sector_list_scope='single_current_provider_industry; not_point_in_time')

    if not reference.get('sector_list') and not (
            historical_industry and historical_industry.get('sector_list')):
        member_rows = response('ths_member', {'con_code': lookup_code},
            'ts_code,con_code,con_name,is_new,in_date,out_date')
        if len(member_rows) >= 6000:
            raise ValueError('THS membership response may be truncated: ' + code)
        board_codes = sorted({row['ts_code'] for row in member_rows
                              if row.get('con_code') == lookup_code and row.get('ts_code') and
                              ((row.get('in_date') and row['in_date'] <= date and
                                (not row.get('out_date') or date <= row['out_date'])) or
                               (not row.get('in_date') and row.get('is_new') == 'Y'))})
        if board_codes:
            indexes = response('ths_index', {}, 'ts_code,name,type')
            if len(indexes) >= 5000:
                raise ValueError('THS index response may be truncated')
            by_code = {row['ts_code']: row for row in indexes
                       if row.get('ts_code') and row.get('name')}
            names = {key: row['name'] for key, row in by_code.items()}
            sectors = ['THS:' + names[board] for board in board_codes if board in names]
            if sectors:
                historical_industry = historical_industry or {}
                industry_names = [by_code[board]['name'].replace('(A股)', '').strip()
                    for board in board_codes if board in by_code and by_code[board].get('type') == 'I'
                    and '指数' not in by_code[board]['name']]
                historical_industry.update({'source': historical_industry.get(
                    'source', 'tushare.ths_member'),
                    'industry_name': historical_industry.get('industry_name') or
                        (industry_names[0] if industry_names else None),
                    'industry_source': historical_industry.get('industry_source') or
                        ('tushare.ths_index:industry_board_current' if industry_names else None),
                    'as_of_date': historical_industry.get('as_of_date') or
                        fetch_dates.get((code, 'ths_member')) or
                        job.c['features'].get('local_metadata_reference_date', date),
                    'sector_list': sectors,
                    'sector_list_source': 'tushare.ths_member+ths_index',
                    'sector_list_scope': 'current_THS_membership_not_point_in_time'})

    if not reference.get('sector_list') and not (
            historical_industry and historical_industry.get('sector_list')):
        for member_api, member_fields, member_limit in (
                ('dc_member', 'trade_date,ts_code,con_code,name', 8000),
                ('tdx_member', 'ts_code,trade_date,con_code,con_name', 3000)):
            members = response(member_api, {'con_code': lookup_code, 'trade_date': date}, member_fields)
            if len(members) >= member_limit:
                raise ValueError('{} response may be truncated: {}'.format(member_api, code))
            board_codes = sorted({row['ts_code'] for row in members
                                  if row.get('con_code') == lookup_code and
                                  row.get('trade_date') == date and row.get('ts_code')})
            if not board_codes:
                continue
            if member_api == 'dc_member':
                index_rows = response('dc_index', {
                    'ts_code': ','.join(board_codes), 'trade_date': date}, 'ts_code,name,idx_type')
            else:
                if len(board_codes) > 50:
                    raise ValueError('TDX board membership exceeds configured per-security bound: ' + code)
                index_rows = []
                for board_code in board_codes:
                    index_rows.extend(response('tdx_index', {
                        'ts_code': board_code, 'trade_date': date}, 'ts_code,name,idx_type'))
            names = {row['ts_code']: row for row in index_rows
                     if row.get('ts_code') in board_codes and row.get('name')}
            sectors = [member_api.split('_')[0].upper() + ':' + names[board]['name']
                       for board in board_codes if board in names]
            if sectors:
                historical_industry = historical_industry or {}
                industry_names = [names[board]['name'] for board in board_codes
                    if board in names and '行业' in str(names[board].get('idx_type', ''))]
                historical_industry.update({'industry_name': historical_industry.get('industry_name') or
                        (industry_names[0] if industry_names else None),
                    'industry_source': historical_industry.get('industry_source') or
                        (member_api + ':industry_board_at_trade_date' if industry_names else None),
                    'as_of_date': date, 'sector_list': sectors,
                    'sector_list_source': 'tushare.' + member_api,
                    'sector_list_scope': 'membership_at_trade_date'})
                break
    if historical_name is None and not reference.get('name'):
        failures.setdefault((code, 'namechange'), 'no_matching_records')
    if historical_industry is None and (not reference.get('industry_name') or not reference.get('sector_list')):
        failures.setdefault((code, 'index_member_all'), 'no_matching_records')
    return historical_name, historical_industry, evidence


def daily_metadata(job, code, date):
    exception = metadata_exception_for(job, code, date)
    reference = dict(getattr(job, 'local_basic_metadata', {}).get(code) or {})
    # The prefetch job has already resolved the dated provider records for the
    # year.  Reuse that immutable cache during PIT parsing instead of relying
    # on a current snapshot or discarding the historical industry membership.
    prefetch_path = (job.reports.parent / 'basic_metadata_prefetch' /
                     str(date[:4]) / 'records.jsonl')
    if prefetch_path.is_file():
        cached = getattr(job, 'prefetched_basic_metadata', None)
        if cached is None:
            cached = job.prefetched_basic_metadata = {}
        if str(prefetch_path) not in cached:
            indexed = {}
            with prefetch_path.open(encoding='utf-8') as source:
                for line in source:
                    if line.strip():
                        row = json.loads(line)
                        if row.get('code'):
                            indexed[row['code']] = row
            cached[str(prefetch_path)] = indexed
        item = cached[str(prefetch_path)].get(code)
        if item and item.get('status') in ('complete', 'accepted_metadata_exception'):
            reference.update({
                'name': item.get('name'),
                'industry_name': item.get('industry_name'),
                'sector_list': item.get('sector_list') or [],
                'name_source': item.get('name_source') or '',
                'industry_source': item.get('industry_source') or '',
                'sector_list_source': item.get('sector_list_source') or '',
                'name_date': item.get('trade_date') or date,
                'industry_date': item.get('trade_date') or date,
                'sector_list_date': item.get('trade_date') or date,
            })
    if exception:
        if 'industry_name' in exception['missing_fields']:
            reference['industry_name'] = None
        if 'sector_list' in exception['missing_fields']:
            reference['sector_list'] = []
    if job.c.get('annual', {}).get('skip_tushare_enrichment', False):
        provider = getattr(job, 'annual_metadata', None)
        if provider is not None and getattr(provider, 'market_daily_ready', False):
            result = {'tushare_status': {}, 'training_features': {
                api: {'status': 'deferred_performance', 'values': {}, 'units': {}}
                for api in job.c['features']['training_daily_apis']},
                'historical_name_status': 'local_reference' if reference.get('name') else 'missing_source',
                'historical_name': None,
                'historical_industry_status': 'local_reference' if reference.get('industry_name') else 'missing_source',
                'historical_industry': None, 'local_reference': reference,
                'metadata_exception': exception}
            evidence = []
            for api in job.c['features']['sample_daily_apis']:
                wrapped, path = feature_request(job, api, {'ts_code': code, 'trade_date': date})
                rows = api_rows(wrapped)
                result['tushare_status'][api] = (
                    wrapped.get('acquisition_status', 'request_failed') if wrapped.get('acquisition_error')
                    else 'available' if rows else 'no_matching_records')
                if rows:
                    if len(rows) != 1 or rows[0].get('ts_code') != code or rows[0].get('trade_date') != date:
                        raise ValueError('missing or ambiguous exact daily metadata: {} {} {}'.format(api, code, date))
                    result[api] = {'source': 'tushare.' + api, 'as_of_date': date,
                                   'availability': 'end_of_day_retrospective', 'values': rows[0]}
                elif api == 'daily':
                    result['daily'] = {'source': 'unavailable', 'values': {'pre_close': None}}
                evidence.append({'path': str(path), 'sha256': cached_sha(job, path)})
            if (job.c.get('point_in_time') or not reference.get('name') or
                    not reference.get('industry_name') or not reference.get('sector_list')):
                historical_name, historical_industry, _ = dated_reference_metadata(
                    job, provider, code, date, reference)
                result['historical_name'] = historical_name
                result['historical_industry'] = None if exception else historical_industry
                result['historical_name_status'] = ('available' if historical_name else
                    'local_reference' if reference.get('name') else
                    job.historical_reference_failures.get((code, 'namechange'),
                        job.historical_reference_failures.get((code, 'stock_basic'), 'no_matching_records')))
                result['historical_industry_status'] = ('accepted_historical_source_gap' if exception else
                    'available' if historical_industry else
                    'local_reference' if reference.get('industry_name') else
                    job.historical_reference_failures.get((code, 'index_member_all'), 'no_matching_records'))
                if job.historical_reference_failures.get((code, 'namechange')) == 'ambiguous_historical_name':
                    result['historical_name_status'] = 'ambiguous_historical_name'
                if not reference.get('name') or result['historical_name_status'] == 'ambiguous_historical_name':
                    result['tushare_status']['namechange'] = result['historical_name_status']
                if exception:
                    result['tushare_status']['index_member_all'] = 'accepted_historical_source_gap'
                elif not reference.get('industry_name') or not reference.get('sector_list'):
                    result['tushare_status']['index_member_all'] = result['historical_industry_status']
            if provider is not None:
                result['daily_basic_supplemental_status'] = {
                    fields: status for (api, day, fields), status in
                    getattr(provider, 'market_daily_supplemental_status', {}).items()
                    if api == 'daily_basic' and day == date}
            return result, evidence
        apis = list(dict.fromkeys(job.c['features']['sample_daily_apis'] +
                                  job.c['features']['training_daily_apis'] +
                                  ['namechange', 'index_member_all']))
        return ({'daily': {'source': 'unavailable', 'values': {'pre_close': None}},
                 'tushare_status': {api: 'deferred_performance' for api in apis},
                 'historical_name_status': 'deferred_performance', 'historical_name': None,
                 'historical_industry_status': 'deferred_performance', 'historical_industry': None,
                 'training_features': {api: {'status': 'deferred_performance', 'values': {}, 'units': {}}
                                       for api in job.c['features']['training_daily_apis']},
                 'local_reference': reference, 'metadata_exception': exception}, [])
    result = {'local_reference': reference, 'metadata_exception': exception}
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
             and (not row.get('out_date') or date <= row['out_date'])}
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
    reference = result.get('local_reference') or {}
    if (getattr(job, 'annual_metadata', None) is not None and
            (not reference.get('name') or not reference.get('industry_name') or not reference.get('sector_list'))):
        historical_name, historical_industry, extra = dated_reference_metadata(job, job.annual_metadata,
                                                                                 code, date, reference)
        evidence.extend(extra)
        if not result.get('historical_name'):
            result['historical_name'] = historical_name
        if not result.get('historical_industry'):
            result['historical_industry'] = historical_industry
        if historical_name and result.get('historical_name_status') in ('request_failed', 'no_matching_records'):
            result['historical_name_status'] = 'available'
        if historical_industry and result.get('historical_industry_status') in ('request_failed', 'no_matching_records'):
            result['historical_industry_status'] = 'available'
        for api in ('namechange', 'stock_basic', 'index_member_all'):
            failure = job.historical_reference_failures.get((code, api))
            if failure:
                result['tushare_status'][api] = failure
        if not result.get('historical_name') and not reference.get('name'):
            result['historical_name_status'] = job.historical_reference_failures.get(
                (code, 'namechange'), job.historical_reference_failures.get(
                    (code, 'stock_basic'), result.get('historical_name_status', 'no_matching_records')))
        if not result.get('historical_industry') and not reference.get('industry_name'):
            result['historical_industry_status'] = job.historical_reference_failures.get(
                (code, 'index_member_all'), result.get('historical_industry_status', 'no_matching_records'))
    if job.c['features'].get('enrich_training_samples', False):
        result['training_features'], extra = training_features(job, code, date)
        result['tushare_status'].update({api: group['status'] for api, group in result['training_features'].items()})
        evidence.extend(extra)
    provider = getattr(job, 'annual_metadata', None)
    if provider is not None:
        result['daily_basic_supplemental_status'] = {
            fields: status for (api, day, fields), status in
            getattr(provider, 'market_daily_supplemental_status', {}).items()
            if api == 'daily_basic' and day == date}
    if exception:
        result['historical_industry'] = None
        result['historical_industry_status'] = 'accepted_historical_source_gap'
        result['tushare_status']['index_member_all'] = 'accepted_historical_source_gap'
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
        self.market_daily = {api: {} for api in self.settings.get('market_daily_apis', [])}
        self.market_daily_paths, self.market_daily_ready = {}, False
        self.market_daily_supplemental_status = {}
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
        if not hasattr(job, 'api_unavailable_until'):
            job.api_unavailable_until = {}
        self.cache_job.api_unavailable_until = job.api_unavailable_until
        self.cache_job.started = job.started
        job.cancelled = self.cache_job.cancelled = Event()

    def parallel_market_requests(self, requests):
        """Run a bounded window of independent trade-date requests."""
        workers = int(self.settings.get('market_daily_workers', self.settings.get('api_workers', 1)))
        if not 1 <= workers <= 8:
            raise ValueError('market daily workers must be between 1 and 8')

        def fetch(spec):
            api, trade_date, fields = spec
            self.job.check()
            try:
                wrapped, path = api_request(self.cache_job, api, {'trade_date': trade_date}, fields)
                return api, trade_date, fields, wrapped, path, None
            except RuntimeError as error:
                return api, trade_date, fields, None, None, error

        iterator = iter(requests)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            pending = set()
            for _ in range(workers):
                try:
                    pending.add(pool.submit(fetch, next(iterator)))
                except StopIteration:
                    break
            while pending:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    yield future.result()
                    try:
                        pending.add(pool.submit(fetch, next(iterator)))
                    except StopIteration:
                        pass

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
            optional = {'namechange', 'stock_basic', 'index_member_all', 'stk_limit', 'moneyflow',
                        'margin_detail', 'block_trade', 'daily', 'daily_basic'}
            if api not in optional or api not in self.settings.get('nonblocking_apis', []):
                raise
            # Failure evidence is separate from successful API caches. Never
            # cache a failed request as a valid empty supplier response.
            self.job.check()
            path = self.job.reports / str(self.year) / 'metadata_failures' / (
                params['ts_code']+'.'+api+'.'+params.get('is_new','all')+'.json')
            transient_code = next((code for code in (429, 500, 502, 503, 504)
                                   if 'transient error code {}'.format(code) in str(error)), None)
            status = ('provider_unavailable_{}'.format(transient_code) if transient_code else
                      'deferred_performance' if 'deferred_performance:' in str(error) else 'request_failed')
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
        self.daily_apis = list(dict.fromkeys(self.job.c['features']['sample_daily_apis'] +
                                           self.job.c['features']['training_daily_apis']))
        self.fetch_market_daily()
        for api, groups in self.settings.get('market_daily_supplemental_fields', {}).items():
            if api in self.market_daily:
                for fields in groups:
                    self.supplement_market_daily_fields(api, fields, required=False)
        self.active_code = None
        self.total_queries = 0
        manifest = {'year': self.year, 'status': 'calendar_and_market_daily_prepared_security_metadata_on_demand',
            'dates': self.dates, 'successful_requests': self.completed, 'rows': self.row_count,
            'dependencies': list(self.dependencies.values()),
            'market_daily_acquisition': 'trade_date_full_market_response_per_field_group',
            'market_daily_apis': sorted(self.market_daily),
            'market_daily_supplemental_status': {
                '{}:{}:{}'.format(api, trade_date, fields): status
                for (api, trade_date, fields), status in self.market_daily_supplemental_status.items()},
            'acquisition': 'trade_date_bulk_for_daily_apis; per_security_for_other_metadata',
            'historical_revisions_certified': False}
        save(self.job.reports / str(self.year) / 'metadata_manifest.json', manifest)
        return manifest

    def fetch_market_daily(self):
        """Fetch each documented full-market daily endpoint once per trade date."""
        apis = [api for api in self.settings.get('market_daily_apis', [])
                if api in self.daily_apis]
        if not apis:
            self.market_daily_ready = True
            return
        requests = [(api, trade_date, self.settings.get('fields', {}).get(api, ''))
                    for trade_date in self.dates for api in apis]
        for api, trade_date, fields, wrapped, cache_path, error in self.parallel_market_requests(requests):
                indexed = {}
                self.job.check()
                params = {'trade_date': trade_date}
                if error is not None:
                    failure_path = self.job.reports / str(self.year) / 'metadata_failures' / (
                        '{}.{}.json'.format(api, trade_date))
                    status = ('deferred_performance' if 'offline cache missing:' in str(error)
                              else 'request_failed')
                    save(failure_path, {'status': status, 'api': api,
                        'params': params, 'reason': str(error),
                        'observed_at': datetime.now(timezone.utc).isoformat()})
                    self.market_daily_paths[(api, trade_date)] = failure_path
                    self.failure_statuses[str(failure_path)] = status
                    self.dependencies[str(failure_path)] = {'path': str(failure_path), 'sha256': sha(failure_path)}
                    self.market_daily[api][trade_date] = indexed
                    continue
                rows = api_rows(wrapped)
                response_limit = self.settings['response_limits'][api]
                if len(rows) >= response_limit:
                    failure_path = self.job.reports / str(self.year) / 'metadata_failures' / (
                        '{}.{}.json'.format(api, trade_date))
                    status = 'possible_truncation_at_documented_response_limit'
                    save(failure_path, {'status': status, 'api': api, 'params': params,
                        'record_count': len(rows), 'response_limit': response_limit,
                        'reason': 'The documented interface has no limit/offset paging parameters; this response cannot be proven complete.',
                        'observed_at': datetime.now(timezone.utc).isoformat()})
                    self.market_daily_paths[(api, trade_date)] = failure_path
                    self.failure_statuses[str(failure_path)] = status
                    self.dependencies[str(failure_path)] = {'path': str(failure_path), 'sha256': sha(failure_path)}
                    self.market_daily[api][trade_date] = indexed
                    continue
                for row in rows:
                    code = str(row.get('ts_code') or '')
                    if (not re.fullmatch(r'\d{6}\.(?:SZ|SH|BJ)', code) or
                            row.get('trade_date') != trade_date):
                        raise ValueError('market-wide daily row identity/date mismatch: {} {}'.format(api, trade_date))
                    if code in indexed:
                        raise ValueError('duplicate market-wide daily security: {} {} {}'.format(api, trade_date, code))
                    indexed[code] = row
                self.dependencies[str(cache_path)] = {'path': str(cache_path), 'sha256': sha(cache_path)}
                self.market_daily_paths[(api, trade_date)] = cache_path
                self.completed += 1
                self.row_count += len(rows)
                rss_bytes = working_set_bytes()
                if (self.row_count > self.settings['max_total_rows'] or
                        rss_bytes > self.settings['max_memory_bytes']):
                    raise RuntimeError('market-wide daily metadata memory/row budget exceeded')
                save(self.job.reports / str(self.year) / 'metadata_progress.json', {
                    'phase': 'fetching_market_daily', 'year': self.year,
                    'trade_date': trade_date, 'api': api,
                    'successful_requests': self.completed, 'rows': self.row_count,
                    'working_set_bytes': rss_bytes})
                self.market_daily[api][trade_date] = indexed
                print('Tushare bulk {} {} rows={}'.format(api, trade_date, len(indexed)), flush=True)
        self.market_daily_ready = True

    def supplement_market_daily_fields(self, api, fields, required=False):
        """Join a small, separately requested field group to a dated market batch."""
        if api not in self.market_daily or not self.market_daily_ready:
            raise ValueError('market-wide daily base response is not ready: ' + api)
        completed = 0

        def write_progress(trade_date, status):
            save(self.job.reports / str(self.year) / 'metadata_progress.json', {
                'phase': 'fetching_market_daily_supplemental', 'year': self.year,
                'trade_date': trade_date, 'api': api, 'fields': fields, 'status': status,
                'supplemental_completed': completed, 'supplemental_total': len(self.dates),
                'successful_requests': self.completed, 'rows': self.row_count,
                'working_set_bytes': working_set_bytes(),
                'updated_at': datetime.now(timezone.utc).isoformat()})

        requests = [(api, trade_date, fields) for trade_date in self.dates]
        for api, trade_date, fields, wrapped, cache_path, error in self.parallel_market_requests(requests):
            self.job.check()
            if error is not None:
                status = ('deferred_performance' if 'offline cache missing:' in str(error)
                          else 'request_failed')
                failure_path = self.job.reports / str(self.year) / 'metadata_failures' / (
                    '{}.{}.supplement-{}.json'.format(api, trade_date, hashlib.sha256(fields.encode()).hexdigest()[:12]))
                save(failure_path, {'status': status, 'api': api,
                    'params': {'trade_date': trade_date, 'fields': fields}, 'reason': str(error),
                    'observed_at': datetime.now(timezone.utc).isoformat()})
                self.dependencies[str(failure_path)] = {'path': str(failure_path), 'sha256': sha(failure_path)}
                self.failure_statuses[str(failure_path)] = status
                self.market_daily_supplemental_status[(api, trade_date, fields)] = status
                if required:
                    raise RuntimeError('required Tushare daily fields unavailable: {} {}'.format(api, trade_date)) from error
                completed += 1
                write_progress(trade_date, status)
                continue
            rows = api_rows(wrapped)
            if len(rows) >= self.settings['response_limits'][api]:
                status = 'possible_truncation_at_documented_response_limit'
                failure_path = self.job.reports / str(self.year) / 'metadata_failures' / (
                    '{}.{}.supplement-{}.json'.format(api, trade_date, hashlib.sha256(fields.encode()).hexdigest()[:12]))
                save(failure_path, {'status': status, 'api': api,
                    'params': {'trade_date': trade_date, 'fields': fields}, 'record_count': len(rows),
                    'response_limit': self.settings['response_limits'][api],
                    'reason': 'supplemental response reached the documented row limit'})
                self.dependencies[str(failure_path)] = {'path': str(failure_path), 'sha256': sha(failure_path)}
                self.failure_statuses[str(failure_path)] = status
                self.market_daily_supplemental_status[(api, trade_date, fields)] = status
                if required:
                    raise ValueError('required supplemental daily response reached row limit')
                completed += 1
                write_progress(trade_date, status)
                continue
            supplemental = {}
            for row in rows:
                code = str(row.get('ts_code') or '')
                if (not re.fullmatch(r'\d{6}\.(?:SZ|SH|BJ)', code) or
                        row.get('trade_date') != trade_date or code in supplemental):
                    raise ValueError('invalid supplemental market-wide daily row: {} {}'.format(api, trade_date))
                supplemental[code] = row
            base = self.market_daily[api].get(trade_date, {})
            if set(supplemental) != set(base):
                status = 'security_coverage_mismatch'
                failure_path = self.job.reports / str(self.year) / 'metadata_failures' / (
                    '{}.{}.supplement-{}.json'.format(api, trade_date, hashlib.sha256(fields.encode()).hexdigest()[:12]))
                save(failure_path, {'status': status, 'api': api,
                    'params': {'trade_date': trade_date, 'fields': fields},
                    'base_security_count': len(base), 'supplemental_security_count': len(supplemental),
                    'missing_codes': sorted(set(base) - set(supplemental))[:100],
                    'unexpected_codes': sorted(set(supplemental) - set(base))[:100]})
                self.dependencies[str(failure_path)] = {'path': str(failure_path), 'sha256': sha(failure_path)}
                self.failure_statuses[str(failure_path)] = status
                self.market_daily_supplemental_status[(api, trade_date, fields)] = status
                if required:
                    raise ValueError('required supplemental daily response security coverage mismatch')
                completed += 1
                write_progress(trade_date, status)
                continue
            for code, row in base.items():
                other = supplemental.get(code)
                if other is None:
                    raise ValueError('supplemental coverage check changed unexpectedly')
                for key in ('ts_code', 'trade_date'):
                    if other.get(key) != row.get(key):
                        raise ValueError('supplemental market-wide daily key mismatch')
                row.update({key: value for key, value in other.items() if key not in ('ts_code', 'trade_date')})
            self.dependencies[str(cache_path)] = {'path': str(cache_path), 'sha256': sha(cache_path)}
            self.market_daily_supplemental_status[(api, trade_date, fields)] = 'available'
            self.completed += 1
            completed += 1
            write_progress(trade_date, 'available')
            print('Tushare supplemental {} {} rows={}'.format(api, trade_date, len(rows)), flush=True)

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
        if api in self.market_daily:
            trade_date = params['trade_date']
            code = params['ts_code']
            path = self.market_daily_paths.get((api, trade_date))
            if path is None:
                raise ValueError('bulk Tushare daily data was not prepared: {} {}'.format(api, trade_date))
            row = self.market_daily[api].get(trade_date, {}).get(code)
            rows = [row] if row is not None else []
            fields = list(row) if row else []
            wrapped = {'response': {'data': {'fields': fields,
                'items': [[r.get(k) for k in fields] for r in rows]}}}
            if Path(path).parent.name == 'metadata_failures':
                wrapped['acquisition_error'] = True
                wrapped['acquisition_status'] = self.failure_statuses.get(str(path), 'request_failed')
            return wrapped, Path(path)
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
            'queries': manifest['successful_requests'], 'rows': manifest['rows']}


def prior_turnover_inputs(job, year):
    """Read the recorded trading calendar and hash-checked daily share caches."""
    calendars, inputs = {}, {}
    for y in (year - 1, year):
        paths = (job.reports / str(y) / 'metadata_manifest.json',
                 job.reports.parent / str(y) / 'metadata_manifest.json')
        path = next((p for p in paths if p.is_file()), None)
        if path is None:
            if y == year and hasattr(job, 'reports'):
                # A standalone sample can precede cache preparation.
                return {}, {}, {}
            continue
        manifest = json.loads(path.read_text(encoding='utf-8'))
        calendars[y] = sorted(manifest['dates'])
        wanted = set(calendars[y] if y == year else calendars[y][-1:])
        for entry in manifest['dependencies']:
            job.check()
            f = Path(entry['path'])
            if f.parent.name != 'daily_basic':
                continue
            with gzip.open(f, 'rt', encoding='utf-8') as h:
                wrapper = json.load(h, parse_float=Decimal)
            request = wrapper['request']
            day = request['params'].get('trade_date')
            if day not in wanted or 'float_share' not in request['fields'].split(','):
                continue
            if day in inputs or sha(f) != entry['sha256']:
                raise ValueError('conflicting or changed daily share cache: ' + day)
            shares = {}
            for row in api_rows(wrapper):
                code, value = row['ts_code'], row['float_share']
                if row['trade_date'] != day:
                    raise ValueError('daily share cache date mismatch: ' + day)
                if value is not None and Decimal(str(value)) > 0:
                    if code in shares and shares[code] != value:
                        raise ValueError('conflicting float shares: ' + code)
                    shares[code] = value
            inputs[day] = (shares, entry)
    candidates = {}
    for f in (job.paths['annual_cache_dir'] / 'bse_mapping').glob('*.json.gz'):
        job.check()
        with gzip.open(f, 'rt', encoding='utf-8') as h:
            wrapper = json.load(h)
        for row in api_rows(wrapper):
            old, new = row.get('o_code'), row.get('n_code')
            if old and new and CODE.fullmatch(old) and CODE.fullmatch(new) and old.endswith('.BJ') and new.startswith('920') and new.endswith('.BJ'):
                candidates.setdefault(old, {}).setdefault(new, f)
    pairs = {old: next(iter(new.items())) for old, new in candidates.items() if len(new) == 1}
    counts = {}
    for new, _ in pairs.values():
        counts[new] = counts.get(new, 0) + 1
    aliases = {}
    for old, (new, f) in pairs.items():
        if counts[new] == 1:
            aliases[old], aliases[new] = (new, f), (old, f)
    dates = calendars.get(year - 1, [])[-1:] + calendars[year]
    return dict(zip(dates[1:], dates)), inputs, aliases


def prior_turnover_reference(inputs, code, day, precision):
    previous, shares_by_date, aliases = inputs
    prior = previous.get(day)
    if prior not in shares_by_date:
        return None
    shares, evidence = shares_by_date[prior]
    lookup, mapping = code, None
    if lookup not in shares and code in aliases:
        lookup, mapping = aliases[code]
    if lookup not in shares:
        return None
    reference = {'source': 'tushare.daily_basic', 'trade_date': prior,
                 'float_share': shares[lookup], 'ts_code': lookup, 'precision': precision,
                 'cache_sha256': evidence['sha256']}
    if mapping is not None:
        reference['mapping_file'] = mapping.name
    return reference


DAILY_REPAIR_FIELDS = {
    'pe': ('pe', 'valuation'), 'pe_ttm': ('pe_ttm', 'valuation'),
    'pb': ('pb_mrq', 'valuation'), 'ps': ('ps', 'valuation'),
    'ps_ttm': ('ps_ttm', 'valuation'), 'dv_ratio': ('dividend_yield_pct', 'percent'),
    'dv_ttm': ('dividend_yield_ttm_pct', 'percent'),
    'total_share': ('total_share', 'share_capital'), 'free_share': ('free_share', 'share_capital'),
    'float_share': ('float_share', 'share_capital'),
    'total_mv': ('total_mv', 'market_value'), 'circ_mv': ('circ_mv', 'market_value'),
    'turnover_rate': ('turnover_pct', 'percent'), 'turnover_rate_f': ('turnover_free_pct', 'percent'),
    'volume_ratio': ('volume_ratio', 'valuation'),
}


def index_daily_repair_cache(job, year):
    index = {}
    for root in dict.fromkeys((job.paths['annual_cache_dir'], job.paths['cache_dir'])):
        for path in sorted((root / 'daily_basic').glob('*.json.gz')):
            job.check()
            with gzip.open(path, 'rt', encoding='utf-8') as source:
                wrapped = json.load(source)
            data = wrapped['response'].get('data') or {}
            if not set(DAILY_REPAIR_FIELDS).issubset(data.get('fields') or []):
                continue
            for day in {str(row['trade_date']) for row in api_rows(wrapped)}:
                if day.startswith(str(year)):
                    index.setdefault(day, []).append(path)
    return index


def merge_daily_repair_record(info, row, job):
    post = info['post_close']
    coverage = post['daily_basic_coverage']
    fields = set(coverage['source_fields'])
    nulls = set(coverage['null_source_fields'])
    for field, (output, category) in DAILY_REPAIR_FIELDS.items():
        if field not in row:
            continue
        fields.add(field)
        value = row[field]
        if value is not None:
            number = Decimal(str(value))
            if category == 'market_value':
                number /= 10000
            if post.get(output) is None:
                post[output] = quantized(number, decimal_places(job, category, 4))
        if post.get(output) is None:
            nulls.add(field)
        else:
            nulls.discard(field)
    fields.update(('ts_code', 'trade_date'))
    coverage['source_fields'] = sorted(fields)
    coverage['null_source_fields'] = sorted(nulls)
    coverage['missing_source_fields'] = sorted(set(coverage['missing_source_fields']) - fields)
    post.update(daily_basic_available=True, metadata_source='tushare.daily_basic',
                turnover_source='dated_daily_basic')
    post.setdefault('tushare_status', {})['daily_basic'] = 'available'


def repair_daily_indicators(job, year):
    """Reuse complete cached responses, fetch missing dates, and replace one file at a time."""
    report = job.reports / str(year)
    target = job.paths['output_root'] / str(year)
    manifest_path = report / 'manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    if manifest['adjustment_basis'] != POINT_IN_TIME_BASIS:
        raise ValueError('daily repair requires point-in-time output')
    state_path = report / 'daily-repair-checkpoint.json'
    state = json.loads(state_path.read_text(encoding='utf-8')) if state_path.is_file() else {'files': {}, 'pending': None}
    dependencies = {item['path']: item for item in manifest['dependencies']}
    index = index_daily_repair_cache(job, year)
    online = Job(job.config_path)
    online.paths['cache_dir'] = job.paths['annual_cache_dir']
    online.c['features'].update(tushare_requests_per_minute=min(
        online.c['features'].get('tushare_requests_per_minute', 200), 200),
        max_attempts=2, timeout_seconds=30)
    fields = ','.join(('ts_code', 'trade_date', 'close', *DAILY_REPAIR_FIELDS))
    for name, entry in sorted(manifest['outputs'].items()):
        job.check()
        day = name[-13:-5]
        path = target / name
        current = sha(path)
        pending = state['pending']
        if pending and pending['name'] == name and current == pending['new']:
            if entry['sha256'] not in (pending['old'], current):
                raise ValueError('conflicting daily indicator recovery: ' + name)
            entry['sha256'] = current
            dependencies.update(pending['dependencies'])
            manifest['dependencies'] = list(dependencies.values())
            save(manifest_path, manifest)
            state['files'][name], state['pending'] = pending, None
            save(state_path, state)
        if current != entry['sha256']:
            raise ValueError('daily indicator input hash mismatch: ' + name)
        if name in state['files']:
            if state['files'][name]['new'] != current:
                raise ValueError('completed daily indicator output changed: ' + name)
            continue
        if shutil.disk_usage(target).free < job.c['execution']['min_free_bytes'] + path.stat().st_size * 2:
            raise RuntimeError('insufficient space for daily indicator repair')
        evidence, batches, partial = {}, {}, {}
        def read_rows(wrapped, source):
            columns = wrapped['response']['data']['fields']
            if not {'trade_date', 'ts_code', *DAILY_REPAIR_FIELDS}.issubset(columns):
                raise ValueError('daily indicator response omitted requested columns: ' + day)
            rows = {}
            params = wrapped['request']['params']
            for row in api_rows(wrapped):
                if row['trade_date'] != day:
                    if params.get('trade_date') == day:
                        raise ValueError('batch returned a different trade date: ' + day)
                    continue
                code = row['ts_code']
                if not CODE.fullmatch(code) or code in rows or (params.get('ts_code') and params['ts_code'] != code):
                    raise ValueError('invalid daily indicator key: ' + str(code))
                rows[code] = row
            evidence[str(source)] = {'path': str(source), 'sha256': cached_sha(job, source)}
            return rows

        for source in index.get(day, ()):
            with gzip.open(source, 'rt', encoding='utf-8') as cached:
                wrapped = json.load(cached, parse_float=Decimal)
            rows = read_rows(wrapped, source)
            request = wrapped['request']['params']
            if request.get('trade_date') == day and not request.get('ts_code'):
                key = request.get('offset', 0), request.get('limit', 6000)
                if key not in batches or len(rows) > len(batches[key]):
                    batches[key] = rows
            else:
                for code, row in rows.items():
                    partial.setdefault(code, row)

        first, second = batches.get((0, 5000)), batches.get((5000, 5000))
        candidates = {}
        if first and len(first) == 5000 and second is not None and len(second) < 5000 and not first.keys() & second.keys():
            candidates = {**first, **second}
        if not candidates:
            for offset in (0, 5000):
                wrapped, source = api_request(online, 'daily_basic',
                    {'trade_date': day, 'limit': 5000, 'offset': offset}, fields, refresh_empty=True)
                rows = read_rows(wrapped, source)
                if candidates.keys() & rows.keys() or len(rows) > 5000:
                    raise ValueError('invalid daily indicator pagination: ' + day)
                candidates.update(rows)
                if len(rows) < 5000:
                    break
            else:
                raise ValueError('daily indicator pagination exceeded bound: ' + day)
            if not candidates:
                raise ValueError('empty daily indicator batch: ' + day)
        for code, row in partial.items():
            candidates.setdefault(code, row)
        temp = target / ('.' + name + '.daily-repair.tmp')
        missing = dict.fromkeys((output for output, _ in DAILY_REPAIR_FIELDS.values()), 0)
        records = 0
        try:
            with path.open('rb') as src, temp.open('wb') as dst:
                for line in src:
                    prefix, marker, tail = line.partition(b',"d":[')
                    _, end, identity = tail.rpartition(b'],"code":')
                    if not marker or not end:
                        raise ValueError('invalid output record: ' + name)
                    code = json.loads(b'{"code":' + identity.rstrip(b'\r\n')[:-1])['code']
                    header = json.loads(prefix + b'}}', parse_float=Decimal)
                    info = header[code[:6]]['i']
                    if info['trade_date'] != day:
                        raise ValueError('invalid daily record date: ' + name)
                    if code in candidates:
                        merge_daily_repair_record(info, candidates[code], job)
                        line = json_text(header).encode('utf-8')[:-2] + marker + tail
                    for field in missing:
                        missing[field] += info['post_close'].get(field) is None
                    dst.write(line)
                    records += 1
                dst.flush()
                os.fsync(dst.fileno())
            if records != entry['security_days']:
                raise ValueError('daily indicator repair changed coverage: ' + name)
            pending = {'name': name, 'old': current, 'new': sha(temp),
                       'missing': missing, 'dependencies': evidence}
            state['pending'] = pending
            save(state_path, state)
            os.replace(temp, path)
            if sha(path) != pending['new']:
                raise ValueError('daily indicator replacement hash mismatch: ' + name)
            entry['sha256'] = pending['new']
            dependencies.update(evidence)
            manifest['dependencies'] = list(dependencies.values())
            save(manifest_path, manifest)
            state['files'][name], state['pending'] = pending, None
            save(state_path, state)
        finally:
            temp.unlink(missing_ok=True)
        save(report / 'daily-repair-progress.json', {'year': year, 'pid': os.getpid(),
             'files_completed': len(state['files']), 'files_total': len(manifest['outputs']), 'last_date': day})
    missing = {key: sum(f['missing'][key] for f in state['files'].values())
               for key, _ in DAILY_REPAIR_FIELDS.values()}
    result = {'status': 'complete', 'year': year, 'files_completed': len(state['files']),
              'missing': missing, 'missing_pct': {
                  key: round(100 * value / manifest['security_days'], 6) for key, value in missing.items()}}
    save(report / 'daily-repair-progress.json', result)
    return result


def repair_minute_turnover(job, year):
    """Update published minute turnover one hash-verified trading day at a time."""
    target = job.paths['output_root'] / str(year)
    report = job.reports / str(year)
    manifest_path = report / 'manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    if manifest['adjustment_basis'] != POINT_IN_TIME_BASIS:
        raise ValueError('repair requires point-in-time output')
    state_path = report / 'turnover-repair-checkpoint.json'
    state = json.loads(state_path.read_text(encoding='utf-8')) if state_path.exists() else {'files': {}, 'pending': None}
    inputs = prior_turnover_inputs(job, year)
    precision = decimal_places(job, 'percent', 4)
    estimated = missing = 0

    for name, entry in sorted(manifest['outputs'].items()):
        job.check()
        path = target / name
        day = name[-13:-5]
        temp = target / ('.' + name + '.turnover.tmp')
        current = sha(path)
        pending = state['pending']
        if pending and pending['name'] == name and current == pending['new']:
            if entry['sha256'] not in (pending['old'], current):
                raise ValueError('conflicting manifest during recovery: ' + name)
            entry['sha256'] = current
            save(manifest_path, manifest)
            state['files'][name] = pending
            state['pending'] = None
            save(state_path, state)
        if current != entry['sha256']:
            raise ValueError('daily output hash mismatch: ' + name)
        completed = state['files'].get(name)
        if completed:
            if completed['new'] != current:
                raise ValueError('completed turnover output changed: ' + name)
            estimated += completed['estimated']
            missing += completed['missing']
            continue
        if shutil.disk_usage(target).free < job.c['execution']['min_free_bytes'] + path.stat().st_size * 2:
            raise RuntimeError('insufficient space for atomic turnover repair')
        daily_estimated = daily_missing = records = 0
        try:
            with path.open('rb') as src, temp.open('wb') as dst:
                for line in src:
                    prefix, marker, tail = line.partition(b',"d":[')
                    bars, end, identity = tail.rpartition(b'],"code":')
                    if not marker or not end:
                        raise ValueError('unsupported minute record format: ' + name)
                    code = json.loads(b'{"code":' + identity.rstrip(b'\r\n')[:-1])['code']
                    header = json.loads(prefix + b'}}', parse_float=Decimal)
                    symbol, record = next(iter(header.items()))
                    info = record['i']
                    if not CODE.fullmatch(code) or symbol != code[:6] or info['trade_date'] != day:
                        raise ValueError('unexpected record identity: ' + name)
                    ref = prior_turnover_reference(inputs, code, day, precision)
                    rows = bars[1:-1].split(b'],[') if bars.startswith(b'[') and bars.endswith(b']') else []
                    if not rows:
                        raise ValueError('missing minute rows: ' + name)
                    records += 1
                    if ref is None:
                        if any(row.rsplit(b',', 1)[1] != b'null' for row in rows):
                            raise ValueError('missing denominator for existing minute turnover')
                        daily_missing += len(rows)
                        dst.write(line)
                        continue
                    info['minute_turnover_reference'] = ref
                    info['minute_turnover_status'] = 'estimated_prior_session_float_share'
                    parts = []
                    num, den = Decimal(str(ref['float_share'])).as_integer_ratio()
                    scale = 10 ** precision
                    scaled_den = den * scale
                    for row in rows:
                        first, _ = row.rsplit(b',', 1)
                        cols = first.split(b',')
                        if len(cols) != 10:
                            raise ValueError('expected ten original minute columns')
                        volume = cols[5]
                        if volume.isdigit():
                            rounded = (2 * int(volume) * scaled_den + num) // (2 * num)
                            whole, fraction = divmod(rounded, scale)
                            value = (str(whole) + ('.' + str(fraction).zfill(precision).rstrip('0')
                                                   if fraction else '')).encode('ascii')
                        else:
                            value = json_text(minute_turnover(
                                Decimal(volume.decode('ascii')), ref['float_share'], precision)).encode('ascii')
                        parts.append(first + b',' + value)
                    daily_estimated += len(rows)
                    dst.write(json_text(header).encode('utf-8')[:-2] + marker +
                              b'[' + b'],['.join(parts) + b']' + end + identity)
                dst.flush()
                os.fsync(dst.fileno())
            if records != entry['security_days'] or daily_estimated + daily_missing != entry['minutes']:
                raise ValueError('minute repair changed daily coverage: ' + name)
            pending = {'name': name, 'old': current, 'new': sha(temp),
                       'estimated': daily_estimated, 'missing': daily_missing}
            state['pending'] = pending
            save(state_path, state)
            os.replace(temp, path)
            if sha(path) != pending['new']:
                raise ValueError('daily replacement hash mismatch: ' + name)
            entry['sha256'] = pending['new']
            save(manifest_path, manifest)
            state['files'][name] = pending
            state['pending'] = None
            save(state_path, state)
        finally:
            temp.unlink(missing_ok=True)
        estimated += daily_estimated
        missing += daily_missing
        save(report / 'turnover-repair-progress.json', {
            'year': year, 'pid': os.getpid(), 'files_completed': len(state['files']),
            'files_total': len(manifest['outputs']), 'estimated': estimated, 'missing': missing})
    if estimated + missing != manifest['minutes']:
        raise ValueError('minute turnover annual coverage differs')
    result = {'status': 'complete', 'year': year, 'files_completed': len(state['files']),
              'files_total': len(manifest['outputs']), 'estimated': estimated, 'missing': missing,
              'estimated_pct': round(100 * estimated / manifest['minutes'], 6),
              'missing_pct': round(100 * missing / manifest['minutes'], 6)}
    save(report / 'turnover-repair-progress.json', result)
    return result


def verify_point_in_time_metadata(info, minutes):
    trade_date = info['trade_date']
    if (info.get('adjustment_basis') != POINT_IN_TIME_BASIS or
            info.get('adjustment_basis_uses_future_actions') is not False or
            not info.get('adjustment_anchor_date') or info['adjustment_anchor_date'] > trade_date):
        raise ValueError('historical adjustment or intraday turnover evidence invalid')
    ref = info.get('minute_turnover_reference')
    if ref is not None and (info.get('minute_turnover_status') != 'estimated_prior_session_float_share' or
            ref['trade_date'] >= trade_date or ref['source'] != 'tushare.daily_basic' or
            Decimal(str(ref['float_share'])) <= 0):
        raise ValueError('invalid prior-session turnover evidence')
    for index, row in enumerate(minutes):
        actual = Decimal(str(row[10])) if row[10] is not None else None
        expected = minute_turnover(row[5], ref['float_share'] if ref else None,
                                   ref['precision'] if ref else 4)
        if actual != expected:
            raise ValueError('minute turnover mismatch for {} {} row {}: actual={}, expected={}, reference={}'.format(
                info.get('code', ''), trade_date, index, actual, expected, ref))
    if POST_CLOSE_FIELDS.intersection(info) or not isinstance(info.get('post_close'), dict):
        raise ValueError('same-day close data must be isolated from intraday fields')
    checked = dict(info)
    reference_only = checked.pop('reference_only_fields', [])
    fields = {'name': ('name', ''), 'industry_name': ('industry', None),
              'sector_list': ('sector_list', [])}
    if (not isinstance(reference_only, list) or
            any(field not in fields or not info.get(field) or
                field not in info.get('point_in_time_reference_withheld', [])
                for field in reference_only)):
        raise ValueError('invalid display-only metadata fields')
    for field in reference_only:
        prefix, missing_value = fields[field]
        checked[field] = missing_value
        checked[prefix + '_source'] = ''
        checked[prefix + '_as_of_date'] = ''
        checked.pop(prefix + '_available_date', None)
        if field == 'sector_list':
            checked.pop('sector_list_scope', None)
    checked.pop('industry_available_date', None)
    checked.pop('sector_list_available_date', None)
    protected = dict(checked)
    protect_record_metadata(protected, trade_date)
    if (protected != checked and
            set(protected.get('point_in_time_reference_withheld', [])) !=
            set(checked.get('point_in_time_reference_withheld', []))):
        raise ValueError('point-in-time metadata availability evidence invalid')


def verify_annual_day(job, code, date, raw, payload, factor, anchor, anchor_date=None):
    """Independent source-backed arithmetic on the exact serialized output."""
    parsed = json.loads(payload, parse_float=Decimal, parse_int=Decimal)
    record = parsed[code.split('.')[0]]
    info, minutes = record['i'], record['d']
    if record['code'] != code or info['trade_date'] != date or len(raw) != len(minutes):
        raise ValueError('annual output identity/coverage mismatch')
    if job.c.get('point_in_time'):
        verify_point_in_time_metadata(info, minutes)
        if info['adjustment_anchor_date'] != anchor_date:
            raise ValueError('historical anchor date differs from source')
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
        day_info = info['post_close'] if job.c.get('point_in_time') else info
        if day_info['daily_volume'] * 100 != volume:
            raise ValueError('annual daily volume changed')
        if abs(day_info['daily_amount'] * 10000 - amount) > amount_rounding_tolerance(job):
            raise ValueError('annual daily amount rounding exceeded')
    return record


def validate_year(job, year, target=None, manifest=None, require_basic_metadata=True, *,
                  allow_reference_drift=False):
    point_in_time = job.c.get('point_in_time', False)
    target = target or job.paths['output_root'] / str(year)
    report_dir = job.reports / str(year)
    if manifest is None:
        manifest = json.loads((report_dir / 'manifest.json').read_text(encoding='utf-8'))
    if manifest.get('source_arithmetic_checked') is not True:
        raise ValueError('annual source-backed arithmetic evidence missing')
    if (sha(job.archive(year)) != manifest['source_sha256'] or
            latest_factor_digest(job) != manifest['latest_factor_sha256']):
        raise ValueError('annual source/latest mapping changed')
    if {p.name for p in target.iterdir()} != set(manifest['outputs']):
        raise ValueError('annual daily file coverage mismatch')
    count, minutes = 0, 0
    if point_in_time and manifest.get('adjustment_basis') != POINT_IN_TIME_BASIS:
        raise ValueError('historical adjustment evidence missing')
    missing_basic = {'name': 0, 'industry_name': 0, 'sector_list': 0}
    accepted_metadata_exceptions = {}
    quarantined_days = set()
    expected_quarantines = {(rule['code'], rule['trade_date'])
                            for rule in job.c.get('source_price_quarantines', [])
                            if rule.get('year') == year}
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
                if require_basic_metadata or point_in_time:
                    wrapped = json.loads(line)
                    if not isinstance(wrapped, dict) or len(wrapped) != 1:
                        raise ValueError('annual row must contain one security record')
                    record = next(iter(wrapped.values()))
                    info = record.get('i') if isinstance(record, dict) else None
                    if not isinstance(info, dict):
                        raise ValueError('annual record is missing its basic info object')
                    code = str(record.get('code') or (symbol + '.' + info.get('market', ''))).upper()
                    quality = info.get('source_price_quality')
                    if (code, info.get('trade_date')) in expected_quarantines:
                        if not isinstance(quality, dict) or quality.get('status') != 'quarantined':
                            raise ValueError('configured source quarantine is missing: {} {}'.format(
                                code, info.get('trade_date')))
                        quarantined_days.add((code, info['trade_date']))
                    elif quality is not None:
                        raise ValueError('unconfigured source quarantine in output: {} {}'.format(
                            code, info.get('trade_date')))
                    exception = metadata_exception_for(job, code, info.get('trade_date', ''))
                    missing_fields = set()
                    if not info.get('name'):
                        missing_fields.add('name')
                    if not info.get('industry_name'):
                        missing_fields.add('industry_name')
                    if not isinstance(info.get('sector_list'), list) or not info['sector_list']:
                        missing_fields.add('sector_list')
                    if point_in_time:
                        verify_point_in_time_metadata(info, record['d'])
                        for field in missing_fields:
                            missing_basic[field] += 1
                        continue
                    accepted_fields = (set(exception['missing_fields']) if exception else set())
                    if exception:
                        recorded_exception = info.get('basic_metadata_exception')
                        if (not isinstance(recorded_exception, dict) or
                                recorded_exception.get('reason') != exception['reason']):
                            raise ValueError('configured metadata exception is missing from output: ' + code)
                        if ('industry_name' in accepted_fields and info.get('industry_name') or
                                'sector_list' in accepted_fields and info.get('sector_list')):
                            raise ValueError('ignored historical metadata fields must remain empty: ' + code)
                    accepted = (exception is not None and 'name' not in missing_fields and
                                missing_fields.issubset(accepted_fields) and
                                isinstance(info.get('basic_metadata_exception'), dict) and
                                info['basic_metadata_exception'].get('reason') == exception['reason'])
                    for field in missing_fields:
                        if accepted and field in accepted_fields:
                            accepted_metadata_exceptions[field] = accepted_metadata_exceptions.get(field, 0) + 1
                        else:
                            missing_basic[field] += 1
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
    if require_basic_metadata and any(missing_basic.values()):
        raise ValueError('annual basic metadata incomplete: ' + json.dumps(missing_basic, ensure_ascii=False))
    if quarantined_days != expected_quarantines:
        raise ValueError('annual quarantined source-day coverage differs')
    factor_total = len(manifest['factor_hashes'])
    for factor_index, (code, digest) in enumerate(manifest['factor_hashes'].items(), 1):
        job.check()
        if job.factor_digest(code) != digest:
            raise ValueError('annual historical factors changed')
        if factor_index % 500 == 0 or factor_index == factor_total:
            save(report_dir / 'progress.json', {'phase': 'validating_factor_hashes', 'pid': os.getpid(),
                'items_checked': factor_index, 'items_total': factor_total})
    dependency_total = len(manifest['dependencies'])
    reference_drift = []
    reference_file = job.c['features'].get('local_metadata_reference_file')
    reference_path = Path(reference_file).resolve() if reference_file and allow_reference_drift else None
    for dependency_index, evidence in enumerate(manifest['dependencies'], 1):
        job.check()
        dependency_path = Path(evidence['path'])
        current_hash = sha(dependency_path)
        if current_hash != evidence['sha256']:
            if not point_in_time or reference_path is None or dependency_path.resolve() != reference_path:
                raise ValueError('annual dependency changed')
            reference_drift.append({'path': evidence['path'], 'published_sha256': evidence['sha256'],
                                    'observed_sha256': current_hash})
        if dependency_index % 25 == 0 or dependency_index == dependency_total:
            save(report_dir / 'progress.json', {'phase': 'validating_dependencies', 'pid': os.getpid(),
                'items_checked': dependency_index, 'items_total': dependency_total})
    return {'status': 'full_year_source_pass', 'year': year, 'files': len(manifest['outputs']),
            'source_archive_securities': manifest.get('source_archive_securities', manifest['source_securities']),
            'source_securities': manifest['source_securities'],
            'excluded_source_securities': manifest.get('excluded_source_securities', 0),
            'excluded_codes': manifest.get('excluded_codes', {}), 'security_days': count,
            'minutes': minutes, 'source_price_replay_pass': True,
            'no_trading_activity_codes': manifest.get('no_trading_activity_codes', {}),
            'source_volume_amount_pass': True, 'output_readback_hashes_pass': True,
            'point_in_time_rules_checked': point_in_time,
            'reference_only_dependency_drift': reference_drift,
            'basic_metadata_complete': not any(missing_basic.values()),
            'basic_metadata_missing': missing_basic,
            'accepted_basic_metadata_exceptions': accepted_metadata_exceptions,
            'supplier_differences': manifest['supplier_differences'],
            'missing_daily_metadata': manifest['missing_daily_metadata'],
            'missing_daily_basic': manifest['missing_daily_basic'],
            'provider_parity_pass': manifest['supplier_differences'] == 0 and
                                    manifest['missing_daily_metadata'] == 0}


def cached_basic_reference(job, year, codes):
    """Index local provider evidence once for the annual display repair."""
    mappings, rows, boards, dated = {}, {}, {}, {}
    cutoff = str(year)
    for api in ('bse_mapping', 'namechange', 'index_member_all', 'stock_basic', 'bak_basic'):
        for path in sorted((job.paths['annual_cache_dir'] / api).glob('*.json.gz')):
            job.check()
            with gzip.open(path, 'rt', encoding='utf-8') as source:
                wrapped = json.load(source)
            stamp = wrapped.get('fetched_at', '')[:10].replace('-', '')
            for row in api_rows(wrapped):
                code = row.get('ts_code')
                if api == 'bse_mapping':
                    old, new = row.get('o_code'), row.get('n_code')
                    if old in codes and new and CODE.fullmatch(new) and new.startswith('920') and new.endswith('.BJ'):
                        mappings.setdefault(old, set()).add(new)
                elif code in codes or (code and code.startswith('920') and code.endswith('.BJ')):
                    if api == 'bak_basic':
                        day = row.get('trade_date') or ''
                        if day.startswith(cutoff):
                            dated.setdefault((code, day), set()).add((row.get('name'), row.get('industry')))
                    else:
                        rows.setdefault((api, code), {})[json_text(row)] = (row, stamp)
    aliases = {old: next(iter(new)) for old, new in mappings.items() if len(new) == 1}
    snapshots, _ = local_basic_metadata(job, set(codes) | set(aliases.values()), require_all=False)
    for code in codes:
        key = aliases.get(code, code)
        boards[code] = tuple(rows.get(('index_member_all', key), {}).values())

    def resolve(code, day, field):
        key = aliases.get(code, code)
        ref = snapshots.get(key, {})
        if field == 'name':
            events = [(row['start_date'], row['name']) for row, _ in rows.get(('namechange', key), {}).values()
                      if row.get('name') and row.get('start_date') and row['start_date'] <= day
                      and (not row.get('end_date') or day <= row['end_date'])]
            if events:
                latest = max(date for date, _ in events)
                names = {name for date, name in events if date == latest}
                if len(names) == 1:
                    return next(iter(names)), 'tushare.namechange', latest
        else:
            memberships = {}
            for row, _ in boards.get(code, ()):
                start = row.get('in_date')
                if start and start <= day and (not row.get('out_date') or day <= row['out_date']):
                    levels = tuple(row.get('l{}_name'.format(level)) for level in (1, 2, 3))
                    if levels[1] or levels[0]:
                        memberships.setdefault(start, set()).add(levels)
            if memberships:
                latest = max(memberships)
                if len(memberships[latest]) == 1:
                    levels = next(iter(memberships[latest]))
                    value = ((levels[1] or levels[0]) if field == 'industry_name'
                             else ['SW{}:{}'.format(level, name)
                                   for level, name in enumerate(levels, 1) if name])
                    return value, 'tushare.index_member_all:SW', latest
        prefix = 'industry' if field == 'industry_name' else field
        if field != 'sector_list':
            ix = 0 if field == 'name' else 1
            values = {pair[ix] for pair in dated.get((key, day), ()) if pair[ix]}
            if len(values) == 1:
                return next(iter(values)), 'tushare.bak_basic', day
        if ref.get(field):
            return ref[field], ref[prefix + '_source'], ref[prefix + '_date']
        if field != 'sector_list':
            column = 'industry' if field == 'industry_name' else field
            candidates = {(row[column], stamp) for row, stamp in rows.get(('stock_basic', key), {}).values()
                          if isinstance(row.get(column), str) and row[column].strip() and stamp}
            if candidates:
                latest = max(stamp for _, stamp in candidates)
                values = {value for value, stamp in candidates if stamp == latest}
                if len(values) == 1:
                    return next(iter(values)), 'tushare.stock_basic', latest
        return None, '', ''

    return resolve


def repair_staging_prefetched_metadata(job, year):
    """Fill an interrupted PIT staging prefix from its accepted metadata cache."""
    stage = job.paths['output_root'] / ('.' + str(year) + '.staging')
    report = job.reports / str(year)
    records_path = (job.reports.parent / 'basic_metadata_prefetch' /
                    str(year) / 'records.jsonl')
    checkpoint_path = report / 'build-checkpoint.json'
    if not stage.is_dir() or not records_path.is_file() or not checkpoint_path.is_file():
        raise ValueError('PIT staging, prefetch records and checkpoint are required')
    references = {}
    with records_path.open(encoding='utf-8') as source:
        for line in source:
            if line.strip():
                item = json.loads(line)
                if item.get('code') and item.get('status') in ('complete', 'accepted_metadata_exception'):
                    references[item['code']] = item
    if not references:
        raise ValueError('prefetch metadata contains no accepted records')
    resolver = cached_basic_reference(job, year, set(references))
    checkpoint = json.loads(checkpoint_path.read_text(encoding='utf-8'))
    totals = {'records': 0, 'names': 0, 'industries': 0, 'sectors': 0}
    for path in sorted(stage.glob('hs_quant_base_*.json')):
        job.check()
        temp = path.with_name('.' + path.name + '.prefetch-metadata.tmp')
        changed = False
        records = 0
        with path.open('rb') as source, temp.open('wb') as output:
            for line in source:
                prefix, marker, tail = line.partition(b',"d":[')
                if not marker:
                    raise ValueError('staging record has no minute array: ' + path.name)
                header = json.loads(prefix + b'}}', parse_float=Decimal)
                symbol, record = next(iter(header.items()))
                identity = tail.rsplit(b'],"code":', 1)[-1]
                code = json.loads(b'{"code":' + identity.rstrip(b'\r\n')[:-1])['code']
                if symbol != code[:6]:
                    raise ValueError('staging record code mismatch: ' + path.name)
                info = record['i']
                reference = references.get(code)
                if reference:
                    missing = list(info.get('point_in_time_reference_withheld') or [])
                    display_only = list(info.get('reference_only_fields') or [])
                    for field, source_key in (('name', 'name'),
                                              ('industry_name', 'industry_name'),
                                              ('sector_list', 'sector_list')):
                        value = reference.get(source_key)
                        if not info.get(field) and value:
                            info[field] = value
                            if field not in display_only and field in missing:
                                display_only.append(field)
                            prefix_name = 'industry' if field == 'industry_name' else field
                            info[prefix_name + '_source'] = reference.get(
                                field + '_source') or 'tushare.prefetched_historical_metadata'
                            info[prefix_name + '_as_of_date'] = reference.get(
                                'trade_date') or info.get('trade_date')
                            if field == 'sector_list':
                                info['sector_list_scope'] = 'prefetched_historical_reference'
                            totals[{'name': 'names', 'industry_name': 'industries',
                                    'sector_list': 'sectors'}[field]] += 1
                            changed = True
                    for field in ('industry_name', 'sector_list'):
                        prefix_name = 'industry' if field == 'industry_name' else field
                        if (field not in missing and
                                info.get(prefix_name + '_source') != 'tushare.index_member_all:SW'):
                            continue
                        value, source, effective = resolver(code, info['trade_date'], field)
                        if not value or source not in {'tushare.index_member_all:SW'}:
                            continue
                        info[field] = value
                        info[prefix_name + '_source'] = source
                        info[prefix_name + '_as_of_date'] = effective
                        info.pop(prefix_name + '_available_date', None)
                        if field == 'sector_list':
                            info['sector_list_scope'] = 'dated_SW_industry_only'
                        if field not in missing:
                            missing.append(field)
                        if field not in display_only:
                            display_only.append(field)
                            totals[{'industry_name': 'industries',
                                    'sector_list': 'sectors'}[field]] += 1
                        changed = True
                    if display_only:
                        info['reference_only_fields'] = display_only
                    else:
                        info.pop('reference_only_fields', None)
                    info['point_in_time_reference_withheld'] = missing
                    info['basic_metadata_status'] = ('point_in_time_reference_partial'
                        if missing else 'point_in_time_reference_available')
                output.write(json_text(header).encode('utf-8')[:-2] + marker + tail)
                records += 1
        if changed:
            os.replace(temp, path)
            checkpoint['output_offsets'][path.name] = path.stat().st_size
        else:
            temp.unlink(missing_ok=True)
        totals['records'] += records
    save(checkpoint_path, checkpoint)
    save(report / 'prefetch-metadata-repair.json', dict({'year': year}, **totals))
    return dict({'year': year}, **totals)


def repair_point_in_time_metadata(job, year):
    """Restore display metadata from hash-verified legacy records for the same security/day."""
    target = job.paths['output_root'] / str(year)
    report = job.reports / str(year)
    legacy_report = job.reports.parent / str(year)
    legacy_target = target.parent.parent / str(year)
    manifest_path = report / 'manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    legacy = json.loads((legacy_report / 'manifest.json').read_text(encoding='utf-8'))
    if (manifest['year'] != year or legacy['year'] != year or
            manifest['adjustment_basis'] != POINT_IN_TIME_BASIS):
        raise ValueError('repair requires matching year manifests and point-in-time output')
    acceptance_path = report / 'acceptance.json'
    acceptance = json.loads(acceptance_path.read_text(encoding='utf-8'))
    checkpoint_path = report / 'reference-repair-checkpoint.json'
    checkpoint = (json.loads(checkpoint_path.read_text(encoding='utf-8'))
                  if checkpoint_path.is_file() else {'files': {}, 'pending': None})
    # Recover an interrupted first pass before revisiting its completed files.
    state_version = checkpoint.get('version')
    old_files = dict(checkpoint.get('first_pass', {}))
    old_files.update(checkpoint.get('files', {}))
    if state_version != 3:
        pending = checkpoint.get('pending')
        if pending:
            name = pending['name']
            current = sha(target / name)
            entry = manifest['outputs'][name]
            if current == pending['new'] and entry['sha256'] in (pending['old'], pending['new']):
                entry['sha256'] = current
                save(manifest_path, manifest)
                old_files[name] = pending
            elif current != pending['old'] or entry['sha256'] != current:
                raise ValueError('unexpected hash while upgrading repair checkpoint: ' + name)
        checkpoint = {'files': {}, 'pending': None, 'version': 3, 'first_pass': old_files}
        save(checkpoint_path, checkpoint)
    first_pass = checkpoint.get('first_pass', {})
    codes = {item['code'] for item in manifest['source_security_stats']}
    resolve = cached_basic_reference(job, year, codes)
    fields = ('name', 'industry_name', 'sector_list')
    filled = dict.fromkeys(fields, 0)
    missing = dict.fromkeys(fields, 0)
    for name, entry in sorted(manifest['outputs'].items()):
        job.check()
        if shutil.disk_usage(target).free < job.c['execution']['min_free_bytes'] + (target / name).stat().st_size * 2:
            raise RuntimeError('insufficient free space for atomic daily repair')
        path = target / name
        temp = path.with_name('.' + name + '.reference.tmp')
        current = sha(path)
        pending = checkpoint['pending']
        if pending and pending['name'] == name:
            if current == pending['new'] and entry['sha256'] in (pending['old'], pending['new']):
                entry['sha256'] = current
                save(manifest_path, manifest)
                checkpoint['files'][name] = pending
                checkpoint['pending'] = None
                save(checkpoint_path, checkpoint)
            elif current != pending['old'] or entry['sha256'] != current:
                raise ValueError('unexpected daily hash during repair recovery: ' + name)
        if current != entry['sha256']:
            raise ValueError('point-in-time daily hash mismatch: ' + name)
        completed = checkpoint['files'].get(name)
        if completed is None and name in first_pass and not any(first_pass[name]['missing'].values()):
            completed = first_pass[name]
            checkpoint['files'][name] = completed
        if completed is not None:
            if completed['new'] != current:
                raise ValueError('completed repair hash mismatch: ' + name)
            for field in fields:
                filled[field] += completed['filled'][field]
                missing[field] += completed['missing'][field]
            continue

        def split_record(line):
            prefix, marker, tail = line.partition(b',"d":[')
            if not marker:
                raise ValueError('missing minute array: ' + name)
            bars, marker, identity = tail.rpartition(b'],"code":')
            if not marker:
                raise ValueError('missing security identity: ' + name)
            header = json.loads(prefix + b'}}', parse_float=Decimal)
            symbol, record = next(iter(header.items()))
            suffix = json.loads(b'{"code":' + identity.rstrip(b'\r\n')[:-1])
            if suffix['code'].split('.')[0] != symbol or record['i']['trade_date'] != name[-13:-5]:
                raise ValueError('security or date mismatch: ' + name)
            return symbol, suffix['code'], record['i'], bars

        refs = {}
        if name in legacy['outputs']:
            with (legacy_target / name).open('rb') as source:
                digest = hashlib.sha256()
                for line in source:
                    digest.update(line)
                    _, code, info, _ = split_record(line)
                    if code in refs:
                        raise ValueError('duplicate legacy security: ' + code)
                    refs[code] = {key: info[key] for key in info
                                  if key in fields or key.startswith(('name_', 'industry_', 'sector_list_'))}
                if digest.hexdigest() != legacy['outputs'][name]['sha256']:
                    raise ValueError('legacy daily hash mismatch: ' + name)

        daily_filled = dict(first_pass.get(name, {}).get('filled', dict.fromkeys(fields, 0)))
        daily_missing = dict.fromkeys(fields, 0)
        new_digest = hashlib.sha256()
        with path.open('rb') as source, temp.open('wb') as output:
            for line in source:
                symbol, code, info, bars = split_record(line)
                ref = refs.get(code, {})
                display_only = list(info.get('reference_only_fields', []))
                changed = False
                for field in fields:
                    if field not in info.get('point_in_time_reference_withheld', []) or info.get(field):
                        daily_missing[field] += not bool(info.get(field))
                        continue
                    prefix = 'industry' if field == 'industry_name' else field
                    value, origin, date = resolve(code, info['trade_date'], field)
                    if not value:
                        value = ref.get(field)
                        origin = ref.get(prefix + '_source', '')
                        date = ref.get(prefix + '_as_of_date', '')
                    if value:
                        if field == 'sector_list' and not isinstance(value, list):
                            raise ValueError('invalid sector list: ' + code)
                        info[field] = value
                        info[prefix + '_source'] = origin
                        info[prefix + '_as_of_date'] = date
                        if field == 'sector_list':
                            info['sector_list_scope'] = ('dated_SW_industry_only'
                                if origin == 'tushare.index_member_all:SW' else
                                ref.get('sector_list_scope') or 'reference_only')
                        display_only.append(field)
                        changed = True
                        daily_filled[field] += 1
                    daily_missing[field] += not bool(info.get(field))
                if changed:
                    info['reference_only_fields'] = display_only
                    header = json_text({symbol: {'i': info}}).encode('utf-8')[:-2]
                    identity = json_text({'code': code, 'name': info['name']}).encode('utf-8')
                    line = header + b',"d":[' + bars + b'],' + identity[1:] + b'}\n'
                output.write(line)
                new_digest.update(line)
            output.flush()
            os.fsync(output.fileno())
        updated = {'name': name, 'old': current, 'new': new_digest.hexdigest(),
                   'filled': daily_filled, 'missing': daily_missing}
        checkpoint['pending'] = updated
        save(checkpoint_path, checkpoint)
        os.replace(temp, path)
        if sha(path) != updated['new']:
            raise ValueError('repaired daily hash mismatch: ' + name)
        entry['sha256'] = updated['new']
        save(manifest_path, manifest)
        checkpoint['files'][name] = updated
        checkpoint['pending'] = None
        save(checkpoint_path, checkpoint)
        for field in fields:
            filled[field] += daily_filled[field]
            missing[field] += daily_missing[field]
        save(report / 'reference-repair-progress.json', {
            'year': year, 'pid': os.getpid(), 'files_completed': len(checkpoint['files']),
            'files_total': len(manifest['outputs']), 'filled': filled, 'missing': missing})
    acceptance.update(basic_metadata_missing=missing, basic_metadata_complete=not any(missing.values()),
                      reference_fields_filled=filled, reference_repair_minute_bytes_preserved=True,
                      basic_metadata_missing_pct={
                          field: round(100 * count / manifest['security_days'], 4)
                          for field, count in missing.items()})
    save(acceptance_path, acceptance)
    save(report / 'reference-repair-progress.json', {
        'year': year, 'pid': os.getpid(), 'files_completed': len(checkpoint['files']),
        'files_total': len(manifest['outputs']), 'filled': filled, 'missing': missing,
        'missing_pct': acceptance['basic_metadata_missing_pct']})
    save(checkpoint_path, checkpoint)
    return dict(acceptance, status='partial' if any(missing.values()) else 'full_year_source_pass')


def repair_year_local_metadata(job, year, target=None, write_acceptance=True):
    """Complete published basic metadata from local snapshots and dated Tushare history."""
    target = target or job.paths['output_root'] / str(year)
    report_dir = job.reports / str(year)
    manifest_path = report_dir / 'manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    if not target.is_dir() or manifest.get('year') != year:
        raise ValueError('published year output and matching manifest are required')
    codes = [item['code'] for item in manifest.get('source_security_stats', [])]
    references, evidence = local_basic_metadata(job, codes, require_all=False)
    provider = AnnualMetadata(job, year)
    job.annual_metadata = provider
    job.historical_reference_failures = {}
    dependencies = {item['path']: item for item in manifest.get('dependencies', [])}
    dependencies.update({item['path']: item for item in evidence})
    manifest['dependencies'] = list(dependencies.values())
    repair_signature = hashlib.sha256(json_text({'policy': 'local_plus_mapped_tushare_metadata_v5',
        'dependencies': evidence}).encode('utf-8')).hexdigest()
    prior_repair_signature = hashlib.sha256(json_text({
        'policy': 'local_plus_dated_tushare_metadata_v4', 'dependencies': evidence
    }).encode('utf-8')).hexdigest()
    summary = {'year': year, 'files': len(manifest['outputs']), 'records': 0,
               'names_filled': 0, 'industries_filled': 0, 'sectors_filled': 0,
               'files_completed': 0}
    checkpoint_path = report_dir / 'metadata-repair-checkpoint.json'
    checkpoint = json.loads(checkpoint_path.read_text(encoding='utf-8')) if checkpoint_path.is_file() else {}
    if checkpoint.get('repair_signature') in (repair_signature, prior_repair_signature):
        summary.update(checkpoint.get('summary', {}))
        done = set(checkpoint.get('completed_files', []))
    else:
        done = set()
    for index, name in enumerate(sorted(manifest['outputs']), 1):
        job.check()
        path = target / name
        expected = manifest['outputs'][name]['sha256']
        if name in done:
            if sha(path) != expected:
                raise ValueError('completed output hash differs from manifest: ' + name)
            complete = True
            with path.open('r', encoding='utf-8') as existing:
                for line in existing:
                    if not line.strip():
                        continue
                    record = next(iter(json.loads(line).values()))
                    info = record.get('i', {})
                    code = str(record.get('code') or '')
                    if not metadata_complete_for_record(job, code, info):
                        complete = False
                        break
            if complete:
                continue
            done.remove(name)
        pending = checkpoint.get('pending') if checkpoint.get('repair_signature') == repair_signature else None
        current_hash = sha(path)
        if pending and pending.get('name') == name and current_hash == pending.get('new_sha256'):
            if expected not in (pending.get('old_sha256'), pending.get('new_sha256')):
                raise ValueError('pending metadata repair conflicts with manifest: ' + name)
            manifest['outputs'][name]['sha256'] = current_hash
            save(manifest_path, manifest)
            for key, value in pending.get('delta', {}).items():
                summary[key] = summary.get(key, 0) + value
            done.add(name)
            summary['files_completed'] = len(done)
            checkpoint.update({'year': year, 'repair_signature': repair_signature,
                               'completed_files': sorted(done), 'summary': summary, 'pending': None})
            save(checkpoint_path, checkpoint)
            continue
        if current_hash != expected:
            raise ValueError('output hash differs from manifest before repair: ' + name)
        temp = path.with_name('.' + path.name + '.metadata.tmp')
        if pending and pending.get('name') == name and temp.is_file():
            if pending.get('new_sha256') and sha(temp) == pending['new_sha256']:
                os.replace(temp, path)
                manifest['outputs'][name]['sha256'] = pending['new_sha256']
                save(manifest_path, manifest)
                for key, value in pending.get('delta', {}).items():
                    summary[key] = summary.get(key, 0) + value
                done.add(name)
                summary['files_completed'] = len(done)
                save(checkpoint_path, {'year': year, 'repair_signature': repair_signature,
                    'completed_files': sorted(done), 'summary': summary, 'pending': None})
                continue
        resume_records = 0
        delta = {'records': 0, 'names_filled': 0, 'industries_filled': 0, 'sectors_filled': 0}
        if (pending and pending.get('name') == name and pending.get('old_sha256') == expected and
                isinstance(pending.get('lines_completed'), int) and temp.is_file() and
                temp.stat().st_size >= pending.get('temp_size', 0)):
            resume_records = pending['lines_completed']
            delta.update(pending.get('delta', {}))
            with temp.open('r+b') as partial:
                partial.truncate(pending['temp_size'])
                partial.flush()
                os.fsync(partial.fileno())
            with temp.open('r', encoding='utf-8') as partial:
                if sum(1 for line in partial if line.strip()) != resume_records:
                    raise ValueError('metadata repair temporary prefix does not match checkpoint')
        else:
            temp.unlink(missing_ok=True)
        try:
            mode = 'a' if resume_records else 'w'
            with path.open('r', encoding='utf-8') as source, temp.open(mode, encoding='utf-8', newline='\n') as output:
                records_seen = 0
                for line_number, line in enumerate(source, 1):
                    if not line.strip():
                        continue
                    records_seen += 1
                    if records_seen <= resume_records:
                        continue
                    wrapped = json.loads(line, parse_float=Decimal)
                    if not isinstance(wrapped, dict) or len(wrapped) != 1:
                        raise ValueError('expected one security record per JSONL line: {}:{}'.format(name, line_number))
                    symbol, record = next(iter(wrapped.items()))
                    info = record.get('i')
                    if not isinstance(info, dict):
                        raise ValueError('record missing i object: {}:{}'.format(name, line_number))
                    code = str(record.get('code') or (symbol + '.' + info.get('market', ''))).upper()
                    trade_date = info.get('trade_date') or name[len('hs_quant_base_'):-len('.json')]
                    exception = metadata_exception_for(job, code, trade_date)
                    reference = dict(references.get(code) or {})
                    if exception:
                        reference['industry_name'] = None
                        reference['sector_list'] = []
                        if 'industry_name' in exception['missing_fields']:
                            info['industry_name'] = None
                            info.pop('industry_as_of_date', None)
                            info.pop('industry_source', None)
                        if 'sector_list' in exception['missing_fields']:
                            info['sector_list'] = []
                            info.pop('sector_list_as_of_date', None)
                            info.pop('sector_list_source', None)
                            info.pop('sector_list_scope', None)
                        info['basic_metadata_exception'] = exception
                    else:
                        info.pop('basic_metadata_exception', None)
                    before_minutes = record.get('d')
                    if not info.get('name') and reference.get('name'):
                        info.update({'name': reference['name'], 'name_as_of_date': reference['name_date'],
                                     'name_source': reference['name_source']})
                        delta['names_filled'] += 1
                    if not info.get('industry_name') and reference.get('industry_name'):
                        info.update({'industry_name': reference['industry_name'],
                                     'industry_as_of_date': reference['industry_date'],
                                     'industry_source': reference['industry_source']})
                        delta['industries_filled'] += 1
                    if reference.get('sector_list') and info.get('sector_list') != reference['sector_list']:
                        info.update({'sector_list': reference['sector_list'],
                                     'sector_list_as_of_date': reference['sector_list_date'],
                                     'sector_list_source': reference['sector_list_source'],
                                     'sector_list_scope': 'local_reference_snapshot; not_point_in_time'})
                        delta['sectors_filled'] += 1
                    historical_name = None
                    historical_industry = None
                    if not (info.get('name') and info.get('industry_name') and info.get('sector_list')):
                        lookup_reference = dict(reference)
                        for field in ('name', 'industry_name', 'sector_list'):
                            if info.get(field):
                                lookup_reference[field] = info[field]
                        historical_name, historical_industry, _ = dated_reference_metadata(
                            job, provider, code, trade_date, lookup_reference)
                        if exception:
                            historical_industry = None
                        if not info.get('name') and historical_name:
                            info.update({'name': historical_name['name'],
                                         'name_as_of_date': historical_name['start_date'],
                            'name_source': historical_name.get('source', 'tushare.namechange')})
                            delta['names_filled'] += 1
                        industry_value = (historical_industry.get('industry_name') or
                                          historical_industry.get('l1_name')) if historical_industry else None
                        industry_source = (historical_industry.get('industry_source') or
                                           historical_industry.get('source')) if historical_industry else None
                        industry_date = (historical_industry.get('as_of_date') or
                                         historical_industry.get('in_date')) if historical_industry else None
                        if not info.get('industry_name') and industry_value:
                            info.update({'industry_name': industry_value,
                                         'industry_as_of_date': industry_date or '',
                                         'industry_source': industry_source or 'tushare.index_member_all:SW'})
                            delta['industries_filled'] += 1
                        if not info.get('sector_list') and historical_industry:
                            sectors = historical_industry.get('sector_list') or [
                                'SW{}:{}'.format(level, historical_industry['l{}_name'.format(level)])
                                for level in (1, 2, 3)
                                if historical_industry.get('l{}_name'.format(level))]
                            if not sectors and info.get('industry_name'):
                                sectors = [info['industry_name']]
                            if sectors:
                                info.update({'sector_list': sectors,
                                             'sector_list_as_of_date': industry_date or '',
                                             'sector_list_source': historical_industry.get(
                                                 'sector_list_source', industry_source or
                                                 'tushare.index_member_all:SW'),
                                             'sector_list_scope': historical_industry.get(
                                                 'sector_list_scope', 'dated_SW_industry_only')})
                                delta['sectors_filled'] += 1
                        if not info.get('sector_list') and info.get('industry_name'):
                            info.update({'sector_list': [info['industry_name']],
                                         'sector_list_as_of_date': info.get('industry_as_of_date', ''),
                                         'sector_list_source': info.get('industry_source',
                                                                        'preserved_existing_industry_name'),
                                         'sector_list_scope': 'single_preserved_industry_value'})
                            delta['sectors_filled'] += 1
                    info['historical_name_status'] = ('local_reference' if reference.get('name') else
                        'tushare_resolved' if historical_name else
                        job.historical_reference_failures.get((code, 'namechange'),
                            job.historical_reference_failures.get((code, 'bak_basic'),
                                job.historical_reference_failures.get((code, 'stock_basic'), 'no_matching_records'))))
                    industry_resolved = bool(info.get('industry_name'))
                    info['historical_industry_status'] = ('accepted_historical_source_gap' if exception else
                        'local_reference' if reference.get('industry_name') else
                        'tushare_resolved' if industry_resolved else
                        job.historical_reference_failures.get((code, 'index_member_all'),
                            job.historical_reference_failures.get((code, 'bak_basic'),
                                job.historical_reference_failures.get((code, 'stock_basic'), 'no_matching_records'))))
                    info['basic_metadata_status'] = ('accepted_historical_source_gap' if exception else
                        'source_coverage_incomplete'
                        if not (info.get('name') and info.get('industry_name') and info.get('sector_list'))
                        else 'local_snapshot_not_point_in_time' if reference
                        else 'dated_provider_resolved')
                    if 'name' in record:
                        record['name'] = info.get('name') or ''
                    if record.get('d') != before_minutes:
                        raise AssertionError('minute bars changed during metadata repair')
                    output.write(json_text(wrapped) + '\n')
                    delta['records'] += 1
                    if records_seen % 250 == 0:
                        output.flush()
                        os.fsync(output.fileno())
                        checkpoint = {'year': year, 'repair_signature': repair_signature,
                            'completed_files': sorted(done), 'summary': summary,
                            'pending': {'name': name, 'old_sha256': expected,
                                'lines_completed': records_seen, 'temp_size': temp.stat().st_size,
                                'delta': delta}}
                        save(checkpoint_path, checkpoint)
                        save(report_dir / 'metadata-repair-progress.json', {
                            'phase': 'repairing_local_metadata', 'year': year,
                            'files_completed': len(done), 'files_total': len(manifest['outputs']),
                            'current_file': name, 'records_in_current_file': records_seen,
                            'records_completed': summary['records'] + delta['records'],
                            'names_filled': summary['names_filled'] + delta['names_filled'],
                            'industries_filled': summary['industries_filled'] + delta['industries_filled'],
                            'sectors_filled': summary['sectors_filled'] + delta['sectors_filled']})
            new_hash = sha(temp)
            checkpoint = {'year': year, 'repair_signature': repair_signature,
                          'completed_files': sorted(done), 'summary': summary,
                          'pending': {'name': name, 'old_sha256': expected,
                                      'new_sha256': new_hash, 'delta': delta}}
            save(checkpoint_path, checkpoint)
            os.replace(temp, path)
        except BaseException:
            raise
        if sha(path) != new_hash:
            raise ValueError('atomic metadata replacement did not preserve prepared bytes: ' + name)
        manifest['outputs'][name]['sha256'] = new_hash
        dependencies.update({item['path']: item for item in provider.dependencies.values()})
        dependencies.update({item['path']: item for item in evidence})
        manifest['dependencies'] = list(dependencies.values())
        save(manifest_path, manifest)
        for key, value in delta.items():
            summary[key] += value
        done.add(name)
        summary['files_completed'] = len(done)
        save(checkpoint_path, {'year': year, 'repair_signature': repair_signature,
                               'completed_files': sorted(done), 'summary': summary, 'pending': None})
        if index % 10 == 0 or index == len(manifest['outputs']):
            save(report_dir / 'metadata-repair-progress.json', {
                'phase': 'repairing_local_metadata', 'files_completed': len(done),
                'files_total': len(manifest['outputs']), **summary})
            save(report_dir / 'progress.json', {'phase': 'repairing_local_metadata', **summary})
            print('Metadata repair {}/{}: names={}, industries={}, sectors={}'.format(
                index, len(manifest['outputs']), summary['names_filled'],
                summary['industries_filled'], summary['sectors_filled']), flush=True)
    accepted = validate_year(job, year, target, manifest)
    accepted['basic_metadata_reference_policy'] = (
        'preserve_existing_nonempty_values; local_snapshot_for_missing_fields; map_legacy_BSE_codes; '
        'use dated_SW_membership_and_bak_basic_from_20230518; then stock_basic_and_con_code_memberships')
    accepted['metadata_repair'] = summary
    if write_acceptance:
        save(report_dir / 'acceptance.json', accepted)
    save(report_dir / 'metadata-repair.json', summary)
    save(checkpoint_path, {'year': year, 'repair_signature': repair_signature,
                           'completed_files': sorted(done), 'summary': summary,
                           'pending': None, 'status': 'complete'})
    return accepted


def prefetch_basic_metadata_year(job, year, task_root):
    archive_path = job.archive(year)
    with zipfile.ZipFile(archive_path) as archive:
        entries = included_members(job, members(archive))
    year_dir = task_root / str(year)
    year_dir.mkdir(parents=True, exist_ok=True)
    records_path = year_dir / 'records.jsonl'
    progress_path = year_dir / 'progress.json'
    manifest_path = year_dir / 'manifest.json'
    latest = {}
    if records_path.is_file():
        with records_path.open('rb+') as source:
            while True:
                offset = source.tell()
                line = source.readline()
                if not line:
                    break
                if not line.endswith(b'\n'):
                    source.truncate(offset)
                    break
                item = json.loads(line.decode('utf-8'))
                latest[item['code']] = item
    provider = AnnualMetadata(job, year)
    cache_path = None
    try:
        wrapped, cache_path = api_request(provider.cache_job, 'trade_cal', {
            'exchange': 'SSE', 'start_date': str(year) + '0101',
            'end_date': str(year) + '1231'})
        calendar_rows = api_rows(wrapped)
        open_dates = sorted(row['cal_date'] for row in calendar_rows
                            if str(row.get('is_open')) == '1' and row.get('cal_date'))
        trade_date = open_dates[-1] if open_dates else str(year) + '1231'
        calendar_status = 'verified' if open_dates else 'fallback_year_end_no_open_dates'
    except (RuntimeError, ValueError) as error:
        trade_date = str(year) + '1231'
        calendar_status = 'fallback_year_end_' + type(error).__name__
    dependencies = ({str(cache_path): {'path': str(cache_path), 'sha256': sha(cache_path)}}
                    if cache_path is not None else {})
    with records_path.open('a', encoding='utf-8', newline='\n') as output:
        for index, (code, _) in enumerate(entries, 1):
            job.check()
            if latest.get(code, {}).get('status') in ('complete', 'accepted_metadata_exception'):
                continue
            error_text = None
            try:
                name, industry, evidence = dated_reference_metadata(job, provider, code, trade_date, {})
                name_value = (name or {}).get('name')
                exception = metadata_exception_for(job, code, trade_date)
                if exception:
                    industry = None
                industry_value = (industry or {}).get('industry_name')
                sectors = (industry or {}).get('sector_list') or []
                missing_fields = set()
                if not name_value:
                    missing_fields.add('name')
                if not industry_value:
                    missing_fields.add('industry_name')
                if not sectors:
                    missing_fields.add('sector_list')
                allowed_fields = set(exception['missing_fields']) if exception else set()
                accepted_gap = (exception is not None and 'name' not in missing_fields and
                                missing_fields.issubset(allowed_fields))
                status = ('complete' if not missing_fields else
                          'accepted_metadata_exception' if accepted_gap else 'partial')
                item = {'year': year, 'trade_date': trade_date, 'code': code,
                    'name': name_value, 'industry_name': industry_value,
                    'sector_list': sectors, 'name_source': (name or {}).get('source'),
                    'industry_source': (industry or {}).get('industry_source') or
                                        (industry or {}).get('source'),
                    'sector_list_source': (industry or {}).get('sector_list_source'),
                    'status': status, 'dependencies': evidence}
                if accepted_gap:
                    item['metadata_exception'] = exception
            except (RuntimeError, ValueError, ApiUnavailable) as error:
                error_text = type(error).__name__
                item = {'year': year, 'trade_date': trade_date, 'code': code,
                        'status': 'failed', 'error_type': error_text}
            output.write(json_text(item) + '\n')
            output.flush()
            latest[code] = item
            completed = sum(1 for record in latest.values() if record.get('status') == 'complete')
            exceptional = sum(1 for record in latest.values()
                              if record.get('status') == 'accepted_metadata_exception')
            partial = sum(1 for record in latest.values()
                          if record.get('status') not in ('complete', 'accepted_metadata_exception'))
            if index % 10 == 0 or index == len(entries):
                save(progress_path, {'phase': 'prefetching', 'year': year,
                    'securities_completed': completed, 'securities_exceptional': exceptional,
                    'securities_partial': partial,
                    'securities_total': len(entries), 'last_code': code,
                    'trade_date': trade_date, 'calendar_status': calendar_status,
                    'last_error_type': error_text,
                    'updated_at': datetime.now(timezone.utc).isoformat()})
                print('Basic metadata {}: {}/{} complete={}, accepted_gaps={}, partial={}'.format(
                    year, index, len(entries), completed, exceptional, partial), flush=True)
    codes = {code for code, _ in entries}
    exceptional = sorted(code for code in codes
                         if latest.get(code, {}).get('status') == 'accepted_metadata_exception')
    missing = sorted(code for code in codes if latest.get(code, {}).get('status') not in
                     ('complete', 'accepted_metadata_exception'))
    result = {'year': year, 'status': ('partial' if missing else
        'complete_with_exceptions' if exceptional else 'complete'),
        'trade_date': trade_date, 'calendar_status': calendar_status,
        'securities_total': len(entries),
        'securities_complete': sum(latest.get(code, {}).get('status') == 'complete' for code in codes),
        'securities_exceptional': len(exceptional), 'accepted_exception_codes': exceptional,
        'securities_missing': len(missing), 'missing_codes': missing,
        'records': str(records_path), 'dependencies': list({
            **dependencies, **provider.dependencies}.values())}
    save(manifest_path, result)
    save(progress_path, {'phase': result['status'], 'year': year,
        'securities_completed': result['securities_complete'],
        'securities_exceptional': result['securities_exceptional'],
        'securities_partial': result['securities_missing'],
        'securities_total': len(entries), 'trade_date': trade_date,
        'calendar_status': calendar_status, 'updated_at': datetime.now(timezone.utc).isoformat()})
    return result


def prefetch_basic_metadata(job, start_year, end_year):
    """Prefetch dated name, industry and board inputs independently of minute builds."""
    if not (job.c['start_year'] <= start_year <= end_year <= job.c['end_year']):
        raise ValueError('basic metadata prefetch range is outside configured years')
    task_root = job.reports / 'basic_metadata_prefetch'
    task_root.mkdir(parents=True, exist_ok=True)
    workers = job.c['annual'].get('basic_metadata_prefetch_workers', 3)
    if not isinstance(workers, int) or not 1 <= workers <= 4:
        raise ValueError('basic metadata prefetch workers must be between 1 and 4')
    years = list(range(end_year, start_year - 1, -1))
    completed_years = {}
    for year in years:
        path = task_root / str(year) / 'manifest.json'
        if path.is_file():
            result = json.loads(path.read_text(encoding='utf-8'))
            if basic_metadata_year_accepted(result):
                completed_years[year] = result
    save(task_root / 'progress.json', {'phase': 'prefetching',
        'years_completed': len(completed_years), 'years_total': len(years),
        'active_years': [], 'updated_at': datetime.now(timezone.utc).isoformat()})
    pending_years = [year for year in years if year not in completed_years]
    shared_unavailable_until = getattr(job, 'api_unavailable_until', {})
    job.api_unavailable_until = shared_unavailable_until
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending = {}
        for year in pending_years:
            worker_job = Job(job.config_path)
            worker_job.c = job.c
            worker_job.paths = job.paths
            worker_job.reports = job.reports
            worker_job.credentials = job.credentials
            worker_job.started = job.started
            worker_job.api_unavailable_until = shared_unavailable_until
            pending[pool.submit(prefetch_basic_metadata_year, worker_job, year, task_root)] = year
        while pending:
            done, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                year = pending.pop(future)
                try:
                    completed_years[year] = future.result()
                except Exception as error:
                    completed_years[year] = {'year': year, 'status': 'failed',
                                             'error_type': type(error).__name__}
                save(task_root / 'progress.json', {'phase': 'prefetching',
                    'years_completed': sum(basic_metadata_year_accepted(item)
                                           for item in completed_years.values()),
                    'years_partial_or_failed': sum(not basic_metadata_year_accepted(item)
                                                   for item in completed_years.values()),
                    'years_total': len(years),
                    'active_years': [item_year for item_year in pending.values()],
                    'updated_at': datetime.now(timezone.utc).isoformat()})
                save(task_root / 'manifest.json', {'start_year': start_year,
                    'end_year': end_year,
                    'status': 'running' if pending else ('partial' if not all(
                        basic_metadata_year_accepted(item) for item in completed_years.values())
                        else 'complete_with_exceptions' if any(
                            item.get('status') == 'complete_with_exceptions'
                            for item in completed_years.values()) else 'complete'),
                    'years': [completed_years[y] for y in years if y in completed_years]})
    overall = {'start_year': start_year, 'end_year': end_year,
        'status': ('partial' if not all(basic_metadata_year_accepted(completed_years.get(y, {}))
                                        for y in years) else
                   'complete_with_exceptions' if any(
                       completed_years[y].get('status') == 'complete_with_exceptions'
                       for y in years) else 'complete'),
        'years': [completed_years[y] for y in years if y in completed_years]}
    save(task_root / 'manifest.json', overall)
    save(task_root / 'progress.json', {'phase': overall['status'],
        'years_completed': sum(basic_metadata_year_accepted(item) for item in overall['years']),
        'years_partial_or_failed': sum(not basic_metadata_year_accepted(item) for item in overall['years']),
        'years_total': len(years), 'active_years': [],
        'updated_at': datetime.now(timezone.utc).isoformat()})
    return overall


def build_resume_core_signature(job, year, metadata_manifest):
    identity = {'year': year, 'pipeline_sha256': PIPELINE_SHA256,
        'task_config_sha256': hashlib.sha256(json_text(job.c).encode('utf-8')).hexdigest(),
        'source_sha256': sha(job.archive(year)),
        'latest_factor_sha256': latest_factor_digest(job),
        'sample_acceptance_sha256': sha(job.reports / (str(job.c['end_year'])+'-sample') / 'acceptance.json'),
        'trade_dates': metadata_manifest.get('dates')}
    if job.c.get('point_in_time'):
        identity['point_in_time_rules_sha256'] = POINT_IN_TIME_RULES_SHA256
    return hashlib.sha256(json_text(identity).encode('utf-8')).hexdigest()


def build_resume_signature(job, year, metadata_manifest, sample_acceptance):
    dependencies = []
    for item in metadata_manifest.get('dependencies', []):
        path = Path(item['path'])
        if path.parent.name == 'metadata_failures':
            failure = json.loads(path.read_text(encoding='utf-8'))
            if failure.get('api') == 'adj_factor':
                continue
            dependencies.append({'path': str(path), 'status': failure.get('status'),
                                 'api': failure.get('api'), 'params': failure.get('params')})
        else:
            # Per-date adj_factor responses repair a specific security's CSV.
            # Completed securities are guarded by checkpoint factor hashes;
            # new repairs for pending securities must not invalidate the prefix.
            if path.parent.name == 'adj_factor':
                continue
            dependencies.append({'path': str(path), 'sha256': item['sha256']})
    dependencies.sort(key=json_text)
    supplemental_status = metadata_manifest.get('market_daily_supplemental_status', {})
    identity = {'core_signature': build_resume_core_signature(job, year, metadata_manifest),
        'supplemental_status': dict(sorted(supplemental_status.items())),
        'dependencies': dependencies}
    return hashlib.sha256(json_text(identity).encode('utf-8')).hexdigest()


def restore_build_checkpoint(stage, checkpoint_path, signature, entries, report_dir, factor_dir=None,
                             core_signature=None, factor_digest=None):
    if stage.exists() != checkpoint_path.is_file():
        raise RuntimeError('annual staging and checkpoint must both exist or both be absent')
    if not stage.exists():
        return None
    checkpoint = json.loads(checkpoint_path.read_text(encoding='utf-8'))
    if checkpoint.get('schema_version') != 1:
        raise ValueError('unsupported annual checkpoint schema')
    expected_codes = [code for code, _ in entries]
    completed = checkpoint.get('completed_codes', [])
    if completed != expected_codes[:len(completed)]:
        raise ValueError('annual checkpoint securities are not an exact source prefix')
    if factor_dir is not None:
        factor_hashes = checkpoint.get('factor_hashes', {})
        if set(factor_hashes) != set(completed):
            raise ValueError('annual checkpoint factor hashes do not match its committed securities')
        for code, digest in factor_hashes.items():
            actual = (factor_digest(code) if factor_digest is not None else
                      sha(factor_dir / (code + '.csv')))
            if actual != digest:
                raise ValueError('committed security factor changed; preserve checkpoint and rebuild: ' + code)
    if checkpoint.get('signature') != signature:
        migration_path = report_dir / 'build-resume-signature-migration.json'
        migration = (json.loads(migration_path.read_text(encoding='utf-8'))
                     if migration_path.is_file() else {})
        matches_migration = (
            migration.get('prior_signature') == checkpoint.get('signature') and
            migration.get('core_signature') == core_signature and
            migration.get('completed_securities') == len(completed) and
            migration.get('last_completed_code') == (completed[-1] if completed else None) and
            migration.get('reason') in {
                'adj_factor_cache_dependencies_changed_for_uncommitted_securities',
                'pipeline_retry_and_basic_metadata_validation_fix',
                'ignore_all_zero_volume_halted_source_days',
                'allow_zero_volume_1500_closing_price_outside_trade_range',
                'accepted_dated_historical_metadata_exceptions',
                'exact_source_ohlc_exceptions_outside_committed_prefix',
                'point_in_time_exact_source_numeric_exception_outside_committed_prefix',
                'point_in_time_source_volume_float_tail_normalization',
                'point_in_time_historical_name_overlap_outside_committed_prefix',
                'point_in_time_reuse_prefetched_dated_industry_membership'}
        )
        if not matches_migration:
            raise ValueError('annual checkpoint inputs changed; preserve it and resolve before rebuilding')
        checkpoint['signature'] = signature
        save(checkpoint_path, checkpoint)
    offsets = checkpoint.get('output_offsets', {})
    if any(not re.fullmatch(r'hs_quant_base_\d{8}\.json', name) for name in offsets):
        raise ValueError('annual checkpoint contains an unexpected output filename')
    for path in stage.glob('hs_quant_base_*.json'):
        offset = offsets.get(path.name)
        if offset is None:
            path.unlink()
            continue
        if path.stat().st_size < offset:
            raise ValueError('annual staging file is shorter than its committed checkpoint: ' + path.name)
        with path.open('r+b') as output:
            output.truncate(offset)
    for name, offset in offsets.items():
        path = stage / name
        if not path.is_file() or path.stat().st_size < offset:
            raise ValueError('annual checkpoint output is missing or truncated: ' + name)
    for name, offset in checkpoint.get('report_offsets', {}).items():
        if name not in ('supplier_differences.csv', 'tushare_metadata_gaps.csv'):
            raise ValueError('annual checkpoint contains an unexpected report filename')
        path = report_dir / name
        if not path.is_file() or path.stat().st_size < offset:
            raise ValueError('annual checkpoint report is missing or truncated: ' + name)
        with path.open('r+b') as output:
            output.truncate(offset)
    return checkpoint


def save_build_checkpoint(path, stage, report_dir, signature, completed_codes, outputs,
                          handles, stock_stats, factor_hashes, state):
    for handle in handles.values():
        handle.flush()
    offsets = {item.name: item.stat().st_size for item in stage.glob('hs_quant_base_*.json')}
    report_offsets = {name: (report_dir / name).stat().st_size
                      for name in ('supplier_differences.csv', 'tushare_metadata_gaps.csv')}
    save(path, {'schema_version': 1, 'signature': signature,
        'completed_codes': completed_codes, 'output_offsets': offsets,
        'report_offsets': report_offsets,
        'outputs': {name: {'security_days': item['security_days'], 'minutes': item['minutes']}
                    for name, item in outputs.items() if name != '_handles'},
        'stock_stats': stock_stats, 'factor_hashes': factor_hashes, **state})


def publish_annual_stage(job, year, stage, target):
    report_dir = job.reports / str(year)
    try:
        if job.c.get('point_in_time'):
            accepted = validate_year(job, year, target=stage, require_basic_metadata=False)
        else:
            accepted = repair_year_local_metadata(job, year, target=stage, write_acceptance=False)
    except Exception as error:
        save(report_dir / 'progress.json', {'phase': 'metadata_repair_pending', 'year': year,
             'pid': os.getpid(), 'reason': str(error)})
        raise
    os.replace(stage, target)
    save(report_dir / 'acceptance.json', accepted)
    save(report_dir / 'progress.json', dict(accepted, phase='complete', pid=os.getpid(), target=str(target)))
    return accepted


def build_year(job, year):
    """Bulk-enrich, stream ZIP members, independently verify, atomically publish."""
    point_in_time = job.c.get('point_in_time', False)
    if not job.c['approval']['sample_manually_accepted'] or not job.c['approval']['feature_coverage_accepted']:
        raise RuntimeError('Manual sample and feature-coverage acceptance are required in local configuration')
    if year not in job.years():
        raise ValueError('year outside configured scope')
    settings = job.c['annual']
    job.source_volume_normalization = {'rows': 0, 'max_abs_delta_shares': Decimal(0)}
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
    # Years are independent once factor coverage and sample arithmetic pass.
    # Keep strict descending order as the default, but allow bounded parallel
    # annual workers when explicitly enabled by the execution configuration.
    if not settings.get('allow_parallel_years', False):
        for previous in range(job.c['end_year'], year, -1):
            prior = job.reports / str(previous) / 'acceptance.json'
            if not prior.is_file() or json.loads(prior.read_text(encoding='utf-8')).get('status') != 'full_year_source_pass':
                raise RuntimeError('descending order requires prior year acceptance')
    target = job.paths['output_root'] / str(year)
    if target.exists():
        raise FileExistsError('annual output already exists; validate it, do not append/overwrite')
    stage = target.with_name('.' + str(year) + '.staging')
    anchors = {} if point_in_time else job.anchors()
    with zipfile.ZipFile(job.archive(year)) as archive:
        source_entries = members(archive)
        entries = included_members(job, source_entries)
        if not entries:
            raise ValueError('all source securities are excluded for {}'.format(year))
        excluded_codes = {code: job.c['exclusions'][code] for code, _ in source_entries
                          if code in job.c.get('exclusions', {})}
        missing = [c for c, _ in entries if (not point_in_time and c not in anchors) or
                   not (job.factor_path(c)).is_file()]
        if missing:
            save(job.reports / str(year) / 'missing_factors.json', missing)
            raise ValueError('annual factors missing for {} source securities'.format(len(missing)))
    report_dir = job.reports / str(year)
    report_dir.mkdir(parents=True, exist_ok=True)
    checkpoint_path = report_dir / 'build-checkpoint.json'
    manifest_path = report_dir / 'manifest.json'
    if stage.is_dir() and manifest_path.is_file():
        staged_manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
        if staged_manifest.get('ready_for_metadata_repair') is True:
            return publish_annual_stage(job, year, stage, target)
    local_evidence = []
    if job.c['features'].get('local_metadata_reference_file'):
        job.local_basic_metadata, local_evidence = local_basic_metadata(
            job, {code for code, _ in entries}, require_all=False)
    else:
        job.local_basic_metadata = {}
    provider = AnnualMetadata(job, year)
    provider.dependencies.update({item['path']: item for item in local_evidence})
    restore_factor_repair_dependencies(job, year, provider)
    started = time.monotonic()
    save(report_dir / 'progress.json', {'phase': 'preparing_metadata', 'year': year,
         'pid': os.getpid(), 'securities_completed': 0, 'securities_total': len(entries),
         'security_days': 0, 'minutes': 0, 'last_code': None, 'elapsed_seconds': 0,
         'metadata_queries_completed': getattr(provider, 'completed', 0),
         'metadata_queries_total': getattr(provider, 'total_queries', 0),
         'staging': str(stage), 'target': str(target)})
    try:
        metadata_manifest = provider.prepare()
    except BaseException as error:
        save(report_dir / 'progress.json', {'phase': 'failed_preparing_metadata', 'pid': os.getpid(),
             'error_type': type(error).__name__, 'reason': str(error),
             'queries_completed': provider.completed, 'queries_total': provider.total_queries})
        raise
    job.annual_metadata = provider
    calendar = set(provider.dates)
    handles, outputs, factor_hashes = OrderedDict(), {}, {}
    resume_core_signature = build_resume_core_signature(job, year, metadata_manifest)
    resume_signature = build_resume_signature(job, year, metadata_manifest, sample_acceptance)
    checkpoint = restore_build_checkpoint(stage, checkpoint_path, resume_signature, entries,
                                          report_dir, job.paths['factor_dir'], resume_core_signature,
                                          factor_digest=job.factor_digest)
    completed_codes = list(checkpoint.get('completed_codes', [])) if checkpoint else []
    completed_set = set(completed_codes)
    stock_stats = list(checkpoint.get('stock_stats', [])) if checkpoint else []
    no_trading_activity_codes = dict(checkpoint.get('no_trading_activity_codes', {})) if checkpoint else {}
    factor_hashes = dict(checkpoint.get('factor_hashes', {})) if checkpoint else {}
    differences = checkpoint.get('differences', 0) if checkpoint else 0
    missing_daily = checkpoint.get('missing_daily', 0) if checkpoint else 0
    missing_basic = checkpoint.get('missing_basic', 0) if checkpoint else 0
    total_days = checkpoint.get('total_days', 0) if checkpoint else 0
    total_minutes = checkpoint.get('total_minutes', 0) if checkpoint else 0
    difference_examples = list(checkpoint.get('difference_examples', [])) if checkpoint else []
    metadata_gaps = dict(checkpoint.get('metadata_gaps', {})) if checkpoint else {}
    checkpoint_every = job.c['execution'].get('checkpoint_every_securities', 10)
    if not isinstance(checkpoint_every, int) or not 1 <= checkpoint_every <= 100:
        raise ValueError('checkpoint interval must be between 1 and 100 securities')
    if checkpoint:
        for name, counts in checkpoint.get('outputs', {}).items():
            digest = hashlib.sha256()
            with (stage / name).open('rb') as source:
                for block in iter(lambda: source.read(1048576), b''):
                    digest.update(block)
            outputs[name] = {'hash': digest, **counts}
    else:
        stage.mkdir(exist_ok=True)
    remaining_bytes = sum(member.file_size for code, member in entries if code not in completed_set) * settings['output_source_multiplier']
    if shutil.disk_usage(job.paths['output_root']).free < remaining_bytes + job.c['execution']['min_free_bytes']:
        raise RuntimeError('annual remaining disk budget insufficient')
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
    try:
        with zipfile.ZipFile(job.archive(year)) as archive, (report_dir / 'supplier_differences.csv').open(
                'a' if checkpoint else 'w', encoding='utf-8-sig', newline='') as discrepancy_file, (
                report_dir / 'tushare_metadata_gaps.csv').open(
                    'a' if checkpoint else 'w', encoding='utf-8-sig', newline='') as gap_file:
            writer = csv.writer(discrepancy_file)
            gap_writer = csv.writer(gap_file)
            if not checkpoint:
                gap_writer.writerow(['code', 'trade_date', 'interface_or_field', 'status'])
                writer.writerow(['code', 'date', 'field', 'source', 'supplier', 'difference', 'unit'])
                discrepancy_file.flush()
                gap_file.flush()
                save_build_checkpoint(checkpoint_path, stage, report_dir, resume_signature,
                    completed_codes, outputs, handles, stock_stats, factor_hashes, {
                        'differences': differences, 'missing_daily': missing_daily,
                        'missing_basic': missing_basic, 'total_days': total_days,
                        'total_minutes': total_minutes, 'difference_examples': difference_examples,
                        'metadata_gaps': metadata_gaps,
                        'no_trading_activity_codes': no_trading_activity_codes,
                        'core_signature': resume_core_signature})
            for stock_index, (code, member) in enumerate(entries, 1):
                if code in completed_set:
                    continue
                job.check()
                factors = job.factor_series(code)
                point_anchor = first_factor(factors) if point_in_time else None
                factor_hashes[code] = job.factor_digest(code)
                factor_source = job.factor_source(code)
                if factor_source['mapping'] is not None:
                    mapping = factor_source['mapping']
                    provider.dependencies[str(mapping['path'])] = {
                        'path': str(mapping['path']), 'sha256': mapping['sha256']}
                stock_days = stock_minutes = 0
                for date, raw in read_days(job, archive, member, year):
                    if date not in calendar:
                        raise ValueError('source date missing from verified trading calendar: {} {}'.format(code, date))
                    if date not in factors:
                        factors[date] = repair_missing_factor(job, year, code, date)
                        factor_hashes[code] = job.factor_digest(code)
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
                    anchor_date, anchor = (point_anchor if point_in_time
                                           else (None, anchors[code]))
                    record, _ = legacy_record(job, code, date, raw, factors[date], anchor,
                                              metadata, anchor_date=anchor_date)
                    info = record[code.split('.')[0]]['i']
                    day_info = info['post_close'] if point_in_time else info
                    for field in day_info['daily_basic_coverage']['missing_source_fields']:
                        gap_writer.writerow([code, date, 'daily_basic.'+field, 'missing_field'])
                        key = 'daily_basic.'+field+': missing_field'
                        metadata_gaps[key] = metadata_gaps.get(key, 0) + 1
                    payload = json_text(record)
                    verify_annual_day(job, code, date, raw, payload, factors[date], anchor, anchor_date)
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
                    no_trading_activity_codes[code] = (
                        'source member contains only full-day zero-volume and zero-amount placeholders')
                else:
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
                    'no_trading_activity_securities': len(no_trading_activity_codes),
                    'staging': str(stage), 'target': str(target)}
                save(report_dir / 'progress.json', progress)
                print('Annual parsed {}/{}: {} days={} minutes={}'.format(
                    stock_index, len(entries), code, total_days, total_minutes), flush=True)
                completed_codes.append(code)
                completed_set.add(code)
                if stock_index % checkpoint_every == 0 or stock_index == len(entries):
                    discrepancy_file.flush()
                    gap_file.flush()
                    save_build_checkpoint(checkpoint_path, stage, report_dir, resume_signature,
                        completed_codes, outputs, handles, stock_stats, factor_hashes, {
                            'differences': differences, 'missing_daily': missing_daily,
                            'missing_basic': missing_basic, 'total_days': total_days,
                            'total_minutes': total_minutes, 'difference_examples': difference_examples,
                            'metadata_gaps': metadata_gaps,
                            'no_trading_activity_codes': no_trading_activity_codes,
                            'core_signature': resume_core_signature})
        for handle in handles.values():
            handle.close()
        handles.clear()
        if differences and settings['supplier_difference_policy'] == 'block':
            raise RuntimeError('annual supplier differences blocked by configured policy')
        manifest_excluded_codes = dict(excluded_codes)
        manifest_excluded_codes.update(no_trading_activity_codes)
        manifest = {'year': year, 'source': str(job.archive(year)),
            'pipeline_sha256': PIPELINE_SHA256,
            'task_config_sha256': hashlib.sha256(json_text(job.c).encode('utf-8')).hexdigest(),
            'source_sha256': sha(job.archive(year)),
            'latest_factor_sha256': latest_factor_digest(job),
            'source_archive_securities': len(source_entries),
            'source_securities': len(entries) - len(no_trading_activity_codes),
            'excluded_source_securities': len(manifest_excluded_codes),
            'excluded_codes': manifest_excluded_codes,
            'no_trading_activity_codes': no_trading_activity_codes,
            'source_security_stats': stock_stats,
            'security_days': total_days, 'minutes': total_minutes,
            'supplier_differences': differences, 'supplier_difference_examples': difference_examples,
            'supplier_difference_policy': settings['supplier_difference_policy'],
            'missing_daily_metadata': missing_daily, 'missing_daily_basic': missing_basic,
            'tushare_metadata_gaps': metadata_gaps,
            'source_arithmetic_checked': True,
            'source_volume_integer_normalization': {
                'rows': job.source_volume_normalization['rows'],
                'max_abs_delta_shares': job.source_volume_normalization['max_abs_delta_shares'],
                'tolerance_shares': Decimal(str(job.c.get('source_volume_integer_tolerance', '0')))},
            'adjustment_basis': POINT_IN_TIME_BASIS if point_in_time else 'daily_adj_divided_by_latest_adj',
            'factor_sources': {code: {
                'code': job.factor_source(code)['code'],
                'path': str(job.factor_path(code)),
                'sha256': sha(job.factor_path(code)),
                'mapping': ({'path': str(job.factor_source(code)['mapping']['path']),
                             'sha256': job.factor_source(code)['mapping']['sha256']}
                            if job.factor_source(code)['mapping'] is not None else None)}
                for code in factor_hashes},
            'outputs': {name: {'sha256': state['hash'].hexdigest(),
                       'security_days': state['security_days'], 'minutes': state['minutes']}
                        for name, state in outputs.items()}, 'factor_hashes': factor_hashes,
            'dependencies': list(provider.dependencies.values())}
        validate_year(job, year, stage, manifest, require_basic_metadata=False)
        manifest['ready_for_metadata_repair'] = True
        save(manifest_path, manifest)
        return publish_annual_stage(job, year, stage, target)
    except BaseException as error:
        write_gap_document()
        for handle in handles.values():
            handle.close()
        save(report_dir / 'progress.json', {'phase': 'failed', 'pid': os.getpid(),
             'error_type': type(error).__name__, 'reason': str(error),
             'security_days': total_days, 'minutes': total_minutes, 'last_code': code if stock_stats else None})
        # Keep the committed prefix and checkpoint so the next run can resume.
        raise
    finally:
        del job.annual_metadata






def source_price_quality(job, code, date, raw):
    rules = [rule for rule in job.c.get('source_price_quarantines', [])
             if rule.get('year') == int(date[:4]) and rule.get('code') == code and
             rule.get('trade_date') == date]
    if len(rules) > 1:
        raise ValueError('duplicate source price quarantine: {} {}'.format(code, date))
    if not rules:
        return None
    rule = rules[0]
    if not raw:
        raise ValueError('quarantined source day has no minute rows: {} {}'.format(code, date))
    digest_text = '\n'.join(','.join(str(value) for value in row) for row in raw)
    digest = hashlib.sha256(digest_text.encode('utf-8')).hexdigest()
    observed = [str(raw[0][1]), str(max(row[2] for row in raw)),
                str(min(row[3] for row in raw)), str(raw[-1][4])]
    if (len(raw) != rule['minute_rows'] or digest != rule['source_sha256'] or
            observed != [str(value) for value in rule['source_ohlc']]):
        raise ValueError('quarantined source day changed: {} {}'.format(code, date))
    return {'status': 'quarantined', 'reason': rule['reason'],
            'reference_source': rule['reference_source'],
            'reference_ohlc': rule['reference_ohlc'],
            'source_sha256': digest}


def repair_price_record(job, record, code, date, raw, factor, anchor_date, anchor):
    """Replay only price fields, preserving previously accepted metadata and turnover."""
    info = record['i']
    post = info['post_close']
    if len(raw) > len(record['d']):
        extra = len(raw) - len(record['d'])
        if (any(row[5] or row[6] for row in raw[:extra]) or
                not (raw[extra][5] or raw[extra][6])):
            raise ValueError('unverified missing minutes: {} {}'.format(code, date))
        raw = raw[extra:]
    with localcontext() as ctx:
        ctx.prec = job.c['precision']
        previous = post['pre_close']
        if previous is not None:
            previous = quantized(Decimal(previous) / info['adjustment_weight'], 2)
            if quantized(previous * info['adjustment_weight'],
                         decimal_places(job, 'price', 4)) != post['pre_close']:
                raise ValueError('cannot recover verified raw previous close: {} {}'.format(code, date))
        fresh = legacy_transform_record(job, code, date, raw, factor, anchor,
            {'daily': {'values': {'pre_close': previous}}}, factor / anchor, Decimal(0))[code[:6]]
    if len(record['d']) != len(fresh['d']):
        raise ValueError('source and published minute counts differ: {} {}'.format(code, date))
    for old, new in zip(record['d'], fresh['d']):
        if any(old[index] != new[index] for index in (0, 5, 6)):
            raise ValueError('source and published timestamps or turnover inputs differ: {} {}'.format(code, date))
        new[10] = old[10]
    for key in ('bar_open', 'bar_close', 'bar_high', 'bar_low', 'pre_close',
                'daily_pct_chg', 'amplitude_pct', 'vwap'):
        post[key] = fresh['i'][key]
    # Early outputs can contain non-integral floating-point tails in the
    # daily share total. Recompute the total from the verified minute volume.
    expected_volume = fresh['i']['daily_volume']
    if abs(post['daily_volume'] - expected_volume) * 100 > Decimal(
            job.c.get('source_volume_integer_tolerance', '0')):
        raise ValueError('material daily volume difference: {} {}'.format(code, date))
    post['daily_volume'] = expected_volume
    for key in ('adj_factor', 'adjustment_weight', 'adjustment_offset'):
        info[key] = fresh['i'][key]
    info['adjustment_anchor_date'] = anchor_date
    info['adjustment_anchor_factor'] = fresh['i']['latest_adj_factor']
    if code.endswith('.BJ'):
        info['adjustment_factor_code'] = job.factor_source(code)['code']
        info['adjustment_factor_source'] = 'tushare_canonical_bse'
    quality = source_price_quality(job, code, date, raw)
    if quality:
        info['source_price_quality'] = quality
    record['d'] = fresh['d']
    payload = json_text({code[:6]: record})
    verify_annual_day(job, code, date, raw, payload, factor, anchor, anchor_date)
    return payload.encode('utf-8') + b'\n'


def repair_pit_prices(job, year):
    """Replay affected ZIP members and publish each verified daily file atomically."""
    if year not in job.years():
        raise ValueError('year outside configured scope')
    target = job.paths['output_root'] / str(year)
    report = job.reports / str(year)
    manifest_path = report / 'manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf-8'))
    if (manifest['adjustment_basis'] != POINT_IN_TIME_BASIS or
            manifest['source_arithmetic_checked'] is not True or
            sha(job.archive(year)) != manifest['source_sha256']):
        raise ValueError('published annual source evidence differs')
    outputs = manifest['outputs']
    if set(outputs) != {p.name for p in target.iterdir()}:
        raise ValueError('published file coverage differs')
    rules = {(r['trade_date'], r['code']) for r in job.c.get('source_price_quarantines', [])
             if r['year'] == year}
    corrections = {(r['trade_time'][:10].replace('-', ''), r['code'])
                    for r in job.c.get('source_price_corrections', []) if r['year'] == year}
    selected_days = rules | corrections
    codes = {code for code in manifest['factor_hashes'] if code.endswith('.BJ')}
    if codes and 'canonical_factor_dir' not in job.paths:
        raise ValueError('canonical BSE factor archive is required')
    affected = codes | {code for _, code in selected_days}
    if not affected:
        return {'status': 'no_changes', 'year': year}
    state_path = report / 'price-repair-checkpoint.json'
    progress = report / 'price-repair-progress.json'
    factor_hashes = {code: job.factor_digest(code) for code in sorted(affected)}
    signature = hashlib.sha256(json_text(['pit_price_replay_v1', job.c, manifest['source_sha256'],
                                         factor_hashes]).encode('utf-8')).hexdigest()
    state = (json.loads(state_path.read_text(encoding='utf-8')) if state_path.exists()
             else {'signature': signature, 'files': {}, 'pending': None})
    if state['signature'] != signature:
        raise ValueError('price repair inputs changed since checkpoint')
    database = report / 'price-repair-source.sqlite3'
    with contextlib.closing(sqlite3.connect(database, timeout=2)) as db:
        db.execute('CREATE TABLE IF NOT EXISTS bars (day TEXT, code TEXT, payload BLOB, PRIMARY KEY(day,code)) WITHOUT ROWID')
        db.execute('CREATE TABLE IF NOT EXISTS ready (signature TEXT)')
        ready = db.execute('SELECT signature FROM ready').fetchone()
        if ready is not None and ready[0] != signature:
            raise ValueError('price repair source index belongs to another run')
        series = {code: job.factor_series(code) for code in affected}
        anchors = {code: first_factor(factors) for code, factors in series.items()}
        if ready is None:
            with db, zipfile.ZipFile(job.archive(year)) as archive:
                source = dict(members(archive))
                seen = set()
                for index, code in enumerate(sorted(affected), 1):
                    job.check()
                    for date, raw in read_days(job, archive, source[code], year):
                        if code not in codes and (date, code) not in selected_days:
                            continue
                        if date not in series[code] or anchors[code][0] > date:
                            raise ValueError('missing date or invalid PIT anchor: {} {}'.format(code, date))
                        if (date, code) in rules:
                            source_price_quality(job, code, date, raw)
                        if (date, code) in selected_days:
                            seen.add((date, code))
                        encoded = json.dumps([[str(value) for value in row] for row in raw],
                                             separators=(',', ':')).encode('ascii')
                        db.execute('INSERT INTO bars VALUES (?,?,?)',
                                   (date, code, gzip.compress(encoded, compresslevel=1)))
                    save(progress, {'phase': 'reading_zip', 'pid': os.getpid(), 'year': year,
                                    'completed': index, 'total': len(affected)})
                if seen != selected_days:
                    raise ValueError('could not locate every configured source day')
                db.execute('INSERT INTO ready VALUES (?)', (signature,))
        dates = {day for day, in db.execute('SELECT DISTINCT day FROM bars')}
        if dates - {name[14:22] for name in outputs}:
            raise ValueError('affected source date missing in published output')
        for name, entry in sorted(outputs.items()):
            job.check()
            date = name[14:22]
            if date not in dates:
                continue
            path = target / name
            current = sha(path)
            pending = state['pending']
            if pending is not None and pending['name'] == name and current == pending['new']:
                if entry['sha256'] not in (pending['old'], current):
                    raise ValueError('conflicting price repair manifest: ' + name)
                entry['sha256'] = current
                save(manifest_path, manifest)
                state['files'][name] = pending
                state['pending'] = None
                save(state_path, state)
            if current != entry['sha256']:
                raise ValueError('daily output hash mismatch: ' + name)
            if name in state['files']:
                if state['files'][name]['new'] != current:
                    raise ValueError('completed price repair output changed: ' + name)
                continue
            rows = dict(db.execute('SELECT code,payload FROM bars WHERE day=?', (date,)))
            if shutil.disk_usage(target).free < job.c['execution']['min_free_bytes'] + path.stat().st_size * 2:
                raise RuntimeError('insufficient space for daily price repair')
            temp = report / ('.' + name + '.price.tmp')
            by_symbol = {code[:6]: code for code in rows}
            if len(by_symbol) != len(rows):
                raise ValueError('ambiguous source symbols on ' + date)
            replaced = count = 0
            digest = hashlib.sha256()
            with path.open('rb') as src, temp.open('wb') as dst:
                for line in src:
                    count += 1
                    digest.update(line)
                    match = by_symbol.get(line[2:8].decode('ascii'))
                    if match is not None:
                        wrapped = json.loads(line, parse_float=Decimal)
                        record = wrapped[match[:6]]
                        if record['code'] == match:
                            raw = [[row[0], *map(Decimal, row[1:])]
                                   for row in json.loads(gzip.decompress(rows.pop(match)))]
                            anchor_date, anchor = anchors[match]
                            line = repair_price_record(job, record, match, date, raw, series[match][date],
                                                       anchor_date, anchor)
                            replaced += 1
                    dst.write(line)
                dst.flush()
                os.fsync(dst.fileno())
            if rows or count != entry['security_days'] or digest.hexdigest() != current or sha(path) != current:
                temp.unlink()
                raise ValueError('price repair input coverage or hash changed: ' + name)
            pending = {'name': name, 'old': current, 'new': sha(temp), 'replaced': replaced}
            state['pending'] = pending
            save(state_path, state)
            os.replace(temp, path)
            if sha(path) != pending['new']:
                raise ValueError('daily price replacement hash mismatch: ' + name)
            entry['sha256'] = pending['new']
            save(manifest_path, manifest)
            state['files'][name] = pending
            state['pending'] = None
            save(state_path, state)
            save(progress, {'phase': 'publishing', 'pid': os.getpid(), 'year': year,
                            'completed': len(state['files']), 'total': len(dates)})
    for code in affected:
        if job.factor_digest(code) != factor_hashes[code]:
            raise ValueError('factor changed during price repair: ' + code)
    manifest['factor_hashes'].update(factor_hashes)
    sources = manifest.setdefault('factor_sources', {})
    for code in sorted(affected):
        source = job.factor_source(code)
        mapping = source['mapping']
        sources[code] = {'code': source['code'], 'path': str(source['path']),
                         'sha256': sha(source['path']),
                         'mapping': ({'path': str(mapping['path']), 'sha256': mapping['sha256']}
                                     if mapping else None)}
    result = {'status': 'complete', 'year': year, 'files': len(state['files']),
              'security_days_replayed': sum(f['replaced'] for f in state['files'].values()),
              'quarantined_security_days': [{'code': code, 'date': date} for date, code in sorted(rules)],
              'pipeline_sha256': PIPELINE_SHA256,
              'task_config_sha256': hashlib.sha256(json_text(job.c).encode('utf-8')).hexdigest()}
    acceptance = validate_year(job, year, target=target, manifest=manifest,
                               require_basic_metadata=False, allow_reference_drift=True)
    manifest['price_repair'] = result
    save(manifest_path, manifest)
    acceptance['price_repair'] = result
    save(report / 'acceptance.json', acceptance)
    database.unlink(missing_ok=True)
    save(progress, result)
    return result


def legacy_record(job, code, date, raw, factor, anchor, metadata, *, anchor_date=None):
    if anchor_date is not None and anchor_date > date:
        raise ValueError('historical factor anchor is after ' + date)
    with localcontext() as context:
        context.prec = job.c['precision']
        weight = factor / anchor
    path = job.paths.get('latest_factor_file', job.paths['anchor_file'])
    record = legacy_transform_record(job, code, date, raw, factor, anchor, metadata,
                                     weight, Decimal(0))
    factor_source = (job.factor_source(code) if hasattr(job, 'factor_source') else
                     {'code': code,
                      'path': (job.paths['factor_dir'] / (code + '.csv')
                               if anchor_date is not None else path),
                      'mapping': None})
    info = record[code.split('.')[0]]['i']
    if factor_source['code'] != code:
        info['adjustment_factor_code'] = factor_source['code']
        info['adjustment_factor_source'] = 'tushare_canonical_bse'
    source_quality = source_price_quality(job, code, date, raw)
    if source_quality is not None:
        info['source_price_quality'] = source_quality
    if anchor_date is not None:
        info.update({'adjustment_basis': POINT_IN_TIME_BASIS,
                     'adjustment_basis_uses_future_actions': False,
                     'adjustment_anchor_date': anchor_date,
                     'adjustment_anchor_factor': info.pop('latest_adj_factor'),
                     'front_adjusted': False,
                     'minute_turnover_status': 'no_verified_intraday_share_denominator'})
        info['post_close'] = {key: info.pop(key) for key in sorted(POST_CLOSE_FIELDS) if key in info}
        if hasattr(job, 'reports'):
            year = int(date[:4])
            cache = getattr(job, 'turnover_inputs', {})
            if year not in cache:
                cache[year] = prior_turnover_inputs(job, year)
                job.turnover_inputs = cache
            ref = prior_turnover_reference(cache[year], code, date, decimal_places(job, 'percent', 4))
            if ref:
                info['minute_turnover_reference'] = ref
                info['minute_turnover_status'] = 'estimated_prior_session_float_share'
                for row in record[code.split('.')[0]]['d']:
                    row[10] = minute_turnover(row[5], ref['float_share'], ref['precision'])
        display_only = {}
        for field, source_key in (('name', 'name_source'),
                                  ('industry_name', 'industry_source'),
                                  ('sector_list', 'sector_list_source')):
            prefix = 'industry' if field == 'industry_name' else field
            if info.get(field) and not info.get(prefix + '_available_date'):
                display_only[field] = {
                    'value': info[field], 'source': info.get(source_key, ''),
                    'as_of_date': info.get(prefix + '_as_of_date', ''),
                    'scope': info.get('sector_list_scope') if field == 'sector_list' else None}
        protect_record_metadata(info, date)
        if display_only:
            info['reference_only_fields'] = sorted(display_only)
            for field, evidence in display_only.items():
                info[field] = evidence['value']
                prefix = 'industry' if field == 'industry_name' else field
                source_key = prefix + '_source'
                info[source_key] = evidence['source']
                info[prefix + '_as_of_date'] = evidence['as_of_date']
                if field == 'sector_list' and evidence['scope']:
                    info['sector_list_scope'] = evidence['scope']
            info['basic_metadata_status'] = 'point_in_time_reference_partial'
        record[code.split('.')[0]]['name'] = info['name']
        path = factor_source['path']
        action_evidence = {'path': str(path), 'sha256': cached_sha(job, path)}
        if factor_source['mapping'] is not None:
            action_evidence['mapping'] = {
                'path': str(factor_source['mapping']['path']),
                'sha256': factor_source['mapping']['sha256']}
        return record, action_evidence
    lineage = getattr(job, 'prepared_factor_manifest', {}).get('codes', {}).get(code, {})
    record[code.split('.')[0]]['i'].update({
        'adjustment_anchor_date': job.c['anchor_date'],
        'latest_adj_factor_date': lineage.get('factor_date', job.c['anchor_date']),
        'latest_adj_factor_source': lineage.get('source', 'dated_snapshot')})
    action_evidence = {'path': str(path), 'sha256': cached_sha(job, path)}
    if factor_source['mapping'] is not None:
        action_evidence['mapping'] = {
            'path': str(factor_source['mapping']['path']),
            'sha256': factor_source['mapping']['sha256']}
    return record, action_evidence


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
                     'name_source': historical_name.get('source', 'tushare.namechange')})
        if job.c.get('point_in_time'):
            info['name_available_date'] = historical_name.get('ann_date')
    industry = metadata.get('historical_industry')
    if industry:
        industry_value = industry.get('industry_name') or industry.get('l1_name')
        industry_source = industry.get('industry_source') or industry.get(
            'source', 'tushare.index_member_all:SW')
        industry_date = industry.get('as_of_date') or industry.get('in_date') or ''
        industry_available_date = industry.get('available_date') or ''
        sectors = industry.get('sector_list') or [
            'SW{}:{}'.format(level, industry['l{}_name'.format(level)])
            for level in (2, 3) if industry.get('l{}_name'.format(level))]
        if industry_value:
            info.update({'industry_name': industry_value, 'industry_as_of_date': industry_date,
                         'industry_available_date': industry_available_date,
                         'industry_source': industry_source})
        if sectors:
            info.update({'sector_list': sectors,
                         'sector_list_as_of_date': industry_date,
                         'sector_list_available_date': industry_available_date,
                         'sector_list_source': industry.get('sector_list_source', industry_source),
                         'sector_list_scope': industry.get('sector_list_scope',
                             'dated_SW_industry_only; historical concept/regional memberships unverified')})
    reference = metadata.get('local_reference')
    if reference:
        if not historical_name and reference.get('name'):
            info.update({'name': reference['name'], 'name_as_of_date': reference['name_date'],
                         'name_source': reference['name_source']})
        if not industry and reference.get('industry_name'):
            info.update({'industry_name': reference['industry_name'],
                         'industry_as_of_date': reference['industry_date'],
                         'industry_source': reference['industry_source']})
        if reference.get('sector_list'):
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
    exception = metadata.get('metadata_exception')
    if exception:
        if 'industry_name' in exception['missing_fields']:
            info['industry_name'] = None
            info.pop('industry_as_of_date', None)
            info.pop('industry_source', None)
        if 'sector_list' in exception['missing_fields']:
            info['sector_list'] = []
            info.pop('sector_list_as_of_date', None)
            info.pop('sector_list_source', None)
            info.pop('sector_list_scope', None)
        info['basic_metadata_status'] = 'accepted_historical_source_gap'
        info['basic_metadata_exception'] = exception
    minutes = []
    previous = None
    with localcontext() as ctx:
        ctx.prec = job.c['precision']
        basic = metadata.get('daily_basic', {}).get('values', {})
        float_shares = (Decimal(str(basic['float_share'])) * 10000
                        if not job.c.get('point_in_time') and basic.get('float_share') is not None
                        else None)
        if float_shares is not None and float_shares <= 0:
            raise ValueError('invalid dated circulating shares')
        for row in raw:
            o, h, low, close = (x * factor / anchor + offset for x in row[1:5])
            delta = close - previous if previous is not None else Decimal(0)
            pct = delta / abs(previous) * 100 if previous else Decimal(0)
            minute_turnover = row[5] / float_shares * 100 if float_shares else None
            minutes.append([date + row[0].replace(':', '') + '00', o, close, h, low,
                            row[5] / 100, row[6] / 10000, abs(h-low), pct, delta, minute_turnover])
            previous = close
        vol = sum((r[5] for r in raw), Decimal(0))
        amount = sum((r[6] for r in raw), Decimal(0))
        daily = metadata['daily']['values']
        preclose = (Decimal(str(daily['pre_close'])) * factor / anchor + offset
                    if daily.get('pre_close') is not None else None)
        info.update({'bar_open': minutes[0][1], 'bar_close': minutes[-1][2],
                     'bar_high': max(r[3] for r in minutes), 'bar_low': min(r[4] for r in minutes),
                     'daily_volume': vol / 100, 'daily_amount': amount / 10000, 'pre_close': preclose,
                     'daily_pct_chg': (minutes[-1][2] - preclose) / abs(preclose) * 100 if preclose else None,
                     'amplitude_pct': (max(r[3] for r in minutes)-min(r[4] for r in minutes)) / abs(preclose) * 100 if preclose else None,
                     'vwap': (amount / vol) * factor / anchor + offset if vol else None,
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
                'null_source_fields': sorted(field for field in expected_basic
                    if field in basic and basic[field] is None),
                'intentionally_not_duplicated': ['ts_code', 'trade_date', 'close'],
                'unmapped_source_fields': sorted(set(basic)-expected_basic)}
        info['daily_basic_coverage']['supplemental_field_groups'] = metadata.get(
            'daily_basic_supplemental_status', {})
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
                expected_price = quantized(source[source_index] * factor / anchor + offset,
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
    point_in_time = job.c.get('point_in_time', False)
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
    anchors = {} if point_in_time else job.anchors()
    requested = {(s['code'], d) for s in job.c['samples'] for d in s['dates']}
    found = set()
    evidence = {}
    factor_cache = {}
    for code, date in sorted(requested):
        if not point_in_time and code not in anchors:
            raise ValueError('sample anchor missing: ' + code)
        factor_cache.setdefault(code, job.factor_series(code))
        if date not in factor_cache[code]:
            raise ValueError('exact factor missing: {} {}'.format(code, date))
    if job.c['features'].get('local_metadata_reference_file'):
        job.local_basic_metadata, local_evidence = local_basic_metadata(
            job, {code for code, _ in requested})
    else:
        job.local_basic_metadata, local_evidence = {}, []
    evidence.update({item['path']: item for item in local_evidence})
    metadata_provider = AnnualMetadata(job, year)
    metadata_provider.daily_apis = list(job.c['features']['sample_daily_apis'])
    metadata_provider.dates = sorted({date for _, date in requested})
    metadata_provider.settings = dict(metadata_provider.settings)
    metadata_provider.settings['fields'] = dict(metadata_provider.settings['fields'])
    metadata_provider.settings['fields']['daily_basic'] = job.c['features']['sample_daily_basic_fields']
    metadata_provider.cache_job.c['features']['max_attempts'] = job.c['features']['sample_max_attempts']
    metadata_provider.cache_job.c['features']['timeout_seconds'] = job.c['features']['sample_timeout_seconds']
    metadata_provider.cache_job.c['features']['interval_seconds'] = job.c['features']['sample_interval_seconds']
    metadata_provider.fetch_market_daily()
    metadata_provider.supplement_market_daily_fields(
        'daily_basic', job.c['features']['sample_daily_market_fields'], required=True)
    evidence.update(metadata_provider.dependencies)
    for code in {code for code, _ in requested}:
        mapping = job.factor_source(code)['mapping']
        if mapping is not None:
            evidence[str(mapping['path'])] = {
                'path': str(mapping['path']), 'sha256': mapping['sha256']}
    job.annual_metadata = metadata_provider
    stage.mkdir(parents=True)
    try:
        with zipfile.ZipFile(job.archive(year)) as archive:
            for code, member in members(archive):
                if code not in {s for s, _ in requested}:
                    continue
                factors = factor_cache[code]
                point_anchor = first_factor(factors) if point_in_time else None
                # Scan the selected security's full member to EOF so CRC/order/year are checked.
                for date, raw in read_days(job, archive, member, year):
                    if (code, date) not in requested:
                        continue
                    if date not in factors:
                        raise ValueError('exact factor missing: {} {}'.format(code, date))
                    metadata, dependencies = daily_metadata(job, code, date)
                    for item in dependencies:
                        evidence[item['path']] = item
                    anchor_date, anchor = (point_anchor if point_in_time
                                           else (None, anchors[code]))
                    record, action_evidence = legacy_record(
                        job, code, date, raw, factors[date], anchor, metadata, anchor_date=anchor_date)
                    evidence[action_evidence['path']] = {'path': action_evidence['path'], 'sha256': action_evidence['sha256']}
                    if action_evidence.get('mapping') is not None:
                        item = action_evidence['mapping']
                        evidence[item['path']] = item
                    with (stage / ('hs_quant_base_' + date + '.json')).open('a', encoding='utf-8', newline='\n') as output:
                        output.write(json_text(record) + '\n')
                    found.add((code, date))
                print('Sampled and CRC-checked ' + code, flush=True)
        if found != requested:
            raise ValueError('sample dates unavailable: ' + repr(sorted(requested - found)))
        save(stage / 'manifest.json', {'schema_version': 1, 'status': 'awaiting_independent_acceptance',
             'year': year, 'samples': sorted(found), 'source': str(job.archive(year)),
             'source_sha256': sha(job.archive(year)),
             'anchor_sha256': None if point_in_time else sha(job.paths['anchor_file']),
             'factor_files': [{'code': code, 'sha256': job.factor_digest(code)}
                              for code in sorted({c for c, _ in found})],
             'dependencies': list(evidence.values()),
             'outputs': {p.name: sha(p) for p in sorted(stage.glob('hs_quant_base_*.json'))},
             'precision': job.c['precision'], 'raw_price_tolerance': job.c['raw_price_tolerance'],
             'metadata_mode': 'tushare_daily_batch_with_local_metadata_fallback',
             'market_daily': {api: {
                 'dates': len(metadata_provider.dates),
                 'successful_dates': sum((api, date) in metadata_provider.market_daily_paths and
                     metadata_provider.market_daily_paths[(api, date)].parent.name != 'metadata_failures'
                     for date in metadata_provider.dates),
                 'records': sum(len(rows) for rows in metadata_provider.market_daily.get(api, {}).values()),
                  'failures': {date: metadata_provider.failure_statuses[
                      str(metadata_provider.market_daily_paths[(api, date)])]
                     for date in metadata_provider.dates
                     if (api, date) in metadata_provider.market_daily_paths and
                      str(metadata_provider.market_daily_paths[(api, date)]) in metadata_provider.failure_statuses},
                  'supplemental_field_groups': {
                      '{}:{}'.format(date, fields): status
                      for (group_api, date, fields), status in metadata_provider.market_daily_supplemental_status.items()
                      if group_api == api}}
                 for api in metadata_provider.market_daily},
             'adjustment_method': POINT_IN_TIME_BASIS if point_in_time else 'daily_adj_divided_by_latest_adj', 'format': 'legacy_i_d_11cols_volume_hands',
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


def _sample_market_rows(manifest):
    rows_by_api = {'daily': {}, 'daily_basic': {}}
    failures = {}
    for dependency in manifest.get('dependencies', []):
        path = Path(dependency['path'])
        try:
            if path.suffix == '.gz':
                with gzip.open(path, 'rt', encoding='utf-8') as source:
                    wrapped = json.load(source, parse_float=Decimal)
            else:
                wrapped = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError, json.JSONDecodeError):
            continue
        request = wrapped.get('request')
        if isinstance(request, dict):
            api = request.get('api_name')
            trade_date = request.get('params', {}).get('trade_date')
            if api not in rows_by_api or not trade_date:
                continue
            indexed = {}
            for row in api_rows(wrapped):
                code = row.get('ts_code')
                if not isinstance(code, str) or row.get('trade_date') != trade_date or code in indexed:
                    raise ValueError('invalid cached batch Tushare row identity')
                indexed[code] = row
            existing = rows_by_api[api].setdefault(trade_date, {})
            for code, row in indexed.items():
                current = existing.setdefault(code, {})
                for field, value in row.items():
                    if field in current and current[field] != value:
                        raise ValueError('conflicting cached batch Tushare field: {} {}'.format(code, field))
                    current[field] = value
        elif wrapped.get('api') in rows_by_api and wrapped.get('params', {}).get('trade_date'):
            failures[(wrapped['api'], wrapped['params']['trade_date'])] = wrapped.get('status', 'request_failed')
    return rows_by_api, failures


def validate_sample(job, year):
    """Independent arithmetic: division identities, source rows and supplier daily checks."""
    point_in_time = job.c.get('point_in_time', False)
    target = job.paths['output_root'] / (str(year) + '-sample')
    manifest = json.loads((job.reports / (str(year) + '-sample') / 'manifest.json').read_text(encoding='utf-8'))
    if (point_in_time != (manifest.get('adjustment_method') == POINT_IN_TIME_BASIS) or
            sha(job.archive(year)) != manifest['source_sha256'] or
            (not point_in_time and sha(job.paths['anchor_file']) != manifest['anchor_sha256'])):
        raise ValueError('validation inputs changed')
    for item in manifest['dependencies']:
        if sha(Path(item['path'])) != item['sha256']:
            raise ValueError('feature cache changed')
    market_rows, market_failures = _sample_market_rows(manifest)
    for item in manifest['factor_files']:
        if job.factor_digest(item['code']) != item['sha256']:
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
                if point_in_time:
                    verify_point_in_time_metadata(info, data['d'])
                day_info = info['post_close'] if point_in_time else info
                record = {'code': code, 'trade_date': info['trade_date'],
                          'adjustment': {'ratio': info['adjustment_weight'], 'offset': info['adjustment_offset']},
                          'minutes': [[r[0][8:10]+':'+r[0][10:12], r[1], r[3], r[4], r[2], r[5] * 100, r[6] * 10000] for r in data['d']],
                          'daily': {'volume_shares': day_info['daily_volume'] * 100, 'amount_yuan': day_info['daily_amount'] * 10000},
                          'minute_turnover': [row[10] for row in data['d']],
                          'minute_turnover_reference': info.get('minute_turnover_reference'),
                          'anchor_date': info.get('adjustment_anchor_date'),
                          'uses_future_actions': info.get('adjustment_basis_uses_future_actions')}
                if 'xt_bk' in info or 'daily_close' in info or 'industry_level1' in info:
                    raise ValueError('removed or duplicated metadata field')
                if info.get('schema_version') != 3:
                    raise ValueError('unexpected output unit schema')
                date = info['trade_date']
                daily_row = market_rows['daily'].get(date, {}).get(code)
                basic_row = market_rows['daily_basic'].get(date, {}).get(code)
                statuses = day_info.get('tushare_status', {})
                for api, row in (('daily', daily_row), ('daily_basic', basic_row)):
                    api_status = statuses.get(api)
                    if api_status == 'available' and row is None:
                        raise ValueError('output claims missing batch Tushare row: {} {}'.format(api, code))
                    if row is not None and api_status != 'available':
                        raise ValueError('output status disagrees with cached batch Tushare row: {} {}'.format(api, code))
                    if api_status in ('request_failed', 'deferred_performance') and (api, date) not in market_failures:
                        raise ValueError('output failure status lacks manifest evidence: {} {}'.format(api, date))
                record['metadata'] = {
                    'daily': {'values': daily_row} if daily_row is not None else None,
                    'daily_basic': {'values': basic_row} if basic_row is not None else None}
                basic_fields = {
                    'turnover_pct': ('turnover_rate', 'percent', Decimal(1)),
                    'turnover_free_pct': ('turnover_rate_f', 'percent', Decimal(1)),
                    'volume_ratio': ('volume_ratio', 'valuation', Decimal(1)),
                    'pe': ('pe', 'valuation', Decimal(1)),
                    'pe_ttm': ('pe_ttm', 'valuation', Decimal(1)),
                    'pb_mrq': ('pb', 'valuation', Decimal(1)),
                    'ps': ('ps', 'valuation', Decimal(1)),
                    'ps_ttm': ('ps_ttm', 'valuation', Decimal(1)),
                    'dividend_yield_pct': ('dv_ratio', 'percent', Decimal(1)),
                    'dividend_yield_ttm_pct': ('dv_ttm', 'percent', Decimal(1)),
                    'total_mv': ('total_mv', 'market_value', Decimal('0.0001')),
                    'circ_mv': ('circ_mv', 'market_value', Decimal('0.0001')),
                    'total_share': ('total_share', 'share_capital', Decimal(1)),
                    'float_share': ('float_share', 'share_capital', Decimal(1)),
                    'free_share': ('free_share', 'share_capital', Decimal(1)),
                }
                for target_field, (source_field, category, scale) in basic_fields.items():
                    source_value = basic_row.get(source_field) if basic_row is not None else None
                    expected = (quantized(Decimal(str(source_value)) * scale,
                                  decimal_places(job, category, 4)) if source_value is not None else None)
                    if day_info.get(target_field) != expected:
                        raise ValueError('daily_basic output/source mismatch: {} {}'.format(code, target_field))
                key = (record['code'], record['trade_date'])
                if key in output:
                    raise ValueError('duplicate output security day')
                output[key] = record
    expected = {(c, d) for c, d in manifest['samples']}
    if set(output) != expected:
        raise ValueError('output sample coverage differs from manifest')
    discrepancies = []
    precision_differences = []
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
            with (job.factor_path(code)).open(encoding='utf-8-sig', newline='') as factors_file:
                factor_map = {r['date']: Decimal(r['adj_factor']) for r in csv.DictReader(factors_file)}
            latest_path = job.paths.get('latest_factor_file')
            if point_in_time:
                anchor_date = min(factor_map)
                anchor = factor_map[anchor_date]
            elif latest_path is not None:
                anchor = json.loads(latest_path.read_text(encoding='utf-8'), parse_float=Decimal)[code]
            else:
                with job.paths['anchor_file'].open(encoding=job.c['anchor_encoding'], newline='') as anchor_file:
                    anchor = next(Decimal(r['adj_factor']) for r in csv.DictReader(anchor_file) if r['code'] == code)
            source_days = {d: [] for d in selected}
            corrections = source_price_corrections(job, code, year)
            with archive.open(member) as raw, io.TextIOWrapper(raw, encoding=job.c['source_encoding'], newline='') as source:
                for row in csv.DictReader(source):
                    date = row['trade_time'][:10].replace('-', '')
                    if date in selected:
                        if row['trade_time'] in corrections:
                            row = corrected_source_prices(row, corrections[row['trade_time']])
                        source_days[date].append(row)
            for date in sorted(selected):
                rec = output[(code, date)]
                rows = source_days[date]
                if len(rows) != len(rec['minutes']):
                    raise ValueError('minute coverage differs')
                ratio = rec['adjustment']['ratio']
                offset = rec['adjustment']['offset']
                factor = factor_map[date]
                if point_in_time and (rec['anchor_date'] != anchor_date or
                                      rec['uses_future_actions'] is not False or anchor_date > date):
                    raise ValueError('sample used an invalid historical anchor')
                expected_ratio = quantized(factor / anchor, decimal_places(job, 'adjustment', 16))
                if abs(ratio - expected_ratio) > Decimal(job.c['ratio_tolerance']) or offset != 0:
                    raise ValueError('output does not use the configured adjustment factor ratio')
                max_replay = Decimal(0)
                basic_data = rec['metadata'].get('daily_basic')
                basic = basic_data.get('values') if basic_data else None
                float_shares = (Decimal(str(basic['float_share'])) * 10000
                                if not point_in_time and basic and basic.get('float_share') is not None else None)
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
                    if point_in_time and rec.get('minute_turnover_reference'):
                        ref = rec['minute_turnover_reference']
                        expected_turnover = minute_turnover(
                            Decimal(src['vol']) / 100, ref['float_share'], ref['precision'])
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
                daily_data = rec['metadata'].get('daily')
                if daily_data:
                    daily = daily_data['values']
                    observed = {'open': Decimal(rows[0]['open']), 'high': max(Decimal(r['high']) for r in rows),
                                'low': min(Decimal(r['low']) for r in rows), 'close': Decimal(rows[-1]['close']),
                                'vol': vol, 'amount': amount}
                    for field, value in observed.items():
                        supplier = Decimal(str(daily[field])) * (Decimal(100) if field == 'vol' else Decimal(1000) if field == 'amount' else Decimal(1))
                        diff = value - supplier
                        tolerance = Decimal(job.c['supplier_price_tolerance'] if field in FIELDS[:4] else job.c['supplier_volume_tolerance'] if field == 'vol' else job.c['supplier_amount_tolerance'])
                        comparison_status = 'exact' if abs(diff) <= tolerance else 'unexplained'
                        precision_bound = tolerance
                        source_precision = 'exact_provider_comparison'
                        if field == 'vol' and abs(diff) > tolerance:
                            volume_quantum = Decimal(100)
                            source_precision = 'minute_volume_100_share_quantum'
                            precision_bound = volume_quantum / 2
                            if volume_quantization_matches(rows, value, supplier):
                                comparison_status = 'source_precision_consistent'
                        elif field == 'amount' and abs(diff) > tolerance:
                            precision_bound = float32_amount_rounding_bound(rows, daily['amount'])
                            source_precision = 'minute_amount_float32_grid_plus_daily_decimal_resolution'
                            if precision_bound is not None and abs(diff) <= precision_bound:
                                comparison_status = 'source_precision_consistent'
                        daily_comparisons.append({'code': code, 'date': date, 'field': field,
                                                  'source': value, 'supplier': supplier, 'difference': diff,
                                                  'unit': 'shares' if field == 'vol' else 'yuan',
                                                  'within_tolerance': comparison_status == 'exact',
                                                  'comparison_status': comparison_status,
                                                  'source_precision': source_precision,
                                                  'precision_bound': precision_bound})
                        if comparison_status == 'source_precision_consistent':
                            precision_differences.append({'code': code, 'date': date, 'field': field,
                                'source': value, 'supplier': supplier, 'difference': diff,
                                'unit': 'shares' if field == 'vol' else 'yuan',
                                'precision_bound': precision_bound,
                                'source_precision': source_precision})
                        elif comparison_status == 'unexplained':
                            discrepancies.append({'code': code, 'date': date, 'field': field,
                                'source': value, 'supplier': supplier, 'difference': diff, 'status': 'unexplained'})
    report = {'status': 'blocked_source_differences' if discrepancies else 'automatic_sample_pass',
              'security_days': len(output), 'minutes': minutes, 'discrepancies': discrepancies,
              'source_precision_differences': precision_differences,
              'source_precision_consistent': not discrepancies,
              'price_transform_pass': True, 'price_replay_pass': True,
              'point_in_time_rules_checked': point_in_time,
              'source_volume_exact_pass': True, 'amount_rounding_pass': True,
              'source_volume_amount_exact_pass': False,
              'price_tolerance': 'configured_output_rounding_bound',
              'max_raw_price_replay_error': largest_replay_error,
              'supplier_parity_verified': bool(output) and len(daily_comparisons) == len(output) * 6 and
                                          not discrepancies and not precision_differences,
              'supplier_differences_within_observed_source_precision_bounds': bool(precision_differences) and not discrepancies,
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
    p.add_argument('command', choices=['prepare-factors', 'prepare-year', 'validate-year', 'repair-year-metadata', 'repair-minute-turnover', 'repair-daily-indicators', 'repair-pit-prices', 'prefetch-basic-metadata', 'inventory', 'features', 'sample', 'validate', 'budget', 'build', 'run'])
    p.add_argument('--config', type=Path, default=Path(__file__).resolve().parents[4] / 'config/quant_etl.toml')
    p.add_argument('--year', type=int)
    p.add_argument('--point-in-time', action='store_true',
                   help='Build or verify historical-anchor prices using local metadata caches')
    p.add_argument('--start-year', type=int)
    p.add_argument('--end-year', type=int)
    p.add_argument('--refresh-sample', action='store_true', help='Replace only a hash-verified existing sample')
    p.add_argument('--supervise', action='store_true', help='Run an owned child with a hard process-tree timeout')
    args = p.parse_args(argv)
    job = Job(args.config)
    if args.point_in_time:
        if args.command not in ('sample', 'validate', 'build', 'validate-year', 'repair-year-metadata', 'repair-minute-turnover', 'repair-daily-indicators', 'repair-pit-prices'):
            p.error('--point-in-time is unavailable for this command')
        job.use_point_in_time()
    if args.command in ('repair-minute-turnover', 'repair-daily-indicators', 'repair-pit-prices') and not args.point_in_time:
        p.error('repair requires --point-in-time')
    if args.supervise:
        year = args.year or job.c['end_year']
        command = [sys.executable, '-u', '-m', 'modules', 'minute-history', args.command,
                   '--config', str(args.config.resolve())]
        if args.command == 'prefetch-basic-metadata':
            command.extend(['--start-year', str(args.start_year or job.c['start_year']),
                            '--end-year', str(args.end_year or job.c['end_year'])])
            execution_path = job.reports / 'basic_metadata_prefetch' / 'execution.json'
        else:
            command.extend(['--year', str(year)])
            execution_path = job.reports / str(year) / (
                {'repair-minute-turnover': 'turnover-repair-execution.json',
                 'repair-daily-indicators': 'daily-repair-execution.json',
                 'repair-pit-prices': 'price-repair-execution.json'}.get(args.command, 'execution.json'))
        if args.refresh_sample:
            command.append('--refresh-sample')
        if args.point_in_time:
            command.append('--point-in-time')
        child = subprocess.Popen(command)
        ownership = {'supervisor_pid': os.getpid(), 'worker_pid': child.pid,
                     'started_at': datetime.now(timezone.utc).isoformat(), 'command': command,
                     'timeout_seconds': job.c['execution']['max_runtime_seconds'] + 60}
        save(execution_path, dict(ownership, status='running'))
        try:
            result = child.wait(timeout=ownership['timeout_seconds'])
        except BaseException:
            if os.name == 'nt':
                subprocess.run(['taskkill', '/PID', str(child.pid), '/T', '/F'],
                               timeout=15, capture_output=True)
            else:
                child.kill()
            child.wait(timeout=15)
            save(execution_path, dict(ownership, status='terminated', exit_code=124))
            raise
        save(execution_path, dict(ownership, status='complete' if result == 0 else 'failed', exit_code=result,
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
        result = validate_year(job, args.year or job.c['end_year'],
                               require_basic_metadata=not args.point_in_time)
    elif args.command == 'repair-daily-indicators':
        result = repair_daily_indicators(job, args.year or job.c['end_year'])
    elif args.command == 'repair-minute-turnover':
        result = repair_minute_turnover(job, args.year or job.c['end_year'])
    elif args.command == 'repair-pit-prices':
        result = repair_pit_prices(job, args.year or job.c['end_year'])
    elif args.command == 'repair-year-metadata':
        repair = repair_point_in_time_metadata if args.point_in_time else repair_year_local_metadata
        result = repair(job, args.year or job.c['end_year'])
    elif args.command == 'prefetch-basic-metadata':
        result = prefetch_basic_metadata(job, args.start_year or job.c['start_year'],
                                         args.end_year or job.c['end_year'])
    else:
        result = {'years': []}
        for year in job.years():
            result['years'].append(build_year(job, year))
    print(json_text(result), flush=True)
    return 1 if (result.get('status', '').startswith('blocked') or
                 result.get('status') in ('partial', 'failed')) else 0


if __name__ == '__main__':
    raise SystemExit(main())
