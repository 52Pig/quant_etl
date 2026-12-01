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
import time
import urllib.error
import urllib.request
import zipfile
from collections import OrderedDict
from datetime import datetime, timezone
from decimal import Decimal, localcontext
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

FIELDS = ('open', 'high', 'low', 'close', 'vol', 'amount')
CODE = re.compile(r'^[0-9]{6}\.(SH|SZ|BJ)$')


def json_text(value):
    """Emit Decimal as JSON numbers without converting through binary float."""
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError('nonfinite decimal')
        return str(value)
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
        if self.c['execution']['max_workers'] != 1 or self.c['execution']['max_open_files'] < 4:
            raise ValueError('this streaming implementation supports one worker and requires at least four file slots')
        fs = self.c['features']
        if fs['max_attempts'] not in range(1, 6) or fs['timeout_seconds'] <= 0 or fs['interval_seconds'] < 0:
            raise ValueError('API limits invalid')

    def check(self):
        if time.monotonic() - self.started > self.c['execution']['max_runtime_seconds']:
            raise TimeoutError('configured task runtime exceeded')

    def years(self):
        return range(self.c['end_year'], self.c['start_year'] - 1, -1)

    def anchors(self):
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
        with (self.paths['factor_dir'] / (code + '.csv')).open(encoding='utf-8-sig', newline='') as source:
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
            stamp = datetime.strptime(item['trade_time'], '%Y-%m-%d %H:%M:%S')
            if stamp.year != year or stamp.second != 0:
                raise ValueError('minute date/year mismatch: ' + member.filename)
            if prior is not None and stamp <= prior:
                raise ValueError('duplicate or unsorted source minute: {} {}'.format(member.filename, stamp))
            date = stamp.strftime('%Y%m%d')
            if date != day and rows:
                yield day, rows
                rows = []
            day = date
            values = [number(item[f], positive=f in FIELDS[:4]) for f in FIELDS]
            o, h, low, c, vol, amount = values
            if not low <= min(o, c) <= max(o, c) <= h:
                raise ValueError('invalid OHLC envelope: {} {}'.format(member.filename, stamp))
            rows.append([stamp.strftime('%H:%M'), *values])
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
    result = {}
    evidence = []
    for api in job.c['features']['sample_daily_apis']:
        wrapped, path = api_request(job, api, {'ts_code': code, 'trade_date': date})
        rows = api_rows(wrapped)
        if len(rows) != 1 or rows[0].get('ts_code') != code or rows[0].get('trade_date') != date:
            raise ValueError('missing or ambiguous exact daily metadata: {} {} {}'.format(api, code, date))
        result[api] = {'source': 'tushare.' + api, 'as_of_date': date,
                       'availability': 'end_of_day_retrospective', 'values': rows[0]}
        evidence.append({'path': str(path), 'sha256': sha(path)})
    return result, evidence


def build_year(job, year):
    """Build only after explicit acceptance; never bypass unresolved anchor coverage."""
    acceptance_path = job.paths['output_root'] / (str(job.c['end_year']) + '-sample') / 'acceptance.json'
    if not job.c['approval']['sample_manually_accepted'] or not job.c['approval']['feature_coverage_accepted']:
        raise RuntimeError('Manual sample and feature-coverage acceptance are required in local configuration')
    if not acceptance_path.is_file():
        raise RuntimeError('Independent sample acceptance report is missing')
    acceptance = json.loads(acceptance_path.read_text(encoding='utf-8'))
    if acceptance['status'] != 'automatic_sample_pass':
        raise RuntimeError('Unresolved source differences: sample acceptance did not pass')
    if year not in job.years():
        raise ValueError('year outside configured scope')
    for prior_year in range(job.c['end_year'], year, -1):
        prior_path = job.paths['output_root'] / str(prior_year) / 'acceptance.json'
        if not prior_path.is_file() or json.loads(prior_path.read_text(encoding='utf-8')).get('status') != 'full_year_pass':
            raise RuntimeError('Descending order requires accepted prior year ' + str(prior_year))
    # Current prototype has sample-level metadata only. Do not silently fetch millions
    # of per-security requests or publish a year without reviewed historical semantics.
    raise RuntimeError('Annual historical feature batch cache and full-year independent validator are not yet certified; no annual output was written')


def make_record(job, code, date, raw, factor, anchor, metadata):
    with localcontext() as context:
        context.prec = job.c['precision']
        ratio = factor / anchor
        minutes = [[row[0], *(value * ratio for value in row[1:5]), row[5], row[6]] for row in raw]
        vol = sum((row[5] for row in raw), Decimal(0))
        amount = sum((row[6] for row in raw), Decimal(0))
        return {'schema_version': 1, 'code': code, 'trade_date': date,
                'adjustment': {'ratio': ratio, 'anchor_date': job.c['anchor_date'],
                               'scope': 'retrospective_qfq_price_only'},
                'columns': ['time', 'open_qfq', 'high_qfq', 'low_qfq', 'close_qfq', 'volume_shares', 'amount_yuan'],
                'minutes': minutes, 'daily': {'volume_shares': vol, 'amount_yuan': amount,
                'vwap_raw': amount / vol if vol else None}, 'metadata': metadata}


def budget(job):
    """Conservative sample extrapolation, explicitly not a guaranteed upper bound."""
    target = job.paths['output_root'] / (str(job.c['end_year']) + '-sample')
    manifest = json.loads((target / 'manifest.json').read_text(encoding='utf-8'))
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
    output_bytes = (target / 'minutes.jsonl').stat().st_size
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


def sample(job, year):
    if year != job.c['end_year']:
        raise ValueError('initial sample must use latest configured year')
    target = job.paths['output_root'] / (str(year) + '-sample')
    if target.exists():
        raise FileExistsError('sample output exists; validate or choose a new configured destination')
    stage = target.with_name(target.name + '.staging-' + str(os.getpid()))
    if stage.exists():
        raise FileExistsError('staging exists')
    if shutil.disk_usage(job.paths['output_root'].parent).free < job.c['execution']['min_free_bytes']:
        raise RuntimeError('disk reserve requirement failed')
    anchors = job.anchors()
    requested = {(s['code'], d) for s in job.c['samples'] for d in s['dates']}
    found = set()
    evidence = {}
    stage.mkdir(parents=True)
    try:
        with zipfile.ZipFile(job.archive(year)) as archive, (stage / 'minutes.jsonl').open('w', encoding='utf-8', newline='\n') as output:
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
                    record = make_record(job, code, date, raw, factors[date], anchors[code], metadata)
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
             'dependencies': list(evidence.values()), 'output_sha256': sha(stage / 'minutes.jsonl'),
             'precision': job.c['precision'], 'raw_price_tolerance': job.c['raw_price_tolerance'],
             'sample_only': True, 'manual_approval': False})
        os.replace(stage, target)
        rows_count = sum(len(dates['dates']) for dates in job.c['samples'])
        source_total = 0
        with zipfile.ZipFile(job.archive(year)) as sizing_archive:
            source_total = sum(info.file_size for _, info in members(sizing_archive))
        # Use actual selected source rows, not compressed ZIP bytes, for size expansion.
        sample_minutes = 0
        with (target / 'minutes.jsonl').open(encoding='utf-8') as result_file:
            for line in result_file:
                sample_minutes += len(json.loads(line)['minutes'])
        bytes_per_minute = Decimal((target / 'minutes.jsonl').stat().st_size) / sample_minutes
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
    manifest = json.loads((target / 'manifest.json').read_text(encoding='utf-8'))
    if sha(job.archive(year)) != manifest['source_sha256'] or sha(job.paths['anchor_file']) != manifest['anchor_sha256']:
        raise ValueError('validation inputs changed')
    for item in manifest['dependencies']:
        if sha(Path(item['path'])) != item['sha256']:
            raise ValueError('feature cache changed')
    for item in manifest['factor_files']:
        if sha(job.paths['factor_dir'] / (item['code'] + '.csv')) != item['sha256']:
            raise ValueError('historical factor changed')
    if sha(target / 'minutes.jsonl') != manifest['output_sha256']:
        raise ValueError('output hash mismatch')
    with (target / 'minutes.jsonl').open(encoding='utf-8') as source:
        output = {}
        for line in source:
            record = json.loads(line, parse_float=Decimal, parse_int=Decimal)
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
                factor = factor_map[date]
                if abs(ratio * anchor - factor) > Decimal(job.c['ratio_tolerance']):
                    raise ValueError('stored factor ratio differs')
                max_replay = Decimal(0)
                for index, (src, dst) in enumerate(zip(rows, rec['minutes'])):
                    if src['trade_time'][11:16] != dst[0]:
                        raise ValueError('minute timestamp differs')
                    for col, field in enumerate(FIELDS[:4], 1):
                        raw_price = Decimal(src[field])
                        expected_price = raw_price * factor / anchor
                        error = abs(dst[col] - expected_price)
                        replay_error = abs(dst[col] / ratio - raw_price)
                        if max(error, replay_error) > Decimal(job.c['raw_price_tolerance']):
                            raise ValueError('price transformation/replay error')
                        max_replay = max(max_replay, replay_error)
                        largest_replay_error = max(largest_replay_error, replay_error)
                    if dst[5] != Decimal(src['vol']) or dst[6] != Decimal(src['amount']):
                        raise ValueError('raw volume/amount changed')
                    minutes += 1
                    if index in (0, len(rows)-1):
                        comparisons.append({'code': code, 'date': date, 'time': dst[0],
                            'raw_close': src['close'], 'factor': str(factor), 'anchor': str(anchor),
                            'ratio': str(ratio), 'qfq_close': str(dst[4]), 'replay_close': str(dst[4]/ratio),
                            'raw_volume': src['vol'], 'raw_amount': src['amount']})
                vol = sum((Decimal(r['vol']) for r in rows), Decimal(0))
                amount = sum((Decimal(r['amount']) for r in rows), Decimal(0))
                if rec['daily']['volume_shares'] != vol or rec['daily']['amount_yuan'] != amount:
                    raise ValueError('daily sums differ')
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
              'price_transform_pass': True, 'price_replay_pass': True, 'source_volume_amount_exact_pass': True,
              'price_tolerance': job.c['raw_price_tolerance'],
              'max_raw_price_replay_error': largest_replay_error,
              'manual_approval': False, 'full_year_ready': False}
    save(target / 'acceptance.json', report)
    save(job.reports / 'source_differences.json', report)
    with (target / 'human_comparison.csv').open('w', encoding='utf-8-sig', newline='') as target_file:
        writer = csv.DictWriter(target_file, fieldnames=list(comparisons[0]))
        writer.writeheader()
        writer.writerows(comparisons)
    with (target / 'daily_comparison.csv').open('w', encoding='utf-8-sig', newline='') as target_file:
        writer = csv.DictWriter(target_file, fieldnames=list(daily_comparisons[0]))
        writer.writeheader()
        writer.writerows(daily_comparisons)
    return report


def main(argv=None):
    p = argparse.ArgumentParser(prog='quant-etl minute-history')
    p.add_argument('command', choices=['inventory', 'features', 'sample', 'validate', 'budget', 'build', 'run'])
    p.add_argument('--config', type=Path, default=Path(__file__).resolve().parents[4] / 'config/quant_etl.toml')
    p.add_argument('--year', type=int)
    args = p.parse_args(argv)
    job = Job(args.config)
    if args.command == 'inventory':
        result = inventory(job)
    elif args.command == 'features':
        result = features(job)
    elif args.command == 'sample':
        result = sample(job, args.year or job.c['end_year'])
    elif args.command == 'validate':
        result = validate_sample(job, args.year or job.c['end_year'])
    elif args.command == 'budget':
        result = budget(job)
    elif args.command == 'build':
        result = build_year(job, args.year or job.c['end_year'])
    else:
        result = {'years': []}
        for year in job.years():
            result['years'].append(build_year(job, year))
    print(json_text(result), flush=True)
    return 1 if result.get('status', '').startswith('blocked') else 0


if __name__ == '__main__':
    raise SystemExit(main())
