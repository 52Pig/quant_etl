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
LEGACY_INFO_FIELDS = (
    "adjustment_basis",
    "adjustment_basis_uses_future_actions",
    "adjustment_offset",
    "adjustment_weight",
    "adx_14",
    "adx_14_available",
    "afternoon_amount_share_pct",
    "afternoon_return_pct",
    "afternoon_volume_share_pct",
    "amihud_illiquidity_20d_per_1e8_cny",
    "amount_to_circ_mv_pct",
    "amount_vs_avg120",
    "amount_vs_avg20",
    "amount_vs_avg5",
    "amount_vs_avg60",
    "amplitude_pct",
    "atr_14",
    "atr_14_pct",
    "bar_close",
    "bar_high",
    "bar_low",
    "bar_open",
    "best_return_20d_pct",
    "bollinger_20_available",
    "bollinger_lower_20",
    "bollinger_middle_20",
    "bollinger_position_20",
    "bollinger_upper_20",
    "bollinger_width_20_pct",
    "book_to_price_pct",
    "cci_20",
    "cci_20_available",
    "circ_mv",
    "close_position_pct",
    "close_vs_ema120_pct",
    "close_vs_ema12_pct",
    "close_vs_ema26_pct",
    "close_vs_ema50_pct",
    "close_vs_ma10_pct",
    "close_vs_ma120_pct",
    "close_vs_ma20_pct",
    "close_vs_ma250_pct",
    "close_vs_ma5_pct",
    "close_vs_ma60_pct",
    "cmf_20",
    "cmf_20_available",
    "cross_section_available",
    "csrc_industry_level1",
    "csrc_industry_level2",
    "daily_amount",
    "daily_basic_available",
    "daily_change",
    "daily_close",
    "daily_pct_chg",
    "daily_volume",
    "distance_to_120d_high_pct",
    "distance_to_120d_low_pct",
    "distance_to_20d_high_pct",
    "distance_to_20d_low_pct",
    "distance_to_250d_high_pct",
    "distance_to_250d_low_pct",
    "distance_to_60d_high_pct",
    "distance_to_60d_low_pct",
    "dividend_yield_pct",
    "dividend_yield_ttm_pct",
    "dmi_14_available",
    "donchian_20_available",
    "donchian_lower_20",
    "donchian_position_20",
    "donchian_upper_20",
    "down_minute_count",
    "down_streak_days",
    "down_volume_share_pct",
    "downside_volatility_20d_pct",
    "drawdown_120d_pct",
    "drawdown_20d_pct",
    "drawdown_250d_pct",
    "drawdown_60d_pct",
    "earnings_yield_ttm_pct",
    "ema12_vs_ema26_pct",
    "ema_12",
    "ema_120",
    "ema_26",
    "ema_50",
    "exchange",
    "expected_minute_count",
    "feature_cutoff",
    "feature_frequency",
    "first_15m_return_pct",
    "first_30m_return_pct",
    "first_5m_return_pct",
    "first_60m_return_pct",
    "first_timestamp",
    "flat_minute_count",
    "float_share",
    "free_share",
    "front_adjusted",
    "gap_pct",
    "has_circ_mv",
    "has_pb_mrq",
    "has_pe_ttm",
    "has_ps_ttm",
    "has_trade",
    "history_days",
    "industry_as_of_date",
    "industry_level1",
    "industry_level2",
    "industry_level3",
    "industry_name",
    "industry_source",
    "intraday_downside_volatility_pct",
    "intraday_efficiency_ratio",
    "intraday_features_available",
    "intraday_high_time_minute",
    "intraday_low_time_minute",
    "intraday_max_drawdown_pct",
    "intraday_max_runup_pct",
    "intraday_realized_volatility_pct",
    "intraday_return_pct",
    "intraday_upside_volatility_pct",
    "is_calendar_month_end",
    "is_calendar_quarter_end",
    "is_calendar_year_end",
    "is_suspended",
    "last_15m_return_pct",
    "last_30m_return_pct",
    "last_5m_return_pct",
    "last_60m_return_pct",
    "last_timestamp",
    "log_circ_mv",
    "log_daily_amount",
    "log_daily_volume",
    "log_total_mv",
    "lunch_gap_pct",
    "ma20_slope_5d_pct",
    "ma60_slope_20d_pct",
    "ma_10",
    "ma_120",
    "ma_20",
    "ma_250",
    "ma_5",
    "ma_60",
    "macd",
    "macd_histogram",
    "macd_signal",
    "market",
    "market_advance_ratio_pct",
    "market_amount_rank_available",
    "market_amount_rank_pct",
    "market_decline_ratio_pct",
    "market_mean_return_pct",
    "market_median_return_pct",
    "market_return_rank_available",
    "market_return_rank_pct",
    "market_turnover_rank_available",
    "market_turnover_rank_pct",
    "market_universe_count",
    "mean_negative_return_20d_pct",
    "mean_positive_return_20d_pct",
    "metadata_as_of_date",
    "metadata_source",
    "mfi_14",
    "mfi_14_available",
    "minus_di_14",
    "minute_completeness_pct",
    "minute_count",
    "missing_minute_count",
    "morning_amount_share_pct",
    "morning_return_pct",
    "morning_volume_share_pct",
    "name",
    "name_as_of_date",
    "name_source",
    "negative_day_ratio_20d_pct",
    "nonzero_trade_ratio_pct",
    "obv_imbalance_20d_pct",
    "ohlc_valid",
    "pb_mrq",
    "pe",
    "pe_ttm",
    "plus_di_14",
    "positive_day_ratio_20d_pct",
    "pre_close",
    "ps",
    "ps_ttm",
    "return_10d_available",
    "return_10d_pct",
    "return_120d_available",
    "return_120d_pct",
    "return_20d_available",
    "return_20d_pct",
    "return_250d_available",
    "return_250d_pct",
    "return_2d_available",
    "return_2d_pct",
    "return_3d_available",
    "return_3d_pct",
    "return_5d_available",
    "return_5d_pct",
    "return_60d_available",
    "return_60d_pct",
    "return_excess_kurtosis_20d",
    "return_skewness_20d",
    "rolling_10d_available",
    "rolling_120d_available",
    "rolling_14d_available",
    "rolling_20_stats_available",
    "rolling_20d_available",
    "rolling_250d_available",
    "rolling_5d_available",
    "rolling_60d_available",
    "rolling_max_drawdown_120d_pct",
    "rolling_max_drawdown_20d_pct",
    "rolling_max_drawdown_250d_pct",
    "rolling_max_drawdown_60d_pct",
    "rsi_14",
    "rsi_14_available",
    "sales_yield_ttm_pct",
    "schema_version",
    "sector_count",
    "sector_list",
    "sector_list_as_of_date",
    "sector_list_source",
    "sector_mean_return_pct",
    "sector_return_rank_available",
    "sector_return_rank_pct",
    "sector_return_vs_market_pct",
    "sector_universe_count",
    "signed_volume_imbalance_pct",
    "stoch_14_available",
    "stoch_d_14",
    "stoch_j_14",
    "stoch_k_14",
    "top5_minute_amount_share_pct",
    "total_mv",
    "total_share",
    "trade_date",
    "trade_day_of_month",
    "trade_day_of_year",
    "trade_month",
    "trade_quarter",
    "trade_weekday",
    "trade_year",
    "turnover_free_pct",
    "turnover_pct",
    "turnover_vs_avg20",
    "turnover_vs_avg5",
    "up_minute_count",
    "up_streak_days",
    "up_volume_share_pct",
    "volatility_120d_pct",
    "volatility_20d_pct",
    "volatility_250d_pct",
    "volatility_5d_pct",
    "volatility_60d_pct",
    "volume_ratio",
    "volume_vs_avg120",
    "volume_vs_avg20",
    "volume_vs_avg5",
    "volume_vs_avg60",
    "vwap",
    "vwap_deviation_pct",
    "williams_r_14",
    "worst_return_20d_pct",
    "zero_volume_minute_count",
)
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
    acceptance_path = job.reports / (str(job.c['end_year']) + '-sample') / 'acceptance.json'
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




def action_transform(job, code, date):
    """Event-based affine qfq, checked against every factor-change date.

    Cash/stock distributions are exact Tushare per-share values. A factor jump
    absent from supported events (e.g. rights issue) blocks, never guessed.
    """
    wrapped, path = api_request(job, 'dividend', {'ts_code': code})
    events = {}
    for row in api_rows(wrapped):
        ex = row.get('ex_date')
        if not ex or not date < ex <= job.c['anchor_date']:
            continue
        if row.get('div_proc') != '\u5b9e\u65bd':
            continue
        cash = number(row.get('cash_div_tax') or 0)
        stock = number(row.get('stk_div') or 0)
        if cash == stock == 0:
            continue
        if ex in events and events[ex] != (cash, stock):
            raise ValueError('ambiguous implemented distribution on ' + ex)
        events[ex] = (cash, stock)
    factors = job.factor_series(code)
    changed = set()
    previous = None
    for day, value in sorted(factors.items()):
        if previous is not None and value != previous and date < day <= job.c['anchor_date']:
            changed.add(day)
        previous = value
    if changed != set(events):
        raise ValueError('unsupported/missing company action dates: {} {}'.format(code, sorted(changed ^ set(events))))
    with localcontext() as context:
        context.prec = job.c['precision']
        weight, offset = Decimal(1), Decimal(0)
        for ex, (cash, stock) in sorted(events.items()):
            divisor = 1 + stock
            weight, offset = weight / divisor, (offset - cash) / divisor
    return weight, offset, {'path': str(path), 'sha256': sha(path), 'events': sorted(events)}


def legacy_record(job, code, date, raw, factor, anchor, metadata):
    weight, offset, actions = action_transform(job, code, date)
    return legacy_transform_record(job, code, date, raw, factor, anchor, metadata,
                                   weight, offset), actions


def legacy_transform_record(job, code, date, raw, factor, anchor, metadata, weight, offset):
    """The original {code: {i,d,code,name}} contract; d has the original 11 columns."""
    info = {name: (False if name.endswith('_available') or name.startswith('has_') else None)
            for name in LEGACY_INFO_FIELDS}
    market = code.rsplit('.', 1)[1]
    info.update({'name': '', 'trade_date': date, 'exchange': {'SH': 'SSE', 'SZ': 'SZSE', 'BJ': 'BSE'}[market], 'market': market,
                 'feature_frequency': 'daily', 'feature_cutoff': 'after_close',
                 'schema_version': 7, 'front_adjusted': True,
                 'adjustment_basis': 'company_action_affine',
                 'adjustment_basis_uses_future_actions': True,
                 'adjustment_weight': weight, 'adjustment_offset': offset,
                 'adj_factor': factor, 'latest_adj_factor': anchor,
                 'sector_list': [], 'metadata_source': 'tushare.daily_basic',
                 'daily_basic_available': 'daily_basic' in metadata,
                 'metadata_as_of_date': date, 'name_as_of_date': '', 'industry_as_of_date': '',
                 'name_source': '', 'industry_source': '', 'industry_name': '',
                 'sector_list_as_of_date': '', 'sector_list_source': ''})
    minutes = []
    previous = None
    with localcontext() as ctx:
        ctx.prec = job.c['precision']
        for row in raw:
            o, h, low, close = (x * weight + offset for x in row[1:5])
            delta = close - previous if previous is not None else Decimal(0)
            pct = delta / abs(previous) * 100 if previous else Decimal(0)
            minutes.append([date + row[0].replace(':', '') + '00', o, close, h, low,
                            row[5], row[6], abs(h-low), pct, delta, Decimal(0)])
            previous = close
        vol = sum((r[5] for r in raw), Decimal(0))
        amount = sum((r[6] for r in raw), Decimal(0))
        daily = metadata['daily']['values']
        preclose = Decimal(str(daily['pre_close'])) * weight + offset
        info.update({'bar_open': minutes[0][1], 'bar_close': minutes[-1][2],
                     'bar_high': max(r[3] for r in minutes), 'bar_low': min(r[4] for r in minutes),
                     'daily_volume': vol, 'daily_amount': amount, 'pre_close': preclose,
                     'daily_pct_chg': (minutes[-1][2] - preclose) / abs(preclose) * 100 if preclose else None,
                     'amplitude_pct': (max(r[3] for r in minutes)-min(r[4] for r in minutes)) / abs(preclose) * 100 if preclose else None,
                     'vwap': (amount / vol) * weight + offset if vol else None,
                     'turnover_source': 'dated_daily_basic' if 'daily_basic' in metadata else 'unavailable'})
        basic = metadata.get('daily_basic', {}).get('values', {})
        mapping = {'turnover_pct': 'turnover_rate', 'turnover_free_pct': 'turnover_rate_f',
                   'volume_ratio': 'volume_ratio', 'pe': 'pe', 'pe_ttm': 'pe_ttm',
                   'pb_mrq': 'pb', 'ps': 'ps', 'ps_ttm': 'ps_ttm',
                   'dividend_yield_pct': 'dv_ratio', 'dividend_yield_ttm_pct': 'dv_ttm'}
        for target, source in mapping.items():
            info[target] = basic.get(source)
        for field in ('total_mv', 'circ_mv', 'total_share', 'float_share', 'free_share'):
            info[field] = Decimal(str(basic[field])) * 10000 if basic.get(field) is not None else None
        info['daily_close'] = daily['close']
    return {code: {'i': info, 'd': minutes, 'code': code, 'name': info['name']}}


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
        if sha(target / 'minutes.jsonl') != old['output_sha256'] or old['source'] != str(job.archive(year)):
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
                    record, action_evidence = legacy_record(job, code, date, raw, factors[date], anchors[code], metadata)
                    evidence[action_evidence['path']] = {'path': action_evidence['path'], 'sha256': action_evidence['sha256']}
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
             'adjustment_method': 'implemented_cash_stock_actions_affine', 'format': 'legacy_i_d_schema7',
             'sample_only': True, 'manual_approval': False})
        if target.exists():
            # Refresh only our hash-verified sample, one data file; diagnostics live elsewhere.
            for name in ('minutes.jsonl', 'manifest.json'):
                os.replace(stage / name, target / name)
            stage.rmdir()
        else:
            os.replace(stage, target)
        report_target = job.reports / (str(year) + '-sample')
        report_target.mkdir(parents=True, exist_ok=True)
        for name in ('manifest.json', 'acceptance.json', 'human_comparison.csv', 'daily_comparison.csv'):
            path = target / name
            if path.is_file():
                os.replace(path, report_target / name)
        rows_count = sum(len(dates['dates']) for dates in job.c['samples'])
        source_total = 0
        with zipfile.ZipFile(job.archive(year)) as sizing_archive:
            source_total = sum(info.file_size for _, info in members(sizing_archive))
        # Use actual selected source rows, not compressed ZIP bytes, for size expansion.
        sample_minutes = 0
        with (target / 'minutes.jsonl').open(encoding='utf-8') as result_file:
            for line in result_file:
                sample_minutes += len(next(iter(json.loads(line).values()))['d'])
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
    manifest = json.loads((job.reports / (str(year) + '-sample') / 'manifest.json').read_text(encoding='utf-8'))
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
            wrapped = json.loads(line, parse_float=Decimal, parse_int=Decimal)
            if len(wrapped) != 1:
                raise ValueError('legacy JSONL line must have exactly one security key')
            code, data = next(iter(wrapped.items()))
            info = data['i']
            record = {'code': code, 'trade_date': info['trade_date'],
                      'adjustment': {'ratio': info['adjustment_weight'], 'offset': info['adjustment_offset']},
                      'minutes': [[r[0][8:10]+':'+r[0][10:12], r[1], r[3], r[4], r[2], r[5], r[6]] for r in data['d']],
                      'daily': {'volume_shares': info['daily_volume'], 'amount_yuan': info['daily_amount']}}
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
                actions_response, _ = api_request(job, 'dividend', {'ts_code': code})
                actions = {}
                for event in api_rows(actions_response):
                    if event.get('div_proc') == '\u5b9e\u65bd' and event.get('ex_date') and date < event['ex_date'] <= job.c['anchor_date']:
                        actions[event['ex_date']] = (Decimal(str(event.get('cash_div_tax') or 0)), Decimal(str(event.get('stk_div') or 0)))
                max_replay = Decimal(0)
                for index, (src, dst) in enumerate(zip(rows, rec['minutes'])):
                    if src['trade_time'][11:16] != dst[0]:
                        raise ValueError('minute timestamp differs')
                    for col, field in enumerate(FIELDS[:4], 1):
                        raw_price = Decimal(src[field])
                        expected_price = raw_price
                        for ex, (cash, bonus) in sorted(actions.items()):
                            expected_price = (expected_price - cash) / (1 + bonus)
                        error = abs(dst[col] - expected_price)
                        replay_error = abs((dst[col] - offset) / ratio - raw_price)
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
                            'ratio': str(ratio), 'offset': str(offset), 'qfq_close': str(dst[4]), 'replay_close': str((dst[4]-offset)/ratio),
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
    report_target = job.reports / (str(year) + '-sample')
    save(report_target / 'acceptance.json', report)
    save(job.reports / 'source_differences.json', report)
    with (report_target / 'human_comparison.csv').open('w', encoding='utf-8-sig', newline='') as target_file:
        writer = csv.DictWriter(target_file, fieldnames=list(comparisons[0]))
        writer.writeheader()
        writer.writerows(comparisons)
    with (report_target / 'daily_comparison.csv').open('w', encoding='utf-8-sig', newline='') as target_file:
        writer = csv.DictWriter(target_file, fieldnames=list(daily_comparisons[0]))
        writer.writeheader()
        writer.writerows(daily_comparisons)
    return report


def main(argv=None):
    p = argparse.ArgumentParser(prog='quant-etl minute-history')
    p.add_argument('command', choices=['inventory', 'features', 'sample', 'validate', 'budget', 'build', 'run'])
    p.add_argument('--config', type=Path, default=Path(__file__).resolve().parents[4] / 'config/quant_etl.toml')
    p.add_argument('--year', type=int)
    p.add_argument('--refresh-sample', action='store_true', help='Replace only a hash-verified existing sample')
    args = p.parse_args(argv)
    job = Job(args.config)
    if args.command == 'inventory':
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
    else:
        result = {'years': []}
        for year in job.years():
            result['years'].append(build_year(job, year))
    print(json_text(result), flush=True)
    return 1 if result.get('status', '').startswith('blocked') else 0


if __name__ == '__main__':
    raise SystemExit(main())
