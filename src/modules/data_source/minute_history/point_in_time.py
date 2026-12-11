"""Availability rules for historical records used in intraday training."""

import hashlib
import json
from datetime import date as calendar_date, datetime
from decimal import Decimal, ROUND_HALF_UP, localcontext


_REFERENCE_FIELDS = (
    ('name', 'name', '', {'tushare.namechange'}),
    ('industry_name', 'industry', None, {'tushare.index_member_all:SW'}),
    ('sector_list', 'sector_list', [], {'tushare.index_member_all:SW'}),
)


def _parse_day(value):
    if not isinstance(value, str):
        return None
    if len(value) == 8 and value.isascii() and value.isdecimal():
        value = '{}-{}-{}'.format(value[:4], value[4:6], value[6:])
    try:
        return calendar_date.fromisoformat(value)
    except ValueError:
        return None


def protect_record_metadata(info, date):
    """Keep dated reference values only when public before the session."""
    session = _parse_day(date)
    if session is None:
        raise ValueError('invalid trade date for point-in-time record')

    # A dated retrospective response does not certify what version was
    # available at the time. Keep the daily values at their original date.
    info['daily_feature_availability'] = 'next_trading_day_or_later'
    info['provider_revision_history_verified'] = False

    withheld = []
    for field, prefix, missing_value, trusted_sources in _REFERENCE_FIELDS:
        source_key = prefix + '_source'
        effective_key = prefix + '_as_of_date'
        available_key = prefix + '_available_date'
        if info.get(field) and info.get(source_key) in trusted_sources:
            effective = _parse_day(info.get(effective_key))
            available = _parse_day(info.get(available_key))
            if effective and available and effective <= session and available < session:
                continue

        info[field] = [] if field == 'sector_list' else missing_value
        info[source_key] = ''
        info[effective_key] = ''
        info.pop(available_key, None)
        withheld.append(field)

    if 'sector_list' in withheld:
        info.pop('sector_list_scope', None)
    info['point_in_time_reference_withheld'] = withheld
    info['basic_metadata_status'] = ('point_in_time_reference_partial' if withheld
                                     else 'point_in_time_reference_available')

def minute_turnover(volume_lots, float_share, precision=4):
    """Percentage from lots and ten-thousand shares."""
    if float_share is None:
        return None
    with localcontext() as context:
        context.prec = 80
        return (Decimal(str(volume_lots)) / Decimal(str(float_share))).quantize(
            Decimal(1).scaleb(-precision), rounding=ROUND_HALF_UP)


def load_backtest_day(path, manifest):
    """Load a published day, exclude quarantines and resolve duplicate BSE aliases."""
    if manifest.get('adjustment_basis') != 'daily_adj_divided_by_first_adj':
        raise ValueError('backtest requires PIT minute data')
    name = path.name
    date = name.removeprefix('hs_quant_base_').removesuffix('.json')
    if name != f'hs_quant_base_{date}.json' or len(date) != 8 or _parse_day(date) is None:
        raise ValueError('invalid daily PIT filename: ' + name)
    expected = manifest['outputs'][name]['sha256']
    digest = hashlib.sha256()
    records = {}
    with path.open('rb') as source:
        for line in source:
            digest.update(line)
            wrapped = json.loads(line, parse_float=Decimal)
            if len(wrapped) != 1:
                raise ValueError('expected one security per line')
            record = next(iter(wrapped.values()))
            info = record['i']
            source_code = record['code']
            if (info.get('trade_date') != date or not source_code.endswith(
                    ('.SH', '.SZ', '.BJ')) or len(source_code) != 9 or
                    not source_code[:6].isascii() or not source_code[:6].isdecimal() or
                    next(iter(wrapped)) != source_code[:6]):
                raise ValueError('daily record identity or date differs from the file: ' + name)
            if info.get('source_price_quality', {}).get('status') == 'quarantined':
                continue
            canonical = source_code
            if source_code.endswith('.BJ'):
                canonical = info.get('adjustment_factor_code', source_code)
                if not canonical.startswith('920') or not canonical.endswith('.BJ'):
                    raise ValueError('BSE factor code is not canonical: ' + source_code)
                if source_code.startswith('920'):
                    if canonical != source_code:
                        raise ValueError('920 source code maps to another security: ' + source_code)
                elif info.get('adjustment_factor_source') != 'tushare_canonical_bse':
                    raise ValueError('unrepaired BSE price series: ' + source_code)
            prior = records.get(canonical)
            if prior is not None:
                if prior['code'] == source_code or not source_code.endswith('.BJ'):
                    raise ValueError('duplicate security in daily PIT file: ' + source_code)
                if prior['d'] != record['d']:
                    raise ValueError('conflicting BSE minute records: ' + canonical)
                if source_code != canonical:
                    continue
            records[canonical] = record
    if digest.hexdigest() != expected:
        raise ValueError('published PIT input hash differs: ' + name)
    return records


def adjacent_session_returns(previous, current, previous_date, current_date, market_sessions):
    """Build a one-session label only when both calendar sessions are present."""
    try:
        previous_index = market_sessions.index(previous_date)
        current_index = market_sessions.index(current_date)
    except ValueError as error:
        raise ValueError('return date is missing from the market calendar') from error
    if current_index != previous_index + 1:
        raise ValueError('one-session returns require consecutive market dates')
    if any(row['i']['trade_date'] != previous_date for row in previous.values()):
        raise ValueError('previous records do not match their market date')
    if any(row['i']['trade_date'] != current_date for row in current.values()):
        raise ValueError('current records do not match their market date')
    return {code: current[code]['i']['post_close']['bar_close'] /
            previous[code]['i']['post_close']['bar_close'] - 1
            for code in previous.keys() & current.keys()}


def post_close_features_for_next_session(records, feature_date, execution_date, market_sessions):
    """Expose completed daily fields only to a later trading session."""
    try:
        feature_index = market_sessions.index(feature_date)
        execution_index = market_sessions.index(execution_date)
    except ValueError as error:
        raise ValueError('feature and execution dates must belong to the market calendar') from error
    if execution_index != feature_index + 1:
        raise ValueError('post-close features are only available to the next session')
    if any(record['i']['trade_date'] != feature_date for record in records.values()):
        raise ValueError('feature records do not match their market date')
    return {code: record['i']['post_close'] for code, record in records.items()}


def minute_prefix(record, decision_timestamp):
    """Return only minute bars ending at or before the decision timestamp."""
    if len(decision_timestamp) != 14 or not decision_timestamp.isdigit():
        raise ValueError('decision timestamp must use YYYYMMDDHHMMSS')
    datetime.strptime(decision_timestamp, '%Y%m%d%H%M%S')
    trade_date = record['i']['trade_date']
    if not decision_timestamp.startswith(trade_date):
        raise ValueError('decision timestamp must match the record trade date')
    return [bar for bar in record['d'] if bar[0] <= decision_timestamp]


def intraday_feature_minutes(record, decision_timestamp, percent_precision=4):
    """Build a causal minute view using last traded prices for zero-trade bars."""
    bars = []
    last_close = None
    scale = Decimal(1).scaleb(-percent_precision)
    for bar in minute_prefix(record, decision_timestamp):
        timestamp, opening, close, high, low, volume, amount, spread, _, _, turnover = bar
        if not volume and not amount:
            opening = close = high = low = last_close
            spread = None if last_close is None else Decimal(0)
        change = None if last_close is None else Decimal(close) - Decimal(last_close)
        pct = None if change is None else (change * 100 / Decimal(last_close)).quantize(
            scale, rounding=ROUND_HALF_UP)
        bars.append([timestamp, opening, close, high, low, volume, amount, spread,
                     pct, change, turnover])
        last_close = close
    return bars


def intraday_reference_features(record):
    """Return only reference fields with verified pre-session availability."""
    info = dict(record['i'])
    blocked = set(info.get('reference_only_fields', ())) | set(
        info.get('point_in_time_reference_withheld', ()))
    protect_record_metadata(info, info['trade_date'])
    blocked.update(info['point_in_time_reference_withheld'])
    return {field: info[field] for field, _, _, _ in _REFERENCE_FIELDS
            if field not in blocked}


def recover_raw_price(adjusted_price, info):
    """Recover an execution-price reference from the PIT affine transform."""
    if (info.get('adjustment_basis') != 'daily_adj_divided_by_first_adj' or
            info.get('adjustment_basis_uses_future_actions') is not False):
        raise ValueError('raw-price recovery requires a PIT adjustment record')
    weight = Decimal(str(info['adjustment_weight']))
    if weight <= 0:
        raise ValueError('invalid PIT price weight')
    return (Decimal(str(adjusted_price)) - Decimal(str(info.get('adjustment_offset', 0)))) / weight
