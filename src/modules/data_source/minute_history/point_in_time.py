"""Availability rules for historical records used in intraday training."""

import hashlib
import json
from datetime import date as calendar_date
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
            if info.get('source_price_quality', {}).get('status') == 'quarantined':
                continue
            code = record['code']
            canonical = info.get('adjustment_factor_code', code)
            if code.endswith('.BJ') and info.get('adjustment_factor_source') != 'tushare_canonical_bse':
                raise ValueError('unrepaired BSE price series: ' + code)
            prior = records.get(canonical)
            if prior is not None:
                if any(a[:10] != b[:10] for a, b in zip(prior['d'], record['d'])) or len(prior['d']) != len(record['d']):
                    raise ValueError('conflicting BSE minute records: ' + canonical)
                if code != canonical:
                    continue
            records[canonical] = record
    if digest.hexdigest() != expected:
        raise ValueError('published PIT input hash differs: ' + name)
    return records


def adjacent_session_returns(previous, current, previous_date, current_date, prior_market_session):
    """Build a one-session label only when both calendar sessions are present."""
    if previous_date != prior_market_session or previous_date >= current_date:
        raise ValueError('one-session returns require consecutive market dates')
    return {code: current[code]['i']['post_close']['bar_close'] /
            previous[code]['i']['post_close']['bar_close'] - 1
            for code in previous.keys() & current.keys()}
