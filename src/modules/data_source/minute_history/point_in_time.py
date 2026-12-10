"""Availability rules for historical records used in intraday training."""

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
