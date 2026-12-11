"""Preflight exact daily adjustment-factor coverage before annual parsing."""
import argparse
import json
import re
import zipfile
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from .pipeline import Job, included_members, members, repair_missing_factor, save


DATE_PREFIX = re.compile(rb'^[0-9]{4}-[0-9]{2}-[0-9]{2}')


def source_dates(job, archive, member, year):
    """Collect dates with traded volume or value, excluding full-day placeholders."""
    dates = set()
    previous = None
    with archive.open(member) as source:
        header = source.readline().decode(job.c['source_encoding']).lstrip('\ufeff')
        fields = [field.strip() for field in header.rstrip('\r\n').split(',')]
        if 'trade_time' not in fields or 'vol' not in fields or 'amount' not in fields:
            raise ValueError('missing trade_time/vol/amount source columns: ' + member.filename)
        time_index, volume_index, amount_index = (fields.index(name) for name in
                                                   ('trade_time', 'vol', 'amount'))
        for index, line in enumerate(source, 1):
            if index % 4096 == 0:
                job.check()
            if not line.strip():
                continue
            values = line.rstrip(b'\r\n').split(b',')
            if max(time_index, volume_index, amount_index) >= len(values):
                raise ValueError('malformed source row: ' + member.filename)
            stamp = values[time_index].strip().strip(b'"')
            if not DATE_PREFIX.match(stamp):
                raise ValueError('invalid source timestamp in ' + member.filename)
            date = stamp[:10].replace(b'-', b'').decode('ascii')
            if date[:4] != str(year):
                raise ValueError('source date/year mismatch: {} {}'.format(member.filename, date))
            if previous is not None and date < previous:
                raise ValueError('source dates are not sorted: ' + member.filename)
            previous = date
            try:
                volume = Decimal(values[volume_index].strip().strip(b'"').decode('ascii'))
                amount = Decimal(values[amount_index].strip().strip(b'"').decode('ascii'))
            except (UnicodeDecodeError, ArithmeticError, ValueError) as error:
                raise ValueError('invalid source volume/amount in ' + member.filename) from error
            if not volume.is_finite() or not amount.is_finite():
                raise ValueError('nonfinite source volume/amount in ' + member.filename)
            if volume != 0 or amount != 0:
                dates.add(date)
    return sorted(dates)


def _protect_unfinished_checkpoints(job, year, affected_codes):
    stage = job.paths['output_root'].with_name('.' + str(year) + '.staging')
    checkpoint = job.reports / str(year) / 'build-checkpoint.json'
    if stage.exists() or checkpoint.exists():
        raise RuntimeError('factor preflight must run before the annual build starts')
    for report in job.reports.iterdir():
        if not report.is_dir() or not report.name.isdigit():
            continue
        target = job.paths['output_root'] / report.name
        checkpoint_path = report / 'build-checkpoint.json'
        if target.exists() or not checkpoint_path.is_file():
            continue
        prior = json.loads(checkpoint_path.read_text(encoding='utf-8'))
        overlap = affected_codes.intersection(prior.get('factor_hashes', {}))
        if overlap:
            raise RuntimeError('factor preflight would change an unfinished checkpoint; resolve year {} first: {}'.format(
                report.name, ','.join(sorted(overlap)[:10])))


def prepare_year_factors(job, year):
    if year not in job.years():
        raise ValueError('year outside configured scope')
    target = job.paths['output_root'] / str(year)
    if target.exists():
        raise FileExistsError('annual output already exists; validate it instead of factor preflight')
    stage = target.with_name('.' + str(year) + '.staging')
    checkpoint = job.reports / str(year) / 'build-checkpoint.json'
    if stage.exists() or checkpoint.exists():
        raise RuntimeError('factor preflight must run before the annual build starts')

    report_dir = job.reports / str(year)
    job.reports.mkdir(parents=True, exist_ok=True)
    progress_path = report_dir / 'factor-preflight-progress.json'
    missing_by_date = defaultdict(list)
    missing_by_code = defaultdict(set)
    missing_pairs_seen = 0
    with zipfile.ZipFile(job.archive(year)) as archive:
        entries = included_members(job, members(archive))
        total = len(entries)
        for index, (code, member) in enumerate(entries, 1):
            factor_path = (job.factor_path(code) if hasattr(job, 'factor_path') else
                           job.paths['factor_dir'] / (code + '.csv'))
            if not factor_path.is_file():
                raise ValueError('historical factor file missing: ' + code)
            factors = job.factor_series(code)
            for date in source_dates(job, archive, member, year):
                if date not in factors:
                    missing_by_date[date].append(code)
                    missing_by_code[code].add(date)
                    missing_pairs_seen += 1
            if index % 25 == 0 or index == total:
                save(progress_path, {'year': year, 'phase': 'scanning',
                    'securities_scanned': index, 'securities_total': total,
                    'missing_pairs': missing_pairs_seen,
                    'missing_dates': len(missing_by_date)})

    affected_codes = {code for codes in missing_by_date.values() for code in codes}
    _protect_unfinished_checkpoints(job, year, affected_codes)
    missing_pairs = missing_pairs_seen
    if not missing_pairs:
        result = {'status': 'factor_coverage_complete', 'year': year,
                  'securities_scanned': total, 'missing_pairs': 0, 'api_dates_requested': 0}
        save(report_dir / 'factor-preflight.json', result)
        save(progress_path, dict(result, phase='complete'))
        return result

    repaired = 0
    missing_dates = sorted(missing_by_date)
    for date_index, date in enumerate(missing_dates, 1):
        job.adj_factor_by_date = {}
        for code in sorted(missing_by_date[date]):
            if date in job.factor_series(code):
                continue
            repair_missing_factor(job, year, code, date)
            repaired += 1
        save(progress_path, {'year': year, 'phase': 'repairing',
            'securities_scanned': total, 'securities_total': total,
            'missing_pairs': missing_pairs, 'repaired_pairs': repaired,
            'api_dates_completed': date_index, 'api_dates_total': len(missing_dates),
            'last_trade_date': date})

    remaining = []
    for code, dates in missing_by_code.items():
        factors = job.factor_series(code)
        missing_dates_for_code = sorted(date for date in dates if date not in factors)
        if missing_dates_for_code:
            remaining.append({'code': code, 'dates': sorted(missing_dates_for_code)})
    if remaining:
        raise RuntimeError('factor preflight left unresolved exact dates')
    result = {'status': 'factor_coverage_repaired', 'year': year,
              'securities_scanned': total, 'missing_pairs': missing_pairs,
              'repaired_pairs': repaired, 'api_dates_requested': len(missing_by_date),
              'affected_securities': len(affected_codes), 'remaining_gaps': remaining}
    save(report_dir / 'factor-preflight.json', result)
    save(progress_path, dict(result, phase='complete'))
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(prog='minute-history factor-preflight')
    parser.add_argument('--year', type=int, required=True)
    parser.add_argument('--config', type=Path, default=Path(__file__).resolve().parents[4] / 'config/quant_etl.toml')
    args = parser.parse_args(argv)
    result = prepare_year_factors(Job(args.config), args.year)
    print(json.dumps(result, ensure_ascii=False), flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
