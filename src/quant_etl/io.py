import csv
import hashlib
import io
import json
import math
import os
import re
import zipfile
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Tuple

from .models import FactorRow

CODE_RE = re.compile(r"^\d{6}\.(?:SZ|SH|BJ)$")
LEGACY_CODE_RE = re.compile(r"^T\d{5}\.(?:SZ|SH|BJ)$")
SHORT_CODE_RE = re.compile(r"^(\d{1,5})\.(SZ|SH|BJ)$")
DATE_RE = re.compile(r"^\d{8}$")
ARCHIVE_RE = re.compile(r"^(20\d{2})-(\d{2})-(\d{2})\.zip$")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def atomic_write_json(path: Path, value: object) -> None:
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(
        json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    os.replace(str(temporary), str(path))


def normalize_factor(value: str) -> str:
    text = str(value).strip()
    number = float(text)
    if not math.isfinite(number) or number <= 0:
        raise ValueError("adjustment factor must be positive: {!r}".format(value))
    return text


def validate_row(
    row: Dict[str, str], context: str, corrections: List[dict] = None
) -> FactorRow:
    code = str(row.get("code") or "").strip().upper()
    date = str(row.get("date") or "").strip().replace("-", "")
    if not (CODE_RE.fullmatch(code) or LEGACY_CODE_RE.fullmatch(code)):
        short = SHORT_CODE_RE.fullmatch(code)
        if not short:
            raise ValueError("{}: invalid code {!r}".format(context, code))
        corrected = "{}.{}".format(short.group(1).zfill(6), short.group(2))
        if corrections is not None:
            corrections.append(
                {"context": context, "source_code": code, "output_code": corrected}
            )
        code = corrected
    if not DATE_RE.fullmatch(date):
        raise ValueError("{}: invalid date {!r}".format(context, date))
    return FactorRow(code, date, normalize_factor(row.get("adj_factor", "")))


def read_baseline(path: Path, corrections: List[dict] = None) -> Iterator[FactorRow]:
    with path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        if not reader.fieldnames or not {"code", "date", "adj_factor"}.issubset(reader.fieldnames):
            raise ValueError("{}: invalid columns".format(path))
        for line, row in enumerate(reader, 2):
            source_code = str(row.get("code") or "").strip().upper()
            short = SHORT_CODE_RE.fullmatch(source_code)
            if short:
                if corrections is not None:
                    corrections.append(
                        {
                            "context": "{}:{}".format(path, line),
                            "source_code": source_code,
                            "candidate_left_padded_code": "{}.{}".format(
                                short.group(1).zfill(6), short.group(2)
                            ),
                            "resolution": "discarded_malformed_short_code",
                            "discarded_factor": str(row.get("adj_factor") or "").strip(),
                        }
                    )
                continue
            yield validate_row(row, "{}:{}".format(path, line))


def read_snapshot(
    path: Path, corrections: List[dict] = None
) -> Tuple[str, List[FactorRow], str]:
    match = ARCHIVE_RE.fullmatch(path.name)
    if not match:
        raise ValueError("invalid snapshot archive name: {}".format(path))
    date = "".join(match.groups())
    with zipfile.ZipFile(str(path)) as archive:
        bad = archive.testzip()
        if bad:
            raise ValueError("{}: CRC failure in {}".format(path, bad))
        names = [name for name in archive.namelist() if not name.endswith("/")]
        if len(names) != 1:
            raise ValueError("{}: expected one CSV member".format(path))
        payload = archive.read(names[0]).decode("gb18030")
    rows_by_code = {}
    origins = {}
    for line, row in enumerate(csv.DictReader(io.StringIO(payload)), 2):
        context = "{}:{}".format(path, line)
        source_code = str(row.get("code") or "").strip().upper()
        source_is_canonical = bool(
            CODE_RE.fullmatch(source_code) or LEGACY_CODE_RE.fullmatch(source_code)
        )
        if SHORT_CODE_RE.fullmatch(source_code):
            corrected = validate_row(row, context).code
            if corrections is not None:
                corrections.append({
                    "context": context,
                    "source_code": source_code,
                    "candidate_left_padded_code": corrected,
                    "resolution": "discarded_malformed_short_code",
                    "discarded_factor": str(row.get("adj_factor") or "").strip(),
                })
            continue
        item = validate_row(row, context, corrections)
        if item.date != date:
            raise ValueError("{}: row date {} differs from archive date {}".format(path, item.date, date))
        existing = rows_by_code.get(item.code)
        if existing is not None:
            existing_canonical = origins[item.code]["canonical"]
            if float(existing.adj_factor) == float(item.adj_factor):
                continue
            raise ValueError("{}: conflicting duplicate code {}".format(path, item.code))
        rows_by_code[item.code] = item
        origins[item.code] = {
            "canonical": source_is_canonical,
            "context": context,
            "source_code": source_code,
        }
    rows = list(rows_by_code.values())
    return date, rows, sha256_file(path)


def select_snapshot_archives(root: Path, cutoff: str, end: str) -> Tuple[List[Path], List[dict]]:
    selected: Dict[str, Path] = {}
    rejected: List[dict] = []
    for path in sorted(root.rglob("*.zip")):
        match = ARCHIVE_RE.fullmatch(path.name)
        if not match:
            continue
        date = "".join(match.groups())
        if not cutoff < date <= end:
            continue
        expected_month = "{}-{}".format(date[:4], date[4:6])
        month_matches = path.parent.name == expected_month
        current = selected.get(date)
        if current is None:
            selected[date] = path
            continue
        current_matches = current.parent.name == expected_month
        if month_matches and not current_matches:
            rejected.append({"path": str(current), "reason": "directory month does not match snapshot date"})
            selected[date] = path
        elif current_matches and not month_matches:
            rejected.append({"path": str(path), "reason": "directory month does not match snapshot date"})
        else:
            raise ValueError("ambiguous snapshots for {}: {}, {}".format(date, current, path))
    paths = [selected[date] for date in sorted(selected)]
    return paths, rejected


def write_factor_csv(path: Path, rows: Iterable[FactorRow], encoding: str) -> Tuple[int, str, str]:
    first = ""
    last = ""
    count = 0
    with path.open("x", encoding=encoding, newline="") as target:
        writer = csv.writer(target, lineterminator="\n")
        writer.writerow(["code", "date", "adj_factor"])
        for row in rows:
            writer.writerow([row.code, row.date, row.adj_factor])
            first = first or row.date
            last = row.date
            count += 1
    return count, first, last
