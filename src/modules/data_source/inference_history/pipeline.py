"""Publish inference-schema files from accepted PIT minute history."""

import argparse
import concurrent.futures
import hashlib
import importlib.util
import json
import os
import re
import sys
import threading
import tempfile
import time
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

from ..minute_history.pipeline import Job, api_request, api_rows, json_text, save, sha, tomllib
from ..minute_history.point_in_time import minute_turnover


BASIS = "daily_adj_divided_by_first_adj"
IDENTITY = re.compile(rb'^\s*\{"(\d{6})":\{"i":')
POST_CLOSE = ("total_mv", "circ_mv", "pe_ttm", "pb_mrq", "turnover_pct")
ADJUSTMENT = ("adj_factor", "adjustment_anchor_factor", "adjustment_anchor_date",
              "adjustment_basis", "adjustment_weight", "adjustment_offset",
              "adjustment_basis_uses_future_actions", "front_adjusted")


def _round(value, places):
    return Decimal(str(value)).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON field " + key)
        result[key] = value
    return result


def _load_sectors(path):
    result = {}
    with path.open("r", encoding="utf-8") as source:
        for line in source:
            if not line.strip():
                continue
            item = json.loads(line, object_pairs_hook=_unique_object)
            code, record = next(iter(item.items()))
            info = record.get("i", {})
            if isinstance(info.get("sector_list"), list) and info["sector_list"]:
                result[code] = (info["sector_list"], info.get("sector_list_source"),
                                info.get("sector_list_as_of_date"))
    return result


def _daily_basic_share_map(job, trade_date):
    fields = job.c["annual"]["fields"]["daily_basic"]
    wrapped, path = api_request(job, "daily_basic", {"trade_date": trade_date}, fields)
    shares = {}
    for row in api_rows(wrapped):
        value = row.get("float_share")
        if value is not None and Decimal(str(value)) > 0:
            code = row.get("ts_code")
            if code in shares and shares[code] != Decimal(str(value)):
                raise ValueError("Conflicting daily float_share for " + str(code))
            shares[code] = Decimal(str(value))
    return shares, sha(path)


def _metadata(record, factors, date, legacy_anchor, sector_reference):
    info = record["i"]
    code = record["code"]
    no_factor = factors is None
    if no_factor:
        first_date = first_factor = target_factor = anchor_factor = None
        price_scale = None
    else:
        if date not in factors or legacy_anchor not in factors:
            raise ValueError("Missing dated adjustment factor for " + code + " on " + date)
        first_date = min(factors)
        first_factor = factors[first_date]
        target_factor = factors[date]
        anchor_factor = factors[legacy_anchor]
        if min(first_factor, target_factor, anchor_factor) <= 0:
            raise ValueError("Nonpositive adjustment factor for " + code)
        price_scale = anchor_factor / first_factor
    sector = sector_reference.get(record["stock_code"], sector_reference.get(code))
    sector_list = sector[0] if sector else info.get("sector_list", [])
    industry = info.get("industry_name")
    if not industry:
        industry = next((value.split(":", 1)[1] for value in (sector_list or [])
                         if isinstance(value, str) and value.startswith("SW2:")), None)
    if not sector_list and industry:
        sector_list = [industry]
    def market_value(key):
        value = info.get(key)
        if value is None or Decimal(str(value)) < 0:
            return None
        return _round(Decimal(str(value)) / Decimal(100000000), 4)

    def ratio(key):
        value = info.get(key)
        if value is None or Decimal(str(value)) < 0:
            return None
        return _round(value, 4)

    result = {
        "name": info.get("name") or record.get("name", ""),
        "industry_name": industry,
        "total_mv": market_value("total_mv"),
        "circ_mv": market_value("circ_mv"),
        "pe_ttm": ratio("pe_ttm"),
        "pb_mrq": ratio("pb_mrq"),
        "schema_version": 2,
        "metadata_source": info.get("metadata_source"),
        "sector_list": sector_list or [],
        "sector_list_source": sector[1] if sector else info.get("sector_list_source"),
        "sector_list_as_of_date": sector[2] if sector else info.get("sector_list_as_of_date"),
        "turnover_pct": ratio("turnover_pct"),
        "adj_factor": target_factor,
        "adjustment_anchor_factor": first_factor,
        "adjustment_anchor_date": first_date,
        "adjustment_basis": BASIS,
        "adjustment_weight": None if no_factor else _round(target_factor / first_factor, 12),
        "adjustment_offset": 0,
        "adjustment_basis_uses_future_actions": False,
        "front_adjusted": False,
    }
    if no_factor:
        result["adj_factor"] = None
        result["adjustment_anchor_factor"] = None
        result["adjustment_anchor_date"] = None
        result["adjustment_factor_status"] = "unavailable_for_zero_activity_security"
    if not result["name"]:
        raise ValueError("Missing stock name for " + code)
    if not result["industry_name"]:
        raise ValueError("Missing industry name for " + code)
    result.pop("xt_bk", None)
    return result, price_scale


def _convert_bar(bar, price_scale, float_share, precision, amount_divisor=10000):
    if len(bar) != 11:
        raise ValueError("Expected 11 minute fields")
    result = list(bar)
    for index in (1, 2, 3, 4, 7, 9):
        result[index] = _round(Decimal(str(bar[index])) * price_scale, 4)
    result[5] = _round(bar[5], 0)
    result[6] = _round(Decimal(str(bar[6])) / Decimal(amount_divisor), 6)
    result[8] = _round(bar[8], 4)
    result[10] = minute_turnover(bar[5], float_share, precision)
    return result


def _load_tdx(script_path, tdx_src):
    if not script_path.is_file():
        raise FileNotFoundError("Hermes TDX entrypoint is missing: " + str(script_path))
    spec = importlib.util.spec_from_file_location("hermes_inference_tdx_source", script_path)
    if spec is None or spec.loader is None:
        raise RuntimeError("Could not load Hermes TDX entrypoint")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    args = argparse.Namespace(tdx_src=tdx_src, host=None, port=None)
    return module, module._load_tdx(args)


def _tdx_bars(module, source, job, record, date, calendar, shares, share_cache_sha,
              precision, clients, clients_lock, worker_local, factor_cache,
              legacy_anchor):
    Adjust, Market, MacClient, Category, Period = source
    code = record["stock_code"]
    security_code = record["code"]
    market = module._market({"code": record["code"]}, code, Market)
    offset = (len(calendar) - calendar.index(date) - 1) * module.MINUTE_BARS_PER_DAY
    local = worker_local
    has_legacy_activity = any(Decimal(str(bar[5])) or Decimal(str(bar[6]))
                              for bar in record["legacy_bars"])
    if not has_legacy_activity:
        record["i"]["minute_source"] = "legacy_zero_activity_placeholders"
        record["i"]["minute_price_source"] = "no_traded_minute_rows"
        ref = shares.get(record["code"])
        record["i"]["minute_turnover_status"] = (
            "estimated_prior_session_float_share" if ref is not None else
            "no_cached_prior_session_float_share")
        record["i"]["minute_turnover_reference"] = ({
            "source": "tushare.daily_basic",
            "trade_date": record["prior_trade_date"],
            "float_share": ref,
            "ts_code": record["code"],
            "precision": precision,
            "cache_sha256": share_cache_sha,
        } if ref is not None else None)
        record["d"] = []
        return

    def get_client(host):
        clients_by_host = getattr(local, "clients", None)
        if clients_by_host is None:
            clients_by_host = local.clients = {}
        client = clients_by_host.get(host)
        if client is None:
            client = MacClient(host=host, port=job.tdx_port, timeout=20,
                               heartbeat_interval=0)
            client.connect()
            clients_by_host[host] = client
            with clients_lock:
                clients.append(client)
        return client

    def fetch():
        errors = []
        hosts = job.tdx_hosts if has_legacy_activity else [job.tdx_host]
        for host in hosts:
            try:
                client = get_client(host)
                frame = module._fetch_target_day(client, market, code, date, offset,
                                                 calendar, Period, Adjust)
                rows = module._records_for_date(frame, date, 1.0)
                if rows or not has_legacy_activity:
                    record["i"]["minute_tdx_hosts_checked"] = hosts[:hosts.index(host) + 1]
                    return rows, None, []
                errors.append(RuntimeError("TDX returned no minute rows"))
            except Exception as error:
                errors.append(error)
        record["i"]["minute_tdx_hosts_checked"] = list(hosts)
        return [], errors[-1] if errors else RuntimeError("TDX minute rows unavailable"), list(hosts)

    rows = []
    source_error = None
    hosts_checked = []
    fallback_used = False
    rows, source_error, hosts_checked = fetch()

    if (source_error is not None or not rows) and has_legacy_activity:
        factor_info = factor_cache[record["code"]]
        factors = factor_info["by_date"]
        first_date = factor_info["first_date"]
        price_scale = factor_info["anchor_factor"] / factor_info["first_factor"]
        rows = [_convert_bar(bar, price_scale, None, precision, amount_divisor=10000)
                for bar in record["legacy_bars"]]
        record["i"]["minute_source_exception"] = (
            "TDX MAC returned no minute bars on configured hosts {}; the legacy QFQ bars "
            "were retained and rebased to the PIT factor anchor".format(
                ",".join(hosts_checked)))
        record["i"]["minute_source"] = "legacy_qfq_factor_rebase"
        record["i"]["minute_price_source"] = "legacy_qfq_factor_rebase"
        fallback_used = True
    elif has_legacy_activity and not rows:
        raise source_error or ValueError("TDX minute rows missing for traded security " + code)
    if not rows and any(Decimal(str(bar[5])) or Decimal(str(bar[6]))
                        for bar in record["legacy_bars"]):
        raise ValueError("TDX returned no minute rows for traded security " + code)
    if rows and not fallback_used:
        factor_info = factor_cache[record["code"]]
        first_date = factor_info["first_date"]
        price_scale = factor_info["by_date"][date] / factor_info["first_factor"]
        rows = [_convert_bar(bar, price_scale, None, precision, amount_divisor=1)
                for bar in rows]
        record["i"]["minute_source"] = "tdx_mac_raw"
        record["i"]["minute_price_source"] = "tdx_mac_raw"
    if not rows:
        record["i"]["minute_source"] = "tdx_no_trading_activity"
    for bar in rows:
        bar[10] = minute_turnover(bar[5], shares.get(record["code"]), precision)
    ref = shares.get(record["code"])
    record["i"]["minute_turnover_status"] = (
        "estimated_prior_session_float_share" if ref is not None else
        "no_cached_prior_session_float_share")
    record["i"]["minute_turnover_reference"] = ({
        "source": "tushare.daily_basic",
        "trade_date": record["prior_trade_date"],
        "float_share": ref,
        "ts_code": record["code"],
        "precision": precision,
        "cache_sha256": share_cache_sha,
    } if ref is not None else None)
    record["d"] = rows


def _bounded_ordered_map(executor, function, values, window):
    from collections import deque
    iterator = iter(values)
    pending = deque()
    for _ in range(window):
        try:
            pending.append(executor.submit(function, next(iterator)))
        except StopIteration:
            break
    while pending:
        future = pending.popleft()
        yield future.result()
        try:
            pending.append(executor.submit(function, next(iterator)))
        except StopIteration:
            pass


def _read_records(path):
    with path.open("r", encoding="utf-8") as source:
        for line_number, line in enumerate(source, 1):
            if not line.strip():
                continue
            wrapped = json.loads(line, parse_float=Decimal, object_pairs_hook=_unique_object)
            if len(wrapped) != 1:
                raise ValueError(f"Expected one security per JSONL line at {path}:{line_number}")
            stock_code, record = next(iter(wrapped.items()))
            record["stock_code"] = stock_code
            record.setdefault("code", stock_code)
            record.setdefault("name", record.get("i", {}).get("name", ""))
            record["legacy_bars"] = record.get("d", [])
            if not isinstance(record["legacy_bars"], list):
                raise ValueError("Minute field is not a list for " + str(record["code"]))
            yield record


def rebuild_legacy_range(job, settings, selected_dates=None):
    start_date = settings["legacy_start_date"]
    end_date = settings["legacy_end_date"]
    anchor_date = settings["legacy_qfq_anchor_date"]
    targets = sorted((p for p in Path(settings["target_dir"]).glob("hs_quant_base_????????.json")
                      if start_date <= p.stem[-8:] <= end_date and not status(p)),
                     key=lambda p: p.name)
    if selected_dates:
        requested = set(selected_dates)
        targets = [p for p in targets if p.stem[-8:] in requested]
        if requested - {p.stem[-8:] for p in targets}:
            raise FileNotFoundError("Selected dates are missing or already current")
    if not targets:
        raise ValueError("No old-format dates selected for TDX rebuild")
    for path in targets:
        modified = time.strftime("%Y%m%d", time.localtime(path.stat().st_mtime))
        if modified != anchor_date:
            raise ValueError(f"{path.name} was last written {modified}, expected legacy QFQ anchor {anchor_date}")

    script = Path(settings["hermes_tdx_script"])
    tdx_src = Path(settings["tdx_src"])
    module, source = _load_tdx(script, tdx_src)
    Adjust, Market, MacClient, Category, Period = source
    sys.path.insert(0, str(tdx_src.resolve()))
    from easy_tdx.config import get_mac_hosts, get_port

    host, port = module._connect_clients(
        argparse.Namespace(host=None, port=None), MacClient)
    job.tdx_host = host
    job.tdx_hosts = list(dict.fromkeys([host] + get_mac_hosts()))
    job.tdx_port = port if port is not None else get_port()
    with MacClient(host=host, port=port, timeout=20, heartbeat_interval=0) as probe:
        calendar = module._calendar(probe, Market, Period, True)
    date_positions = {date: index for index, date in enumerate(calendar)}
    for path in targets:
        if path.stem[-8:] not in date_positions:
            raise ValueError("Selected date is absent from the online TDX calendar: " + path.name)

    sector_reference = _load_sectors(Path(settings["sector_reference_file"]))
    precision = int(job.c["output_precision"].get("percent", 4))
    factor_cache = {}
    target_dates = {path.stem[-8:] for path in targets}
    outputs = []
    started = time.monotonic()

    def factor_info(code):
        if code not in factor_cache:
            try:
                series = job.factor_series(code)
            except FileNotFoundError:
                factor_cache[code] = None
                return None
            first_date = min(series)
            if anchor_date not in series or first_date >= anchor_date:
                factor_cache[code] = None
                return None
            selected = {day: series[day] for day in target_dates if day in series}
            selected[anchor_date] = series[anchor_date]
            selected[first_date] = series[first_date]
            factor_cache[code] = {
                "first_date": first_date,
                "first_factor": series[first_date],
                "anchor_factor": series[anchor_date],
                "by_date": selected,
            }
        return factor_cache[code]

    for path in targets:
        if time.monotonic() - started > settings["max_runtime_seconds"]:
            raise TimeoutError("Configured inference-history runtime limit reached")
        date = path.stem[-8:]
        prior_date = calendar[date_positions[date] - 1] if date_positions[date] else None
        if prior_date is None:
            raise ValueError("No preceding trading date for " + date)
        shares, share_cache_sha = _daily_basic_share_map(job, prior_date)
        original = path.stat()
        temp = None
        clients, clients_lock = [], threading.Lock()
        worker_local = threading.local()
        count = minutes = fallbacks = 0
        input_codes = set()

        def prepare(record):
            stock_code = record["stock_code"]
            if stock_code in input_codes:
                raise ValueError("Duplicate security in " + path.name + ": " + stock_code)
            input_codes.add(stock_code)
            has_legacy_activity = any(
                Decimal(str(bar[5])) or Decimal(str(bar[6])) for bar in record["legacy_bars"])
            factors = factor_info(record["code"])
            if factors is None and has_legacy_activity:
                raise ValueError("Adjustment history does not cover the QFQ anchor for traded security " + record["code"])
            info, _ = _metadata(record, factors["by_date"] if factors else None, date,
                                anchor_date, sector_reference)
            record["i"] = info
            record["i"]["minute_price_source"] = "tdx_mac_raw"
            record["prior_trade_date"] = prior_date
            return record

        def process(record):
            _tdx_bars(module, source, job, record, date, calendar, shares,
                      share_cache_sha, precision, clients, clients_lock, worker_local,
                      factor_cache, anchor_date)
            return record

        def prepared_records():
            for record in _read_records(path):
                yield prepare(record)

        try:
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=path.name + ".",
                                             suffix=".inference.tmp", delete=False) as output:
                temp = Path(output.name)
                digest = hashlib.sha256()
                with concurrent.futures.ThreadPoolExecutor(
                        max_workers=settings["tdx_workers"]) as executor:
                    for record in _bounded_ordered_map(executor, process, prepared_records(),
                                                       settings["tdx_workers"] * 2):
                        item = {key: record[key] for key in ("i", "d", "code", "name")}
                        line = (json_text({record["stock_code"]: item}) + "\n").encode("utf-8")
                        output.write(line)
                        digest.update(line)
                        count += 1
                        minutes += len(record["d"])
                        fallbacks += record["i"].get("minute_source") == "legacy_qfq_factor_rebase"
                        if count % 500 == 0:
                            print(f"{date}: rebuilt {count} securities", flush=True)
                output.flush()
                os.fsync(output.fileno())
            if count != len(input_codes):
                raise ValueError("Output security count mismatch for " + date)
            readback = hashlib.sha256()
            read_count = 0
            with temp.open("rb") as staged:
                for line in staged:
                    item = json.loads(line, parse_float=Decimal, object_pairs_hook=_unique_object)
                    if len(item) != 1:
                        raise ValueError("Staged JSONL record is not one security")
                    read_count += 1
                    readback.update(line)
            if read_count != count or readback.digest() != digest.digest():
                raise ValueError("Staged JSONL readback failed for " + date)
            current = path.stat()
            if (current.st_size, current.st_mtime_ns) != (original.st_size, original.st_mtime_ns):
                raise ValueError("Target changed during TDX rebuild: " + path.name)
            os.replace(temp, path)
            manifest = {
                "date": date, "status": "published", "securities": count, "minutes": minutes,
                "legacy_qfq_anchor_date": anchor_date, "minute_source": "easy_tdx.TDX_MAC",
                "tdx_host": host, "tdx_hosts": list(job.tdx_hosts),
                "prior_turnover_date": prior_date,
                "daily_basic_cache_sha256": share_cache_sha, "fallback_codes": fallbacks,
                "output_sha256": digest.hexdigest(),
            }
            reports = Path(job.paths["report_dir"]) / "inference_history"
            save(reports / (date + ".json"), manifest)
            outputs.append(manifest)
            print(f"{date}: published securities={count} minutes={minutes} "
                  f"fallbacks={fallbacks} sha256={digest.hexdigest()}", flush=True)
        except Exception:
            if temp is not None:
                temp.unlink(missing_ok=True)
            raise
        finally:
            for client in clients:
                try:
                    client.close()
                except Exception:
                    pass
    return outputs


def _publish_date(path, records, expected_count):
    temp = None
    digest = hashlib.sha256()
    count = 0
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=path.name + ".",
                                         suffix=".inference.tmp", delete=False) as output:
            temp = Path(output.name)
            for code in sorted(records):
                record = records[code]
                item = {key: record[key] for key in ("i", "d", "code", "name")}
                line = (json_text({record["stock_code"]: item}) + "\n").encode("utf-8")
                output.write(line)
                digest.update(line)
                count += 1
            output.flush()
            os.fsync(output.fileno())
        if count != expected_count:
            raise ValueError("Output security count changed during rebase")
        readback = hashlib.sha256()
        read_count = 0
        with temp.open("rb") as source:
            for line in source:
                row = json.loads(line, parse_float=Decimal, object_pairs_hook=_unique_object)
                if len(row) != 1:
                    raise ValueError("Output JSONL line has multiple securities")
                read_count += 1
                readback.update(line)
        if read_count != count or readback.digest() != digest.digest():
            raise ValueError("Output JSONL readback failed")
        os.replace(temp, path)
        return count, digest.hexdigest()
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def record_parts(line):
    identity = IDENTITY.match(line)
    if identity is None:
        raise ValueError("Unexpected stock JSONL layout")
    metadata, split, remainder = line[identity.end():].partition(b',"d":[')
    bars, end, tail = remainder.rpartition(b'],"code":')
    if not split or not end or not tail.rstrip().endswith(b"}}"):
        raise ValueError("Unexpected minute JSONL layout")
    return identity[1].decode("ascii"), metadata, b"[" + bars + b"]", tail.rstrip()[:-2]


def status(file):
    with file.open("rb") as source:
        _, metadata, _, _ = record_parts(source.readline())
    return json.loads(metadata).get("adjustment_basis") == BASIS


def metadata_for(info, name, historical):
    daily = info["post_close"] if historical else info
    metadata = {"name": info.get("name") or name, "industry_name": info.get("industry_name")}
    for key in POST_CLOSE:
        value = daily.get(key)
        if not historical and value is not None and key in ("total_mv", "circ_mv"):
            value = (Decimal(value) / 100_000_000).quantize(Decimal("0.0001"))
        metadata[key] = value
    metadata.update(schema_version=2, metadata_source=daily.get("metadata_source"),
                    sector_list=info.get("sector_list") or [],
                    sector_list_source=info.get("sector_list_source"),
                    sector_list_as_of_date=info.get("sector_list_as_of_date"))
    if not historical:
        metadata["turnover_pct"] = None
    metadata.update({key: info[key] if historical else None for key in ADJUSTMENT})
    if historical and (metadata["adjustment_basis"] != BASIS
                       or metadata["adjustment_basis_uses_future_actions"] is not False
                       or metadata["front_adjusted"] is not False):
        raise ValueError("Historical prices do not have an accepted PIT basis")
    if not historical and metadata["industry_name"] and not metadata["sector_list"]:
        metadata["sector_list"] = [metadata["industry_name"]]
        metadata["sector_list_source"] = "legacy_industry_fallback"
    return metadata


def convert(target, historical, expected, deadline, publish):
    original = target.stat()
    remaining = {}
    with target.open("rb") as old:
        for line in old:
            code, metadata, bars, tail = record_parts(line)
            if code in remaining:
                raise ValueError(f"Duplicate legacy code {code}")
            remaining[code] = (metadata, bars, tail)

    temp = None
    historical_count = 0
    historical_codes = set()
    digest = hashlib.sha256()
    output_digest = hashlib.sha256()
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent, prefix=target.name + ".",
                                         suffix=".inference.tmp", delete=False) as output:
            temp = Path(output.name)

            def emit(code, info, bars, tail, from_history):
                name = json.loads(b"[" + tail.split(b',"name":', 1)[1] + b"]")[0]
                meta = json_text(metadata_for(info, name, from_history)).encode("utf-8")
                row = (b'{"' + code.encode("ascii") + b'":{"i":' + meta
                       + b',"d":' + bars + b',"code":' + tail + b"}}\n")
                output.write(row)
                output_digest.update(row)

            with historical.open("rb") as source:
                for line in source:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("Inference-history runtime limit reached")
                    digest.update(line)
                    code, metadata, bars, tail = record_parts(line)
                    if code in historical_codes:
                        raise ValueError(f"Duplicate historical code {code}")
                    historical_codes.add(code)
                    emit(code, json.loads(metadata, parse_float=Decimal), bars, tail, True)
                    remaining.pop(code, None)
                    historical_count += 1
            if digest.hexdigest() != expected["sha256"] or historical_count != expected["security_days"]:
                raise ValueError("Historical file differs from the accepted manifest")
            for code, (metadata, bars, tail) in remaining.items():
                if any(row[5] or row[6] for row in json.loads(bars, parse_float=Decimal)):
                    raise ValueError(f"Historical input lacks traded legacy stock {code}")
                emit(code, json.loads(metadata, parse_float=Decimal), b"[]", tail, False)
            output.flush()
            if publish:
                os.fsync(output.fileno())
        readback = hashlib.sha256()
        with temp.open("rb") as staged:
            for chunk in iter(lambda: staged.read(1024 * 1024), b""):
                readback.update(chunk)
        if readback.digest() != output_digest.digest():
            raise ValueError("Output readback failed")
        if publish:
            current = target.stat()
            if (current.st_size, current.st_mtime_ns) != (original.st_size, original.st_mtime_ns):
                raise ValueError("Legacy target changed during conversion")
            os.replace(temp, target)
        return historical_count, len(remaining)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path,
                        default=Path(__file__).resolve().parents[4] / "config/quant_etl.toml")
    parser.add_argument("--date", action="append", help="Trading date YYYYMMDD")
    parser.add_argument("--apply", action="store_true", help="Atomically replace validated files")
    parser.add_argument("--tdx-rebuild", action="store_true",
                        help="Rebuild the configured legacy QFQ date range with Hermes TDX")
    args = parser.parse_args(argv)
    with args.config.open("rb") as config:
        settings = tomllib.load(config)["tasks"]["inference_history"]
    if args.tdx_rebuild:
        job = Job(args.config)
        job.c["execution"]["max_runtime_seconds"] = settings["max_runtime_seconds"]
        job.c["features"]["tushare_requests_per_minute"] = min(
            job.c["features"].get("tushare_requests_per_minute", 200), 200)
        job.tdx_host = None
        job.tdx_port = None
        outputs = rebuild_legacy_range(job, settings, args.date)
        print(json.dumps({"published_dates": len(outputs),
                          "securities": sum(item["securities"] for item in outputs),
                          "minutes": sum(item["minutes"] for item in outputs),
                          "fallbacks": sum(item["fallback_codes"] for item in outputs)}),
              flush=True)
        return 0
    target_dir = Path(settings["target_dir"])
    source_dir = Path(settings["pit_dir"])
    report_dir = Path(settings["pit_report_dir"])
    deadline = time.monotonic() + settings["max_runtime_seconds"]
    dates = set(args.date or ())
    if any(not re.fullmatch(r"\d{8}", date) for date in dates):
        parser.error("--date requires YYYYMMDD")
    files = sorted(target_dir.glob("hs_quant_base_????????.json"), reverse=True)
    if dates - {target.stem[-8:] for target in files}:
        parser.error("Selected target file is missing")
    manifests = {}
    counts = dict(converted=0, current=0, missing_source=0, failed=0)
    for target in files:
        date = target.stem[-8:]
        if dates and date not in dates:
            continue
        if time.monotonic() >= deadline:
            raise TimeoutError("Inference-history runtime limit reached")
        year = date[:4]
        historical = source_dir / year / target.name
        try:
            if status(target):
                counts["current"] += 1
                continue
            if not historical.is_file():
                counts["missing_source"] += 1
                continue
            if year not in manifests:
                acceptance = json.loads((report_dir / year / "acceptance.json").read_text(encoding="utf-8"))
                if acceptance["status"] != "full_year_source_pass" or not acceptance["output_readback_hashes_pass"]:
                    raise ValueError("Historical year lacks completed acceptance")
                manifests[year] = json.loads((report_dir / year / "manifest.json").read_text(encoding="utf-8"))["outputs"]
            stocks, placeholders = convert(target, historical, manifests[year][target.name],
                                           deadline, args.apply)
            counts["converted"] += 1
            print(f"{date} {'published' if args.apply else 'validated'} stocks={stocks} placeholders={placeholders}", flush=True)
        except (OSError, ValueError, KeyError) as error:
            counts["failed"] += 1
            print(f"{date} failed: {error}", flush=True)
    print(json.dumps(counts), flush=True)
    return int(bool(counts["failed"] or counts["missing_source"]))
