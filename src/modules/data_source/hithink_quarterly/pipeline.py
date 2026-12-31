"""Export Hithink quarterly statements and PIT metadata.

The exporter keeps Hithink data separate from the TDX FN1..FN658 contract.
It is resumable at batch level and never overwrites an existing successful batch.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import os
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen


try:
    import tomllib
except ImportError:
    import tomli as tomllib

BASE_URL = "https://fuyao.aicubes.cn"
SHANGHAI = timezone(timedelta(hours=8))
STATEMENTS = {
    "income": "/api/a-share/financials/income-statements-batch",
    "balance": "/api/a-share/financials/balance-sheets-batch",
    "cash_flow": "/api/a-share/financials/cash-flow-statements-batch",
}


def load_key(repo: Path | None, configured: str = "") -> str:
    value = os.environ.get("HITHINK_FINANCE_API_KEY", "").strip() or configured.strip()
    if value:
        return value.strip()
    if repo is None:
        raise RuntimeError("Missing Hithink API key")
    env_file = repo / ".env.local"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith(("HITHINK_FINANCE_API_KEY=", "API_KEY=", "FUYAO_TOKEN=")):
                return line.split("=", 1)[1].strip().strip("\"'")
    raise RuntimeError("Hithink API key not found in environment or .env.local")


def source_codes(dataset: Path) -> list[str]:
    codes: set[str] = set()
    for path in sorted((dataset / "source_data" / "tdx" / "financial_facts").glob("**/records.csv.gz")):
        with gzip.open(path, "rt", encoding="utf-8", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                code = (row.get("code") or "").strip()
                market = (row.get("market_from_code") or "").strip().upper()
                if len(code) == 6 and market in {"SH", "SZ", "BJ"}:
                    codes.add(f"{code}.{market}")
    return sorted(codes)


def windows() -> list[tuple[str, int, int]]:
    def ms(value: str) -> int:
        return int(datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)

    return [("2011_2020", ms("2011-01-01"), ms("2020-12-31")), ("2021_2025", ms("2021-01-01"), ms("2025-12-31"))]


def request_json(key: str, path: str, params: dict[str, str], retries: int = 3) -> dict:
    query = urlencode(params)
    req = Request(BASE_URL + path + "?" + query, headers={"X-api-key": key, "Accept": "application/json"})
    last: Exception | None = None
    for attempt in range(retries):
        try:
            with urlopen(req, timeout=45) as response:
                payload = response.read()
            return json.loads(payload.decode("utf-8"))
        except Exception as exc:
            last = exc
            if attempt + 1 < retries:
                time.sleep(2 ** attempt)
    raise RuntimeError(str(last))


def write_gz_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with gzip.open(temp, "wt", encoding="utf-8") as handle:
        json.dump(value, handle, ensure_ascii=False, separators=(",", ":"))
    temp.replace(path)


def write_gz_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    with gzip.open(temp, "wt", encoding="utf-8", newline="") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    temp.replace(path)


def pit_rows(record: dict) -> list[dict]:
    rows: list[dict] = []
    observed_at = record["requested_at"]
    for statement_type, response in record.get("statements", {}).items():
        groups = (response.get("data") or {}).get("item", []) or []
        items: list[dict] = []
        for group in groups:
            nested = group.get("item") if isinstance(group, dict) else None
            if isinstance(nested, list):
                items.extend(nested)
            elif isinstance(group, dict):
                items.append(group)
        for item in items:
            report_ms = item.get("report_date_ms")
            period_ms = item.get("period_end_ms")
            row = dict(item)
            row.update({
                "source": "hithink_finance",
                "statement_type": statement_type,
                "availability_date_ms": report_ms,
                "availability_date": datetime.fromtimestamp(report_ms / 1000, SHANGHAI).date().isoformat() if report_ms else None,
                "period_end_date": datetime.fromtimestamp(period_ms / 1000, SHANGHAI).date().isoformat() if period_ms else None,
                "point_in_time_eligible": bool(report_ms),
                "observed_at": observed_at,
            })
            rows.append(row)
    return rows


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="quant-etl hithink-quarterly", description=__doc__)
    default = Path(__file__).resolve().parents[4] / "config/quant_etl.toml"
    parser.add_argument("--config", type=Path)
    parser.add_argument("--dataset", type=Path)
    parser.add_argument("--repo", type=Path, help="Financial-API directory for .env.local fallback")
    parser.add_argument("--max-batches", type=int, default=0, help="Limit new batches (0 = all)")
    args = parser.parse_args(argv)
    if args.max_batches < 0:
        parser.error("--max-batches must be non-negative")
    config = {}
    if args.config or default.exists():
        with (args.config or default).open("rb") as handle:
            config = tomllib.load(handle)
    task = config.get("tasks", {}).get("hithink_quarterly", {})
    if not args.dataset and not task.get("dataset"):
        parser.error("Provide --dataset or configure tasks.hithink_quarterly.dataset")
    args.dataset = args.dataset or Path(task["dataset"])
    repo = args.repo or (Path(task["repo"]) if task.get("repo") else None)

    root = args.dataset / "source_data" / "hithink"
    reports_root = root / "financial_reports"
    indicators_root = root / "financial_indicators"
    pit_root = root / "financial_facts_pit"
    batch_dir = reports_root / "raw_batches"
    codes = source_codes(args.dataset)
    if not codes:
        parser.error("No SH/SZ/BJ codes found in TDX financial_facts")
    key = load_key(repo, config.get("hithink_finance_api_key", ""))
    indicators_root.mkdir(parents=True, exist_ok=True)
    manifest = {
        "schema_version": 1,
        "source": "hithink_finance",
        "dataset": str(root),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "statement_period": "quarterly",
        "coverage_requested": ["2011-01-01", "2025-12-31"],
        "code_count": len(codes),
        "statement_endpoints": list(STATEMENTS),
        "pit_policy": "eligible when report_date_ms is present; availability_date is report_date_ms",
        "batches": [],
    }
    completed = 0
    for window_name, start, end in windows():
        for batch_index in range(0, len(codes), 10):
            batch_codes = codes[batch_index:batch_index + 10]
            batch_id = f"{window_name}_{batch_index // 10:04d}"
            output = batch_dir / f"{batch_id}.json.gz"
            pit_output = pit_root / window_name / f"{batch_id}.jsonl.gz"
            if output.exists():
                with gzip.open(output, "rt", encoding="utf-8") as handle:
                    cached = json.load(handle)
                if cached.get("codes") != batch_codes or cached.get("batch_id") != batch_id:
                    raise ValueError(f"Cached batch differs from current input: {batch_id}")
                if not pit_output.exists():
                    write_gz_jsonl(pit_output, pit_rows(cached))
                continue
            if args.max_batches and completed >= args.max_batches:
                break
            if pit_output.exists():
                raise FileExistsError(pit_output)
            print(f"Fetching {batch_id}", flush=True)
            record = {"source": "hithink_finance", "batch_id": batch_id, "window": window_name, "codes": batch_codes, "statements": {}, "requested_at": datetime.now(timezone.utc).isoformat()}
            failed = None
            try:
                for name, endpoint in STATEMENTS.items():
                    params = {"thscodes": ",".join(batch_codes), "period": "quarterly", "start": str(start), "end": str(end)}
                    response = request_json(key, endpoint, params)
                    if response.get("code") != 0 or not isinstance(response.get("data"), dict):
                        raise ValueError(f"Invalid {name} response, code={response.get('code')}")
                    record["statements"][name] = response
                    time.sleep(0.15)
            except Exception as exc:
                failed = str(exc) or type(exc).__name__
            if failed:
                record["error"] = failed
                write_gz_json(batch_dir / f"{batch_id}.error.json.gz", record)
                print(f"{batch_id} failed: {failed}", flush=True)
                return 1
            rows = pit_rows(record)
            write_gz_json(output, record)
            write_gz_jsonl(pit_output, rows)
            completed += 1
            manifest["batches"].append({"batch_id": batch_id, "file": str(output.relative_to(root)), "sha256": hashlib.sha256(output.read_bytes()).hexdigest(), "codes": len(batch_codes)})
        if args.max_batches and completed >= args.max_batches:
            break

    manifest["completed_batches_this_run"] = completed
    all_batches = []
    for batch_file in sorted(batch_dir.glob("*.json.gz")):
        if batch_file.name.endswith(".error.json.gz"):
            continue
        all_batches.append({
            "batch_id": batch_file.stem,
            "file": str(batch_file.relative_to(root)),
            "sha256": hashlib.sha256(batch_file.read_bytes()).hexdigest(),
        })
    manifest["batches"] = all_batches
    manifest["total_successful_batches"] = len(all_batches)
    write_gz_json(root / "manifest.json.gz", manifest)
    (root / "README.md").write_text(
        "# Hithink quarterly data\n\n"
        "This tree is independent from TDX financial_facts. Raw Hithink quarterly statement responses are in `financial_reports/raw_batches`.\n"
        "PIT uses `report_date_ms` as `availability_date`; rows without it are not eligible.\n"
        "Financial indicators are kept separate because the Hithink indicator endpoint has a different schema.\n",
        encoding="utf-8",
    )
    print(json.dumps({"root": str(root), "codes": len(codes), "completed_batches": completed}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
