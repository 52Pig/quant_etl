import argparse
import json
from pathlib import Path
from typing import List, Optional

from .adjustment_factors import build, load_config, validate


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(prog="quant-etl")
    commands = root.add_subparsers(dest="command", required=True)
    build_command = commands.add_parser("build-adjustment-factors")
    default_config = Path(__file__).resolve().parents[2] / "config" / "quant_etl.json"
    build_command.add_argument("--config", type=Path, default=default_config)
    validate_command = commands.add_parser("validate-adjustment-factors")
    validate_command.add_argument("--output", type=Path, required=True)
    validate_command.add_argument("--expected-end", default="")
    return root


def main(argv: Optional[List[str]] = None) -> int:
    args = parser().parse_args(argv)
    if args.command == "build-adjustment-factors":
        result = build(load_config(args.config))
        result = {
            "pipeline": result["pipeline"],
            "output_dir": result["config"]["output_dir"],
            "statistics": result["statistics"],
            "validation": result["validation"],
            "manifest": str(Path(result["config"]["output_dir"]) / "manifest.json"),
        }
    else:
        result = validate(args.output, args.expected_end)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0
