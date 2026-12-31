"""Shared entrypoint; business rules belong to independent task modules."""

import argparse
from importlib import import_module
from typing import List, Optional


TASKS = {
    "hithink-quarterly": (
        "modules.data_source.hithink_quarterly.pipeline",
        "Export Hithink quarterly financial statements and PIT metadata.",
    ),
    "ranker-dataset": ("modules.rank.ranker_inputs.dataset", "Build and audit ranker data samples."),
    "ranker-inputs": (
        "modules.rank.ranker_inputs.pipeline",
        "Audit one session of PIT and inference ranking inputs.",
    ),
    "inference-history": (
        "modules.data_source.inference_history.pipeline",
        "Align historical daily inference files with the current minute schema.",
    ),
    "minute-history": (
        "modules.data_source.minute_history.pipeline",
        "Inventory, enrich, convert and verify historical minute ZIP data.",
    ),
    "adjustment-factors": (
        "modules.data_source.adjustment_factor.pipeline",
        "Build and validate full-history adjustment-factor CSV files.",
    ),
    "word2vec-dataset": (
        "modules.recall.word2vec_dataset.pipeline",
        "Build daily SW2 stock sequences for Word2Vec training.",
    ),
}

# Keep the previously documented commands working while tasks get a namespace.
LEGACY_COMMANDS = {
    "build-adjustment-factors": ("adjustment-factors", "build"),
    "validate-adjustment-factors": ("adjustment-factors", "validate"),
}


def main(argv: Optional[List[str]] = None) -> int:
    import sys

    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments and arguments[0] in LEGACY_COMMANDS:
        task, action = LEGACY_COMMANDS[arguments[0]]
        arguments = [task, action] + arguments[1:]
    if arguments and arguments[0] in TASKS:
        module_name, _ = TASKS[arguments[0]]
        return import_module(module_name).main(arguments[1:])
    parser = argparse.ArgumentParser(
        prog="quant-etl",
        description="Run one independent data-processing task.",
        epilog="Use quant-etl TASK --help for that task's commands and options.",
    )
    tasks = parser.add_subparsers(dest="task", required=True)
    for name, (_, description) in TASKS.items():
        task_parser = tasks.add_parser(name, help=description, add_help=False)
        task_parser.add_argument("arguments", nargs=argparse.REMAINDER)
    parser.parse_args(arguments)
    return 0
