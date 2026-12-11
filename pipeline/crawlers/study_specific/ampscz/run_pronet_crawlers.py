#!/usr/bin/env python
"""
Runs the ProNET AMPSCZ crawlers in sequence against a single config file.

Each crawler below currently runs as its own independent cron entry. This
just chains the same scripts, in their dependency order, stopping at the first
failure instead of letting downstream stages run against stale or incomplete data.
"""

import sys
from pathlib import Path

file = Path(__file__).resolve()
parent = file.parent
ROOT = None
for parent in file.parents:
    if parent.name == "dpinterview":
        ROOT = parent
sys.path.append(str(ROOT))

# remove current directory from path
try:
    sys.path.remove(str(parent))
except ValueError:
    pass

import argparse
import logging

from rich.logging import RichHandler

from pipeline import constants
from pipeline.helpers import db, sequence, utils

MODULE_NAME = "run_pronet_crawlers"

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)

console = utils.get_console()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        prog=MODULE_NAME,
        description="Run the ProNET AMPSCZ crawlers in sequence.",
    )
    parser.add_argument(
        "-c", "--config", type=str, help="Path to the config file.", required=False
    )

    args = parser.parse_args()

    if args.config:
        config_file = Path(args.config).resolve()
        if not config_file.exists():
            logger.error(f"Error: Config file '{config_file}' does not exist.")
            sys.exit(1)
    else:
        config_file = utils.get_config_file_path()

    console.rule(f"[bold red]{MODULE_NAME}")
    logger.info(f"Using config file: {config_file}")

    failure = sequence.run_in_sequence(
        scripts=constants.PRONET_CRAWLER_SCRIPTS, config_file=config_file
    )
    if failure is not None:
        script_path, returncode = failure
        logger.error(
            f"[bold red]{script_path.name} failed (exit code {returncode}); "
            f"stopping before running downstream crawlers.",
            extra={"markup": True},
        )
        db.record_failure(
            config_file=config_file,
            stage=MODULE_NAME,
            error_code="crawler_stage_failed",
            identifier=script_path.stem,
            error=f"{script_path.name} exited with code {returncode}",
            identifier_type="batch",
        )
        sys.exit(returncode)

    logger.info(
        "[bold green]All ProNET crawlers completed successfully.",
        extra={"markup": True},
    )
