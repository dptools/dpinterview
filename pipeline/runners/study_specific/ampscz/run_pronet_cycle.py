#!/usr/bin/env python
"""
Runs one ProNET AMPSCZ cycle, from crawling raw files to importing transcripts.

Chains the scripts prod runs as separate cron entries (constants.PRONET_CYCLE_SCRIPTS),
stopping at the first failure. Meant for dev, where the TranscribeMe stand-in delivers a
transcript as soon as a file is pushed, so a single pass reaches the transcript import.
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
from pipeline.helpers import sequence, utils

MODULE_NAME = "run_pronet_cycle"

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
        description="Run one ProNET cycle: crawl, audio QC, TranscribeMe, transcript import.",
    )
    parser.add_argument(
        "-c", "--config", type=str, help="Path to the config file.", required=False
    )
    args = parser.parse_args()

    if args.config:
        config_file = Path(args.config).resolve()
    else:
        config_file = utils.get_config_file_path()

    console.rule(f"[bold red]{MODULE_NAME}")
    logger.info(f"Using config file: {config_file}")

    failure = sequence.run_in_sequence(
        scripts=constants.PRONET_CYCLE_SCRIPTS, config_file=config_file
    )
    if failure is not None:
        script_path, returncode = failure
        logger.error(
            f"[bold red]{script_path.name} failed (exit code {returncode}); stopping the cycle.",
            extra={"markup": True},
        )
        sys.exit(returncode)

    logger.info("[bold green]ProNET cycle completed.", extra={"markup": True})
