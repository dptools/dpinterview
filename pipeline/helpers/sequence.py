"""
Runs pipeline scripts one after another, each as its own process.

A fresh process per script matches how they run under cron, and avoids stacking the
module-level logging setup and sys.path bootstrap every script does on import.
"""

import logging
import subprocess
import sys
from pathlib import Path
from typing import List, Optional, Tuple

logger = logging.getLogger(__name__)


def run_in_sequence(scripts: List[Path], config_file: Path) -> Optional[Tuple[Path, int]]:
    """
    Runs each script with `-c config_file`, stopping at the first that exits non-zero.

    Args:
        scripts (List[Path]): The scripts to run, in order.
        config_file (Path): The config file passed to every script.

    Returns:
        Optional[Tuple[Path, int]]: The failed script and its exit code, or None if all passed.

    Raises:
        FileNotFoundError: If any script is missing, before running any of them.
    """
    missing = [script for script in scripts if not script.exists()]
    if missing:
        raise FileNotFoundError(f"Scripts not found: {', '.join(map(str, missing))}")

    for script in scripts:
        logger.info(f"[bold cyan]Running {script.name}...", extra={"markup": True})
        result = subprocess.run(
            [sys.executable, str(script), "-c", str(config_file)], check=False
        )
        if result.returncode != 0:
            return script, result.returncode
        logger.info(f"[bold green]{script.name} completed.", extra={"markup": True})

    return None
