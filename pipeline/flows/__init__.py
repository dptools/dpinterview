"""
Pipeline flows: the ordered scripts one deployment runs per pass.

FLOWS is keyed by the deployment's `[general] study_root_name`. A study that runs the
same pipeline as another reuses that flow under its own key.
"""

from pathlib import Path
from typing import Dict, List

from pipeline.flows import ampscz

FLOWS: Dict[str, List[Path]] = {
    "ProNET": ampscz.PRONET,
    "PRESCIENT": ampscz.PRESCIENT,
}
