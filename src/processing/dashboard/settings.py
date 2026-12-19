"""Local working directory for data excluded from the repository."""

import os
from pathlib import Path

DATA_DIR = Path(os.environ.get("DASHBOARD_DATA_DIR", "data/dashboard")).resolve()
