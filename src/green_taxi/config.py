"""Settings shared by every stage of the pipeline.

Every value can be overridden with an environment variable, so the same code can
read another taxi type, other months or another mirror of the files without edits:

    GREEN_TAXI_MONTHS=2025-04,2025-05 uv run green-taxi
"""

import os
from pathlib import Path


def _months(value: str) -> tuple[str, ...]:
    """Parse "2025-01, 2025-02" into ("2025-01", "2025-02")."""
    return tuple(m.strip() for m in value.split(",") if m.strip())


# What to download.
BASE_URL = os.getenv("GREEN_TAXI_BASE_URL", "https://d37ci6vzurychx.cloudfront.net/trip-data")
FILE_TEMPLATE = os.getenv("GREEN_TAXI_FILE_TEMPLATE", "green_tripdata_{month}.parquet")
MONTHS = _months(os.getenv("GREEN_TAXI_MONTHS", "2025-01,2025-02,2025-03"))
DOWNLOAD_TIMEOUT_SECONDS = int(os.getenv("GREEN_TAXI_DOWNLOAD_TIMEOUT", "60"))

# Where things live. Paths are resolved from this file, so the pipeline
# works no matter which directory you run it from.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = Path(os.getenv("GREEN_TAXI_RAW_DIR", PROJECT_ROOT / "data" / "raw"))
PROCESSED_DIR = Path(os.getenv("GREEN_TAXI_PROCESSED_DIR", PROJECT_ROOT / "data" / "processed"))


def file_name(month: str) -> str:
    """File name for one month, e.g. green_tripdata_2025-01.parquet."""
    return FILE_TEMPLATE.format(month=month)


def file_url(month: str, base_url: str = BASE_URL) -> str:
    """Download link for one month (https only, so a typo cannot read local files)."""
    if not base_url.startswith(("https://", "http://")):
        raise ValueError(f"base_url must be http(s): {base_url!r}")
    return f"{base_url.rstrip('/')}/{file_name(month)}"
