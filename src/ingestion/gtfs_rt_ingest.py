"""Download one GTFS-RT snapshot locally; the scheduled Lambda collector is separate.

Run from the repository root after setting GTFS_RT_API_KEY in the environment
or in the ignored .env file. This helper writes local files, never S3 objects.
"""

import os
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

API_URL = "https://api.opentransportdata.swiss/la/gtfs-rt"
REQUEST_TIMEOUT_SECONDS = 45


def fetch_gtfs_rt(save_dir="data/raw/gtfs_rt"):
    """Save a successful response; fail before writing if auth or HTTP fails."""
    # Resolve the token for each call, so an imported helper sees updated settings.
    api_key = os.environ.get("GTFS_RT_API_KEY")
    if not api_key:
        raise RuntimeError("Set the GTFS_RT_API_KEY environment variable first.")

    response = requests.get(
        API_URL,
        headers={"Authorization": f"Bearer {api_key}"},
        allow_redirects=True,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )
    response.raise_for_status()

    # Create the output only after HTTP validation; never save an error page as protobuf.
    destination = Path(save_dir)
    destination.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    filepath = destination / f"gtfs_rt_{timestamp}.pb"
    filepath.write_bytes(response.content)
    print(f"Saved {len(response.content)} bytes to {filepath}")
    return str(filepath)


if __name__ == "__main__":
    fetch_gtfs_rt()
