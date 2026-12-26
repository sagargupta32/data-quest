"""
Call the free DataUSA API once for the total US population of every year
it knows about, and save the answer as one JSON file in the volume, named
after today's date: population_data_<date>.json.

One file per day is on purpose: bronze reads them all, and silver keeps the
newest value for each year. Re-running on the same day just overwrites
that day's file with a fresh copy.
"""

import datetime
import json

import requests

# loader_config.py sits next to this file on a normal run. As a job task
# the script runs without __file__ and its working directory is the
# deployed bundle's "files" root, so the loaders folder is src/loaders
# underneath it.
import os
import sys

try:
    _loader_folder = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _loader_folder = os.path.join(os.getcwd(), "src", "loaders")

sys.path.insert(0, _loader_folder)

from loader_config import DATAUSA_API_URL, POPULATION_TARGET_DIR


def fetch_population_records(url: str) -> list[dict]:
    """Call the DataUSA API once and return its list of year records."""
    response = requests.get(url, headers={"Accept": "application/json"}, timeout=60)
    response.raise_for_status()  # stop loudly if the call failed
    payload = response.json()
    # tesseract endpoints put the records under "data"
    records = payload.get("data", payload)
    if not isinstance(records, list):
        raise ValueError(f"Unexpected API response structure: {type(records)}")
    return records


def write_records_to_volume(records: list[dict], target_dir: str) -> str:
    """Write the records as one pretty-printed JSON file in the Volume."""
    today = datetime.date.today().isoformat()
    file_name = f"population_data_{today}.json"

    # one JSON document, not JSON lines
    json_content = json.dumps(records, indent=2)

    # write straight to the volume path: local filesystem access on this
    # compute is restricted to /Workspace, so no local temp file
    full_path = f"{target_dir}{file_name}"
    with open(full_path, "w", encoding="utf-8") as f:
        f.write(json_content)
    return full_path


def main():
    """Fetch today's snapshot and write it to the volume."""
    records = fetch_population_records(DATAUSA_API_URL)
    print(f"Fetched {len(records)} records")

    written_path = write_records_to_volume(records, POPULATION_TARGET_DIR)
    print(f"Wrote {len(records)} records to {written_path}")

    # a quick peek at what we got
    for record in records[:5]:
        print(json.dumps(record))


# run when executed as a script (the job's python_file task), not on import
if __name__ == "__main__":
    main()
