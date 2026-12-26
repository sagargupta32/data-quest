"""
BLS "Productivity and Costs" downloader
==============================================

Download the whole BLS "pr" folder
(https://download.bls.gov/pub/time.series/pr/) into the landing volume,
byte for byte, without touching the contents.

The file list is discovered from the folder's index page at run time, so
nothing is hardcoded: if BLS adds, renames or revises files, a re-run just
picks up whatever is there.

Re-runs are safe. Before saving, a file is compared byte for byte with the
copy already in the volume: identical -> skipped, changed -> overwritten,
not there yet -> saved.

BLS blocks anonymous requests with a 403, and their data access policy
(https://www.bls.gov/bls/pss.htm) asks automated users to identify
themselves, which is why every request carries a User-Agent with a contact
email.
"""

import os
import re
import time

import requests

# loader_config.py sits next to this file on a normal run. As a job task
# the script runs without __file__ and its working directory is the
# deployed bundle's "files" root, so the loaders folder is src/loaders
# underneath it.
import sys

try:
    _loader_folder = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _loader_folder = os.path.join(os.getcwd(), "src", "loaders")

sys.path.insert(0, _loader_folder)

from loader_config import (
    BLS_DOWNLOAD_HOST,
    BLS_FOLDER_PATH,
    BLS_TARGET_DIR,
    BLS_USER_AGENT,
)

# every request to BLS carries our contact info (see the docstring above)
HTTP_HEADERS = {"User-Agent": BLS_USER_AGENT}

# their download service is free, so don't hammer it
SECONDS_BETWEEN_DOWNLOADS = 1


def list_folder_contents(folder_path: str) -> tuple[list[str], list[str]]:
    """
    Read one BLS folder index page and report what is inside it.

    The index pages are very simple HTML:

        <A HREF="/pub/time.series/pr/pr.series">pr.series</A>

    Pull out every href with a regex and split them into file links (no
    trailing "/") and folder links (trailing "/", which we recurse into).
    Links outside the folder we asked about, like "[To Parent Directory]",
    are ignored; we only look down the tree, never up out of it.

    Returns (file_links, folder_links) as absolute paths.
    """
    folder_url = BLS_DOWNLOAD_HOST + folder_path
    response = requests.get(folder_url, headers=HTTP_HEADERS, timeout=60)
    response.raise_for_status()  # stop loudly if the page could not be read

    # "find every href=\"...\" value in the page, whatever the case"
    hrefs = re.findall(r'href="([^"]+)"', response.text, flags=re.IGNORECASE)

    file_links, folder_links = [], []
    for href in hrefs:
        # the parent-directory link and other site links are not inside
        # the folder we asked about, so they land here and get skipped
        if not href.startswith(folder_path) or href == folder_path:
            continue
        if href.endswith("/"):
            folder_links.append(href)
        else:
            file_links.append(href)

    return file_links, folder_links


def download_file(file_link: str) -> bytes:
    """Download ONE file from BLS and return its raw bytes."""
    file_url = BLS_DOWNLOAD_HOST + file_link
    response = requests.get(file_url, headers=HTTP_HEADERS, timeout=120)
    response.raise_for_status()  # stop loudly if the download failed
    return response.content


def save_if_changed(file_bytes: bytes, local_path: str) -> str:
    """
    Save a downloaded file into the volume, but only if it's needed.

    Returns "new" (wasn't there before), "updated" (BLS changed it since
    the last run) or "skipped" (identical copy already there).
    """
    already_here = os.path.exists(local_path)
    if already_here:
        with open(local_path, "rb") as f:
            if f.read() == file_bytes:
                return "skipped"  # identical, leave it alone

    # make sure the destination folder exists (makedirs is a no-op if it's
    # already there), then write the bytes as-is
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    with open(local_path, "wb") as f:
        f.write(file_bytes)
    return "updated" if already_here else "new"


def ingest_folder(folder_path: str, local_dir: str) -> tuple[int, int, int]:
    """
    Download every file in one BLS folder, recursing into sub-folders.

    Returns (new, updated, skipped) counts.
    """
    new, updated, skipped = 0, 0, 0
    file_links, folder_links = list_folder_contents(folder_path)

    # the plain files in this folder first
    for file_link in file_links:
        file_name = file_link.rsplit("/", 1)[-1]  # keep just "pr.series"
        local_path = local_dir + file_name

        result = save_if_changed(download_file(file_link), local_path)
        if result == "new":
            new += 1
        elif result == "updated":
            updated += 1
        else:
            skipped += 1

        # pad the word to 7 chars so the report lines up
        print(f"  {result:>7} | {file_name}")

        time.sleep(SECONDS_BETWEEN_DOWNLOADS)  # lets be polite to the server

    # then sub-folders, the same way. pr/ is flat today, but if BLS ever
    # adds a sub-folder this needs no code change, just a re-run
    for folder_link in folder_links:
        sub_name = folder_link.rstrip("/").rsplit("/", 1)[-1]  # keep just "sub"
        print(f"  Entering sub-folder: {sub_name}/")
        n, u, s = ingest_folder(folder_link, local_dir + sub_name + "/")
        new += n
        updated += u
        skipped += s

    return new, updated, skipped


def main():
    """Ingest the whole folder and print a short report."""
    print(f"Ingesting BLS folder: {BLS_DOWNLOAD_HOST}{BLS_FOLDER_PATH}")
    print(f"Saving raw files to:  {BLS_TARGET_DIR}")
    print()

    new, updated, skipped = ingest_folder(BLS_FOLDER_PATH, BLS_TARGET_DIR)

    print()
    print("=" * 50)
    print(f"Done! {new + updated + skipped} file(s) processed:")
    print(f"  {new:>3} new      (downloaded for the first time)")
    print(f"  {updated:>3} updated  (BLS changed them since the last run)")
    print(f"  {skipped:>3} skipped  (identical to what we already had)")


# run the program when executed as a script (the job's python_file task);
# importing the module (tests, run_ingestion) does nothing by itself
if __name__ == "__main__":
    main()
