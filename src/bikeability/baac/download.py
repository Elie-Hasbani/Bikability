"""Download the BAAC csv files of every year BAAC_FIRST_YEAR-BAAC_LAST_YEAR into Data/BAAC.

Source: the data.gouv.fr dataset "Bases de données annuelles des accidents corporels de la
circulation routière" (ONISR), read through the data.gouv.fr API (BAAC_DATASET_URL).
For every year and table (caract, lieux, vehicules, usagers) the resource whose file name is
e.g. ``caract-2024.csv`` / ``carcteristiques-2021.csv`` is kept (the ``vehicules-immatricule``
files are not), the most recent one if there are several. Files keep their official name,
which is what :func:`bikeability.baac.ingest.find_raw_file` looks for.

Idempotent: a file already in Data/BAAC with the same SHA-1 (or the same size when the API
gives no checksum) is not downloaded again. A download is written to a temporary file and
renamed only when complete and verified. A year/table missing from the dataset is an error.
"""

from __future__ import annotations

import hashlib
import logging
import re
from pathlib import Path

import requests

from bikeability.baac.schema import TABLES
from bikeability.config import BAAC_DATASET_URL, Settings, baac_years
from bikeability.http import TIMEOUT_S, USER_AGENT, get_json
from bikeability.io_utils import atomic_path

log = logging.getLogger(__name__)

# Official file names of each table (the name changed over the years, 2021-2022 have a typo).
FILE_NAME = {
    "caract": re.compile(r"^(?:caract|caracteristiques|carcteristiques)[-_](\d{4})\.csv$"),
    "lieux": re.compile(r"^lieux[-_](\d{4})\.csv$"),
    "vehicules": re.compile(r"^vehicules[-_](\d{4})\.csv$"),
    "usagers": re.compile(r"^usagers[-_](\d{4})\.csv$"),
}


class MissingBaacResourceError(RuntimeError):
    """Raised when a year/table is not published in the data.gouv.fr dataset."""


def find_resources(dataset: dict, years: list[int]) -> tuple[dict, list[str]]:
    """{(table, year): resource} for the wanted years, and the list of missing ones."""
    found: dict[tuple[str, int], dict] = {}
    for resource in dataset.get("resources", []):
        name = Path(resource.get("url", "")).name.lower()
        for table, pattern in FILE_NAME.items():
            match = pattern.match(name)
            if not match or int(match.group(1)) not in years:
                continue
            key = (table, int(match.group(1)))
            if key not in found or resource.get("last_modified", "") > found[key].get("last_modified", ""):
                found[key] = resource
    missing = [f"{table} {year}" for year in years for table in TABLES if (table, year) not in found]
    return found, missing


def _sha1(path: Path) -> str:
    digest = hashlib.sha1()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _is_up_to_date(path: Path, resource: dict) -> bool:
    if not path.is_file():
        return False
    checksum = resource.get("checksum") or {}
    if checksum.get("type") == "sha1" and checksum.get("value"):
        return _sha1(path) == checksum["value"]
    size = resource.get("filesize")
    return size is not None and path.stat().st_size == int(size)


def download_file(url: str, target: Path, resource: dict) -> int:
    """Stream `url` to `target` (atomic), check size / checksum; returns the number of bytes."""
    with atomic_path(target) as tmp:
        with requests.get(url, stream=True, timeout=TIMEOUT_S, headers={"User-Agent": USER_AGENT}) as response:
            response.raise_for_status()
            with tmp.open("wb") as f:
                for chunk in response.iter_content(chunk_size=1 << 20):
                    f.write(chunk)
        if resource.get("filesize") is not None and tmp.stat().st_size != int(resource["filesize"]):
            raise IOError(f"{url}: {tmp.stat().st_size} bytes received, {resource['filesize']} expected")
        checksum = resource.get("checksum") or {}
        if checksum.get("type") == "sha1" and checksum.get("value") and _sha1(tmp) != checksum["value"]:
            raise IOError(f"{url}: SHA-1 mismatch")
        size = tmp.stat().st_size
    return size


def run(settings: Settings, years: list[int] | None = None) -> dict:
    """Download the missing or changed BAAC files of `years` (default: every year of the range)."""
    years = years or baac_years()
    dataset = get_json(BAAC_DATASET_URL)
    found, missing = find_resources(dataset, years)
    if missing:
        raise MissingBaacResourceError(
            f"not published in {BAAC_DATASET_URL}: {', '.join(missing)} - check BAAC_FIRST_YEAR / BAAC_LAST_YEAR")

    settings.baac_raw_dir.mkdir(parents=True, exist_ok=True)
    downloaded, up_to_date = [], []
    for (table, year), resource in sorted(found.items(), key=lambda item: (item[0][1], item[0][0])):
        target = settings.baac_raw_dir / Path(resource["url"]).name
        if _is_up_to_date(target, resource):
            up_to_date.append(target.name)
            continue
        size = download_file(resource["url"], target, resource)
        log.info("Downloaded %s (%s bytes)", target.name, size)
        downloaded.append(target.name)
    log.info("BAAC files: %s downloaded, %s already up to date", len(downloaded), len(up_to_date))
    return {"years": years, "downloaded": downloaded, "up_to_date": up_to_date, "folder": str(settings.baac_raw_dir)}
