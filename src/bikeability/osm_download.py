"""Import the OpenStreetMap extract of Rhône-Alpes (Geofabrik) into Data/Map.

    PYTHONPATH=src python -m bikeability.osm_download            # latest extract into <repo>/Data/Map
    PYTHONPATH=src python -m bikeability.osm_download --data-dir /path/to/Data

Geofabrik's ``rhone-alpes-latest.osm.pbf`` redirects to the dated file of the day
(``rhone-alpes-YYMMDD.osm.pbf``): the dated name is kept, because the snapshot date of the
street layer is read from it (bikeability.osm_reference.snapshot_date). Geofabrik has no
combined Auvergne-Rhône-Alpes extract; Lyon is in the Rhône-Alpes one.

* Nothing is downloaded when that dated file is already in Data/Map with the MD5 published
  by Geofabrik (re-running is free).
* The download goes to a temporary file, is checked against the MD5, then renamed: an
  interrupted download never leaves a broken extract.
* Existing extracts are never modified nor deleted. The pipeline uses the most recent one.

The URL can be changed with the environment variable OSM_PBF_URL.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import sys
from pathlib import Path
from urllib.parse import urljoin

import requests

from bikeability.config import Settings
from bikeability.http import TIMEOUT_S, USER_AGENT
from bikeability.io_utils import atomic_path

log = logging.getLogger(__name__)

DEFAULT_URL = "https://download.geofabrik.de/europe/france/rhone-alpes/rhone-alpes-latest.osm.pbf"
HEADERS = {"User-Agent": USER_AGENT}
DATED_NAME = re.compile(r"^.+-\d{6}\.osm\.pbf$")  # e.g. rhone-alpes-261129.osm.pbf


def resolve_dated_url(url: str) -> str:
    """Follow the redirects of a ``-latest.osm.pbf`` URL up to the dated extract."""
    for _ in range(5):
        if DATED_NAME.match(Path(url).name):
            return url
        response = requests.head(url, allow_redirects=False, timeout=TIMEOUT_S, headers=HEADERS)
        if response.status_code not in (301, 302, 303, 307, 308):
            response.raise_for_status()
            break
        url = urljoin(url, response.headers["Location"])
    if not DATED_NAME.match(Path(url).name):
        raise ValueError(f"{url} does not lead to a dated extract (name-YYMMDD.osm.pbf)")
    return url


def published_md5(url: str) -> str | None:
    """MD5 that Geofabrik publishes next to the extract (``<file>.md5``), None if absent."""
    response = requests.get(url + ".md5", timeout=TIMEOUT_S, headers=HEADERS)
    if response.status_code != 200 or not response.text.strip():
        return None
    value = response.text.split()[0].lower()
    return value if re.fullmatch(r"[0-9a-f]{32}", value) else None


def file_md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 22), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download(url: str, target: Path, md5: str | None) -> int:
    """Stream `url` to `target` through a temporary file; returns the size in bytes."""
    with atomic_path(target) as tmp:
        with requests.get(url, stream=True, timeout=TIMEOUT_S, headers=HEADERS) as response:
            response.raise_for_status()
            with tmp.open("wb") as f:
                for chunk in response.iter_content(chunk_size=1 << 22):
                    f.write(chunk)
        if md5 is not None and file_md5(tmp) != md5:
            raise IOError(f"{target.name}: MD5 mismatch, the download is corrupted")
    return target.stat().st_size


def run(settings: Settings) -> dict:
    """Put the latest Rhône-Alpes extract in Data/Map if it is not there yet."""
    url = resolve_dated_url(os.environ.get("OSM_PBF_URL") or DEFAULT_URL)
    target = settings.map_dir / Path(url).name
    md5 = published_md5(url)

    if target.is_file() and (md5 is None or file_md5(target) == md5):
        log.info("%s is already in %s", target.name, settings.map_dir)
        return {"extract": target.name, "status": "up_to_date", "bytes": target.stat().st_size}

    log.info("Downloading %s (about 530 MB)", url)
    size = download(url, target, md5)
    log.info("Imported %s (%s bytes, MD5 %s)", target.name, size, "checked" if md5 else "not published")
    return {"extract": target.name, "status": "downloaded", "bytes": size, "md5_checked": md5 is not None}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Import the Geofabrik Rhône-Alpes .osm.pbf into Data/Map")
    parser.add_argument("--data-dir", help="data folder (default: env BIKEABILITY_DATA_DIR or <repo>/Data)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s - %(message)s")
    print(json.dumps(run(Settings.from_env(data_dir=args.data_dir)), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
