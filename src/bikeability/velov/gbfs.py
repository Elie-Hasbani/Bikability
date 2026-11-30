from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from bikeability.config import VELOV_GBFS_URL, Settings
from bikeability.http import get_json
from bikeability.io_utils import atomic_path

log = logging.getLogger(__name__)


def feed_url(name: str) -> str:
    feeds = get_json(VELOV_GBFS_URL)["data"]
    feeds = next(iter(feeds.values()))["feeds"] if "feeds" not in feeds else feeds["feeds"]
    for feed in feeds:
        if feed["name"] == name:
            return feed["url"]
    raise KeyError(f"no {name} feed in {VELOV_GBFS_URL}")


def status_file(settings: Settings, day: str) -> Path:
    return settings.velov_raw_dir / "status" / f"{day}.jsonl"


def stations_file(settings: Settings, day: str) -> Path:
    return settings.velov_raw_dir / "stations" / f"stations_{day}.json"


def poll_status(settings: Settings) -> dict:
    payload = get_json(feed_url("station_status"))
    polled_at = datetime.now(timezone.utc).replace(microsecond=0)
    stations = len(payload.get("data", {}).get("stations", []))
    if settings.mongo_uri:  # landing store: one MongoDB document per poll
        from bikeability.velov import store

        key = store.save_poll(settings, polled_at, payload)
        log.info("Vélo'v poll: %s stations -> MongoDB %s.%s (%s)", stations, settings.mongo_db, store.COLLECTION, key)
        return {"stations": stations, "mongodb": f"{settings.mongo_db}.{store.COLLECTION}", "poll": key}
    path = status_file(settings, polled_at.date().isoformat())
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"polled_at": polled_at.isoformat(timespec="seconds"), "payload": payload},
                            ensure_ascii=False) + "\n")
    log.info("Vélo'v poll: %s stations -> %s", stations, path.name)
    return {"stations": stations, "file": path.name}


def download_stations(settings: Settings) -> dict:
    payload = get_json(feed_url("station_information"))
    path = stations_file(settings, datetime.now(timezone.utc).date().isoformat())
    with atomic_path(path) as tmp:
        tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return {"stations": len(payload.get("data", {}).get("stations", [])), "file": path.name}
