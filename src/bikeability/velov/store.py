# Landing store of the Vélo'v polls: MongoDB, one document per poll holding the GBFS
# station_status payload as received (semi-structured, a nested array of stations):
#   {_id: "2026-11-30T15:25:41+00:00", polled_at: <date>, payload: {last_updated, ttl, data: {stations: [...]}}}
# The _id is the poll time, so writing the same poll twice keeps one document.

from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Iterator

from bikeability.config import Settings

log = logging.getLogger(__name__)

COLLECTION = "station_status"


def collection(settings: Settings):
    from pymongo import ASCENDING, MongoClient  # only needed when MongoDB is configured

    client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=10000, tz_aware=True)
    coll = client[settings.mongo_db][COLLECTION]
    coll.create_index([("polled_at", ASCENDING)])
    return coll


def save_poll(settings: Settings, polled_at: datetime, payload: dict) -> str:
    key = polled_at.isoformat(timespec="seconds")
    collection(settings).replace_one({"_id": key}, {"_id": key, "polled_at": polled_at, "payload": payload},
                                     upsert=True)
    return key


def iter_polls(settings: Settings, since: datetime | None = None) -> Iterator[dict]:
    """Poll documents in time order, only those after `since` when given."""
    query = {"polled_at": {"$gt": since}} if since is not None else {}
    yield from collection(settings).find(query).sort("polled_at", 1)


def import_jsonl(settings: Settings) -> dict:
    """One-off migration: the JSONL poll files of Data/Velov/status into MongoDB (upserts,
    so it can be re-run)."""
    files = sorted((settings.velov_raw_dir / "status").glob("*.jsonl"))
    polls = 0
    for path in files:
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                record = json.loads(line)
                save_poll(settings, datetime.fromisoformat(record["polled_at"]), record["payload"])
                polls += 1
    total = collection(settings).count_documents({})
    log.info("Imported %s polls from %s files, %s documents in MongoDB", polls, len(files), total)
    return {"files": len(files), "polls_imported": polls, "documents": total}
