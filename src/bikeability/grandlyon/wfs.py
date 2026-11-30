"""Step 1 - download the Grand Lyon layers (WFS 2.0, GeoJSON, WGS84) into Data/GrandLyon."""

from __future__ import annotations

import json
import logging
from datetime import date

from bikeability.config import GRANDLYON_LAYERS, GRANDLYON_WFS_URL, Settings
from bikeability.grandlyon import files
from bikeability.http import get_json
from bikeability.io_utils import atomic_path

log = logging.getLogger(__name__)

PAGE_SIZE = 1000


def fetch_layer(type_name: str) -> dict:
    features, start, matched = [], 0, None
    while True:
        page = get_json(GRANDLYON_WFS_URL, params={
            "SERVICE": "WFS", "VERSION": "2.0.0", "REQUEST": "GetFeature", "typeNames": type_name,
            "outputFormat": "application/json", "SRSNAME": "EPSG:4326",
            "count": PAGE_SIZE, "startIndex": start, "sortBy": "gid"})
        batch = page.get("features", [])
        matched = page.get("numberMatched", matched)
        features += batch
        start += len(batch)
        if len(batch) < PAGE_SIZE or (isinstance(matched, int) and start >= matched):
            break
    if isinstance(matched, int) and len(features) != matched:
        raise RuntimeError(f"{type_name}: {len(features)} features downloaded, {matched} announced")
    return {"type": "FeatureCollection", "typeName": type_name, "numberMatched": matched, "features": features}


def download_layers(settings: Settings, layers: list[str] | None = None) -> dict:
    today = date.today()
    summary = {}
    for layer in layers or list(GRANDLYON_LAYERS):
        collection = fetch_layer(GRANDLYON_LAYERS[layer])
        path = files.raw_layer(settings, layer, today)
        with atomic_path(path) as tmp:
            tmp.write_text(json.dumps(collection, ensure_ascii=False), encoding="utf-8")
        summary[layer] = {"features": len(collection["features"]), "file": path.name}
        log.info("%s: %s features -> %s", layer, len(collection["features"]), path)
    return summary
