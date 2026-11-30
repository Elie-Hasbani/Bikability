"""Locations of the Grand Lyon files."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from bikeability.config import Settings


def raw_layer(settings: Settings, layer: str, day: date) -> Path:
    return settings.grandlyon_raw_dir / layer / f"{layer}_{day.isoformat()}.geojson"


def latest_raw_layer(settings: Settings, layer: str) -> Path:
    files = sorted((settings.grandlyon_raw_dir / layer).glob(f"{layer}_*.geojson"))
    if not files:
        raise FileNotFoundError(f"no {layer} download in {settings.grandlyon_raw_dir / layer} - run download_layers")
    return files[-1]


def staging(settings: Settings, name: str) -> Path:
    return settings.source_staging_dir("grandlyon") / f"{name}.parquet"


def quality_report(settings: Settings) -> Path:
    return settings.source_output_dir("grandlyon") / "grandlyon_quality.json"
