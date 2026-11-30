"""Locations of the files written by the BAAC pipeline (one place to change them).

Staging files live in Data/staging/baac/<year>/ and are overwritten by every run of
the same year, so re-running the pipeline never duplicates data.
"""

from __future__ import annotations

from pathlib import Path

from bikeability.config import Settings


def raw_table(settings: Settings, table: str) -> Path:
    """Step 1 output: one typed copy of each BAAC csv (whole of France)."""
    return settings.baac_staging_dir / f"01_{table}.parquet"


def caract_grand_lyon(settings: Settings) -> Path:
    return settings.baac_staging_dir / "02_caract_grand_lyon.parquet"


def rejects(settings: Settings) -> Path:
    return settings.baac_staging_dir / "02_rejects.parquet"


def bike_crashes(settings: Settings) -> Path:
    return settings.baac_staging_dir / "03_bike_crashes.parquet"


def cyclists(settings: Settings) -> Path:
    return settings.baac_staging_dir / "04_cyclists.parquet"


def cyclists_matched(settings: Settings) -> Path:
    return settings.baac_staging_dir / "05_cyclists_matched.parquet"


def cyclists_infra(settings: Settings) -> Path:
    return settings.baac_staging_dir / "06_cyclists_infra.parquet"


def output_json(settings: Settings) -> Path:
    """Final document: cyclist crashes grouped by OSM road name."""
    return settings.baac_output_dir / f"bike_crashes_grand_lyon_{settings.year}.json"


def quality_report(settings: Settings) -> Path:
    return settings.baac_output_dir / f"bike_crashes_grand_lyon_{settings.year}_quality.json"
