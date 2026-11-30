"""Project settings.

Every path and tunable value comes from environment variables (with defaults that
work on a laptop), and can be overridden per run (Airflow DAG params or CLI flags).
No path or credential is hard-coded anywhere else in the code base.

Environment variables
---------------------
BIKEABILITY_DATA_DIR  root of the data folder           (default: <repo>/Data)
BAAC_FIRST_YEAR       first BAAC vintage processed       (default: 2021)
BAAC_LAST_YEAR        last BAAC vintage processed        (default: 2025)
BAAC_YEAR             vintage of a single-year run       (default: BAAC_LAST_YEAR)
OSM_PBF_FILE          .osm.pbf file name inside Data/Map (default: most recent *.osm.pbf)
GRANDLYON_WFS_URL     Grand Lyon WFS endpoint (cycle lanes)
VELOV_GBFS_URL        Vélo'v GBFS feed (station_status.json / station_information.json live next to it)

Data folder layout
------------------
Data/BAAC/       raw BAAC csv files (caract-YYYY.csv, lieux-YYYY.csv, vehicules-YYYY.csv, usagers-YYYY.csv)
Data/Map/        regional OpenStreetMap extract (*.osm.pbf), never modified
Data/GrandLyon/  raw WFS downloads, one dated GeoJSON per layer and run
Data/Velov/      raw GBFS polls (status/YYYY-MM-DD.jsonl) and station snapshots
Data/staging/    intermediate files written by the pipelines (safe to delete)
Data/output/     final files (JSON, data-quality reports)
"""

from __future__ import annotations

import os
from dataclasses import dataclass, fields
from pathlib import Path
from typing import Any, Mapping

# Repository root: <repo>/src/bikeability/config.py -> parents[2] == <repo>
PROJECT_ROOT = Path(__file__).resolve().parents[2]

WGS84 = "EPSG:4326"  # lon/lat, as delivered by BAAC and OSM
LAMBERT93 = "EPSG:2154"  # metric CRS used for every distance computation (France)

# Rough extent of the Métropole de Lyon (min lon, min lat, max lon, max lat). It only
# limits what is read from the regional .osm.pbf; the exact polygon comes from OSM.
GRAND_LYON_BBOX = (4.65, 45.53, 5.12, 45.96)

# OSM boundary relation of the Métropole de Lyon ("Grand Lyon"): admin_level=6, ref:INSEE=69M.
GRAND_LYON_ADMIN_LEVEL = "6"
GRAND_LYON_INSEE_REF = "69M"
GRAND_LYON_NAME = "Métropole de Lyon"


GRANDLYON_LAYERS = {
    "lanes": "metropole-de-lyon:pvo_patrimoine_voirie.pvoamenagementcyclable",
}


def load_env_file(path: Path = PROJECT_ROOT / ".env") -> None:
    """Read KEY=VALUE lines of the project's .env file into os.environ.

    Variables already set in the environment win (Docker / Airflow set their own).
    Lets the command line use the same .env file as docker compose.
    """
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_env_file()


def _env(name: str, default: str) -> str:
    """Environment variable, or `default` when it is unset or empty."""
    value = os.environ.get(name, "").strip()
    return value or default


GRANDLYON_WFS_URL = _env("GRANDLYON_WFS_URL", "https://data.grandlyon.com/geoserver/metropole-de-lyon/ows")
VELOV_GBFS_URL = _env("VELOV_GBFS_URL",
                      "https://download.data.grandlyon.com/files/rdata/jcd_jcdecaux.jcdvelov/gbfs.json")


def baac_years() -> list[int]:
    """BAAC vintages processed by the pipeline: BAAC_FIRST_YEAR to BAAC_LAST_YEAR (2021-2025)."""
    first, last = int(_env("BAAC_FIRST_YEAR", "2021")), int(_env("BAAC_LAST_YEAR", "2025"))
    if first > last:
        raise ValueError(f"BAAC_FIRST_YEAR ({first}) is after BAAC_LAST_YEAR ({last})")
    return list(range(first, last + 1))


def _as_bool(value: Any) -> bool:
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y", "on"}
    return bool(value)


@dataclass(frozen=True)
class Settings:
    """Configuration of one pipeline run (immutable)."""

    data_dir: Path
    year: int
    osm_pbf_file: str = ""  # file name in Data/Map (or absolute path); "" = most recent *.osm.pbf
    intersection_radius_m: float = 15.0  # circle drawn around crashes located at an intersection
    max_snap_distance_m: float = 50.0  # beyond this distance a crash is left unmatched
    name_search_radius_m: float = 500.0  # unnamed segment: search the OSM street named like the address
    name_match_threshold: float = 80.0  # minimum street-name similarity (0-100) to accept a name match
    min_match_rate: float = 0.90  # data-quality gate: share of crashes matched to an OSM way
    use_osm_infra_fallback: bool = True  # infra_code from OSM tags when BAAC fields are not conclusive
    force_osm_rebuild: bool = False  # rebuild the OSM reference layers even if the cache is valid

    # ------------------------------------------------------------------ factories
    @classmethod
    def from_env(cls, **overrides: Any) -> Settings:
        """Settings from environment variables, then `overrides` (None values are ignored)."""
        values: dict[str, Any] = {
            "data_dir": _env("BIKEABILITY_DATA_DIR", str(PROJECT_ROOT / "Data")),
            "year": _env("BAAC_YEAR", str(baac_years()[-1])),
            "osm_pbf_file": _env("OSM_PBF_FILE", ""),
        }
        values.update({key: value for key, value in overrides.items() if value is not None})
        return cls._coerce(values)

    @classmethod
    def from_params(cls, params: Mapping[str, Any] | None) -> Settings:
        """Settings for an Airflow run: environment variables overridden by DAG params."""
        known = {f.name for f in fields(cls)}
        overrides = {key: value for key, value in (params or {}).items() if key in known}
        # An empty string in the trigger form means "use the default".
        overrides = {key: value for key, value in overrides.items() if value != ""}
        return cls.from_env(**overrides)

    @classmethod
    def _coerce(cls, values: dict[str, Any]) -> Settings:
        """Cast raw values (often strings coming from env vars or Airflow params)."""
        return cls(
            data_dir=Path(values["data_dir"]).expanduser().resolve(),
            year=int(values["year"]),
            osm_pbf_file=str(values.get("osm_pbf_file", "") or ""),
            intersection_radius_m=float(values.get("intersection_radius_m", 15.0)),
            max_snap_distance_m=float(values.get("max_snap_distance_m", 50.0)),
            name_search_radius_m=float(values.get("name_search_radius_m", 500.0)),
            name_match_threshold=float(values.get("name_match_threshold", 80.0)),
            min_match_rate=float(values.get("min_match_rate", 0.90)),
            use_osm_infra_fallback=_as_bool(values.get("use_osm_infra_fallback", True)),
            force_osm_rebuild=_as_bool(values.get("force_osm_rebuild", False)),
        )

    # ------------------------------------------------------------------ folders
    @property
    def baac_raw_dir(self) -> Path:
        return self.data_dir / "BAAC"

    @property
    def map_dir(self) -> Path:
        return self.data_dir / "Map"

    @property
    def staging_dir(self) -> Path:
        return self.data_dir / "staging"

    @property
    def output_dir(self) -> Path:
        return self.data_dir / "output"

    @property
    def baac_staging_dir(self) -> Path:
        """Intermediate BAAC files of this run, one folder per vintage (overwritten on re-runs)."""
        return self.staging_dir / "baac" / str(self.year)

    @property
    def baac_output_dir(self) -> Path:
        return self.output_dir / "baac"

    @property
    def grandlyon_raw_dir(self) -> Path:
        return self.data_dir / "GrandLyon"

    @property
    def velov_raw_dir(self) -> Path:
        return self.data_dir / "Velov"

    def source_staging_dir(self, source: str) -> Path:
        return self.staging_dir / source

    def source_output_dir(self, source: str) -> Path:
        return self.output_dir / source

    # ------------------------------------------------------------------ OSM extract
    @property
    def osm_pbf(self) -> Path:
        """The regional OpenStreetMap extract used as street reference."""
        if self.osm_pbf_file:
            path = Path(self.osm_pbf_file)
            path = path if path.is_absolute() else self.map_dir / path
            if not path.is_file():
                raise FileNotFoundError(f"OSM extract not found: {path}")
            return path
        candidates = sorted(self.map_dir.glob("*.osm.pbf"), key=lambda p: p.stat().st_mtime)
        if not candidates:
            raise FileNotFoundError(f"No *.osm.pbf file in {self.map_dir}")
        return candidates[-1]

    @property
    def osm_reference_dir(self) -> Path:
        """Cache of the layers derived from the .osm.pbf (one folder per extract)."""
        return self.staging_dir / "osm" / self.osm_pbf.name.removesuffix(".osm.pbf")
