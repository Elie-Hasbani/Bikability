"""Cycling-infrastructure vocabulary (``infra_code``) shared by every data source.

Seven types, from the most to the least protective for cyclists, plus ``N/A`` when
the infrastructure cannot be determined. The same codes are meant to be used for
crashes (BAAC), OSM segments and the Grand Lyon cycle-lane inventory, so that crash
counts can be related to the length of each type of infrastructure (KPI 3).

This module also holds the OpenStreetMap rule (tags of a way -> infra_code).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class InfraType:
    code: str
    label_fr: str
    description: str
    is_separated: bool | None  # physically separated from motor traffic (None: unknown)
    # 0 (no protection) to 1 (fully separated). First proposal, used later for the
    # infrastructure component of the index (s_infra); to be validated by the team.
    protection_score: float | None
    osm_rule: str  # OSM tags giving this code (see infra_from_osm_tags)


INFRA_TYPES: dict[str, InfraType] = {
    t.code: t
    for t in (
        InfraType("TRACK", "Piste cyclable", "Cycle track physically separated from motor traffic", True, 1.0,
                  "highway=cycleway, or cycleway[:both|:left|:right]=track|separate|opposite_track"),
        InfraType("SHARED_PATH", "Voie verte / aire piétonne",
                  "Greenway, path or pedestrian area shared with pedestrians, no motor traffic", True, 0.85,
                  "highway=path|footway|bridleway|pedestrian without cycleway tag"),
        InfraType("LANE", "Bande cyclable", "Painted cycle lane on the carriageway", False, 0.55,
                  "cycleway[:both|:left|:right]=lane"),
        InfraType("BUS_LANE", "Couloir bus ouvert aux vélos", "Bus lane open to bicycles", False, 0.5,
                  "cycleway[:both|:left|:right]=share_busway|opposite_share_busway"),
        InfraType("CONTRAFLOW", "Double sens cyclable", "One-way street where bicycles ride both ways", False, 0.45,
                  "cycleway[:both|:left|:right]=opposite|opposite_lane, or oneway=yes and oneway:bicycle=no"),
        InfraType("CALM_STREET", "Zone apaisée (≤ 30 km/h)",
                  "Mixed traffic limited to 30 km/h or less (zone 30, zone de rencontre)", False, 0.4,
                  "highway=living_street, or maxspeed <= 30"),
        InfraType("MIXED_TRAFFIC", "Circulation générale", "Mixed traffic above 30 km/h, no cycling facility",
                  False, 0.0, "road (highway=primary...service) with maxspeed > 30 or unknown, no cycleway tag"),
    )
}
UNKNOWN = "N/A"
UNKNOWN_TYPE = InfraType(UNKNOWN, "Indéterminé", "Infrastructure could not be determined", None, None,
                         "no rule applies")

# --------------------------------------------------------------------------- OSM rule
ROAD_HIGHWAYS = frozenset({
    "trunk", "trunk_link", "primary", "primary_link", "secondary", "secondary_link", "tertiary",
    "tertiary_link", "unclassified", "residential", "service", "road", "busway",
})
SHARED_PATH_HIGHWAYS = frozenset({"path", "footway", "bridleway", "pedestrian"})
ONEWAY_VALUES = frozenset({"yes", "1", "-1", "true"})
_MAXSPEED_ZONES = {"fr:zone30": 30, "fr:zone20": 20, "fr:walk": 6, "walk": 6, "fr:urban": 50, "fr:rural": 80,
                   "fr:motorway": 130}
_LEADING_NUMBER = re.compile(r"^\s*(\d+)")


def parse_maxspeed(value: Any) -> int | None:
    """OSM maxspeed ("30", "FR:zone30", "50 mph", "30;50") -> km/h, None if unknown."""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip().lower()
    if text in _MAXSPEED_ZONES:
        return _MAXSPEED_ZONES[text]
    match = _LEADING_NUMBER.match(text)
    if not match:
        return None
    speed = int(match.group(1))
    return round(speed * 1.609) if "mph" in text else speed


def infra_from_osm_tags(tags: Mapping[str, Any]) -> tuple[str | None, str]:
    """infra_code of an OSM way from its tags, with the rule that fired.

    `tags` uses OSM keys: highway, cycleway, cycleway:both, cycleway:left,
    cycleway:right, oneway, oneway:bicycle, maxspeed.
    """
    highway = tags.get("highway")
    if not isinstance(highway, str):
        return None, "no OSM way"
    cycleway = {k: v for k in ("cycleway", "cycleway:both", "cycleway:left", "cycleway:right")
                if isinstance(v := tags.get(k), str)}
    values = set(cycleway.values())
    described = ";".join(f"{k}={v}" for k, v in cycleway.items())

    if highway == "cycleway":
        return "TRACK", "osm: highway=cycleway"
    if values & {"track", "separate", "opposite_track"}:
        return "TRACK", f"osm: {described}"
    if "lane" in values:
        return "LANE", f"osm: {described}"
    if values & {"share_busway", "opposite_share_busway"}:
        return "BUS_LANE", f"osm: {described}"
    if values & {"opposite", "opposite_lane"}:
        return "CONTRAFLOW", f"osm: {described}"
    if tags.get("oneway") in ONEWAY_VALUES and tags.get("oneway:bicycle") == "no":
        return "CONTRAFLOW", "osm: oneway=yes & oneway:bicycle=no"
    if highway in SHARED_PATH_HIGHWAYS:
        return "SHARED_PATH", f"osm: highway={highway}"
    speed = parse_maxspeed(tags.get("maxspeed"))
    if highway == "living_street" or (speed is not None and speed <= 30):
        return "CALM_STREET", f"osm: highway={highway}, maxspeed={tags.get('maxspeed')}"
    if highway in ROAD_HIGHWAYS:
        return "MIXED_TRAFFIC", f"osm: highway={highway}, maxspeed={tags.get('maxspeed')}"
    return None, f"osm: highway={highway} not classified"
