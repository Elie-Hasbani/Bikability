"""Bikeability index of Lyon: data pipelines (INSA Lyon, IF5OT7 Data Engineering).

Sub-packages
------------
bikeability.config         paths and tunables (environment variables, Airflow params)
bikeability.osm_reference  street reference layers read from the regional .osm.pbf
bikeability.street_names   normalisation / fuzzy comparison of French street names
bikeability.infrastructure cycling-infrastructure vocabulary (infra_code)
bikeability.baac           BAAC road-crash pipeline (cyclist crashes of the Grand Lyon)
bikeability.grandlyon      Grand Lyon cycle lanes
bikeability.velov          Vélo'v polls and per-station statistics
"""

__version__ = "0.1.0"
