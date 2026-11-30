"""BAAC pipeline: cyclist crashes of the Grand Lyon, matched to OpenStreetMap streets.

Steps (see :mod:`bikeability.baac.pipeline`):

1. ingest_csv          read the 4 yearly csv files, fix their quirks, store them typed
2. filter_grand_lyon   keep crashes whose lat/long fall inside the Métropole de Lyon
3. filter_bikes        keep crashes involving a bicycle or an e-bike (catv 01 / 80)
4. merge_tables        one row per cyclist: crash + place + bike + cyclist columns
5. match_osm_streets   attach every crash to an OSM street (nearest / 15 m circle + name)
6. assign_infra_code   infrastructure on which the crash happened (or N/A)
7. quality_checks      data-quality gates (uniqueness, integrity, ranges, match rate)
8. export_json         final JSON in Data/output/baac/ (crashes grouped by OSM road)
"""
