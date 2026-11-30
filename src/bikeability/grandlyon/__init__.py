"""Grand Lyon open data (WFS): cycle lanes.

Steps (see :mod:`bikeability.grandlyon.pipeline`):

1. download_layers   one dated GeoJSON per layer in Data/GrandLyon/<layer>/ (lanes)
2. stage_lanes       lanes in the infra_code vocabulary, built lanes only
3. match_lanes       Grand Lyon infra_code of every OSM street the lanes run along
4. quality_checks    Data/output/grandlyon/grandlyon_quality.json
"""
