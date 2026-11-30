"""Vélo'v bike-share (GBFS): availability and estimated departures per station and day.

poll_status          every 15 min (DAG velov_poll): one line per poll in Data/Velov/status/YYYY-MM-DD.jsonl
download_stations    daily: Data/Velov/stations/stations_YYYY-MM-DD.json
station_days         per station and day: polls, average bikes and docks, departures, time empty / full
match_stations       Vélo'v stations within RADIUS_M of every OSM street
quality_checks       Data/output/velov/velov_quality.json
"""
