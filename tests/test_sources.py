import geopandas as gpd
import pandas as pd
import pytest
from shapely.geometry import LineString

from bikeability.config import LAMBERT93
from bikeability.grandlyon import lanes, matching, quality
from bikeability.velov import matching as velov_matching
from bikeability.velov import quality as velov_quality
from bikeability.velov import stats


def test_lane_types():
    assert lanes.infra_code("Piste Cyclable") == ("TRACK", "mapped")
    assert lanes.infra_code("Chaussée à voie centrale banalisée (CVCB)") == ("LANE", "mapped")
    assert lanes.infra_code("Couloir bus vélo non élargi ") == ("BUS_LANE", "mapped")
    assert lanes.infra_code("Vélorue") == ("CALM_STREET", "mapped")
    assert lanes.infra_code("Goulotte ou rampe") == (None, "ignored")
    assert lanes.infra_code("Trottinette") == (None, "unmapped")
    assert lanes.infra_code(None) == (None, "empty")


def test_lane_matching_needs_coverage_and_direction():
    streets = gpd.GeoDataFrame({"osm_way_id": [1, 2, 3]}, geometry=[
        LineString([(0, 0), (100, 0)]),     # lane runs along it
        LineString([(50, -50), (50, 50)]),  # crosses the lane
        LineString([(0, 30), (100, 30)]),   # parallel but 30 m away
    ], crs=LAMBERT93)
    lane = gpd.GeoDataFrame({"gid": [7], "infra_code": ["TRACK"], "infra_code2": [None], "calm_zone": [False]},
                            geometry=[LineString([(-10, 3), (110, 3)])], crs=LAMBERT93)
    out = matching.match(streets, lane)
    assert out["osm_way_id"].tolist() == [1]
    assert out.loc[0, "gl_infra_code"] == "TRACK"


def test_most_protective_lane_wins():
    street = gpd.GeoDataFrame({"osm_way_id": [1]}, geometry=[LineString([(0, 0), (100, 0)])], crs=LAMBERT93)
    two = gpd.GeoDataFrame({"gid": [1, 2], "infra_code": ["LANE", "TRACK"], "infra_code2": [None, None],
                            "calm_zone": [False, False]},
                           geometry=[LineString([(0, 2), (100, 2)]), LineString([(0, -2), (100, -2)])],
                           crs=LAMBERT93)
    assert matching.match(street, two).loc[0, "gl_infra_code"] == "TRACK"


def test_departures_from_bike_drops():
    t0 = pd.Timestamp("2026-11-15T08:00:00+00:00")
    polls = pd.DataFrame({
        "station_id": "1", "polled_at": [t0 + pd.Timedelta(minutes=15 * i) for i in range(5)],
        "bikes": [10, 7, 8, 5, 5], "docks": [0, 3, 2, 5, 5], "is_closed": False})
    day = stats.station_days(polls).iloc[0]
    assert day["n_polls"] == 5
    assert day["daily_departures"] == pytest.approx(6 * 86400 / 3600)  # 6 drops in one hour observed
    assert day["pct_time_full"] == 20.0


def test_closed_station_left_out():
    t0 = pd.Timestamp("2026-11-15T08:00:00+00:00")
    polls = pd.DataFrame({
        "station_id": ["1", "1", "2", "2"], "polled_at": [t0, t0 + pd.Timedelta(minutes=15)] * 2,
        "bikes": [4, 3, 0, 0], "docks": [6, 7, 0, 0], "is_closed": [False, False, True, True]})
    assert stats.station_days(polls)["station_id"].tolist() == ["1"]


def test_sources_end_to_end(settings):
    assert lanes.stage(settings)["built"] > 0
    assert matching.run(settings)["streets_with_lane"] > 0
    assert quality.run(settings)["failed_errors"] == []

    summary = stats.run(settings)
    assert summary["station_days"] > 0 and summary["days"][:2] == ["2026-11-14", "2026-11-15"]
    assert velov_matching.run(settings)["streets_near_a_station"] > 0
    assert velov_quality.run(settings)["failed_errors"] == []


def test_warehouse_end_to_end(settings, dwh):
    from bikeability.warehouse import bronze, dbt
    from bikeability.warehouse.db import connect

    for step in (lanes.stage, matching.run, stats.run, velov_matching.run):
        step(settings)
    bronze.create_schema(dwh, recreate=True)

    def load_and_build() -> dict:
        bronze.load_osm_segments(settings, dwh)
        bronze.load_velov_polls(settings, dwh)
        bronze.load_velov(settings, dwh)
        bronze.load_grandlyon_lanes(settings, dwh)
        dbt.build(dwh)
        with connect(dwh) as conn, conn.cursor() as cur:
            counts = {}
            for table in ("bronze.osm_segments", "bronze.velov_status_readings", "bronze.velov_station_days",
                          "gold.dim_segment",
                          "gold.fact_segment_velov", "gold.dim_date"):
                cur.execute(f"SELECT count(*) FROM {table}")
                counts[table] = cur.fetchone()[0]
            cur.execute("SELECT count(DISTINCT date_key) FROM gold.fact_segment_velov")
            counts["velov_days"] = cur.fetchone()[0]
            cur.execute("SELECT grandlyon_values FROM gold.dim_infrastructure WHERE infra_code = 'LANE'")
            counts["lane_values"] = cur.fetchone()[0]
        return counts

    first = load_and_build()
    again = load_and_build()  # same files: same rows, no duplicates

    assert first["gold.fact_segment_velov"] > 0 and first["velov_days"] >= 2
    assert first["bronze.velov_status_readings"] > 0
    assert first["gold.dim_segment"] == first["bronze.osm_segments"]
    assert again == first
    assert "Bande Cyclable" in first["lane_values"]


def test_velov_polls_through_mongodb(settings):
    """JSONL polls imported into MongoDB read back as the same station readings."""
    import dataclasses
    import os

    if not os.environ.get("TEST_MONGO") or not os.environ.get("MONGO_URI"):
        pytest.skip("set TEST_MONGO=1 and MONGO_URI to run the MongoDB test")
    from bikeability.velov import store

    mongo = dataclasses.replace(settings, mongo_uri=os.environ["MONGO_URI"], mongo_db="velov_test")
    store.collection(mongo).database.client.drop_database("velov_test")
    imported = store.import_jsonl(mongo)
    again = store.import_jsonl(mongo)  # same polls: same documents (upsert on the poll time)

    from_files = stats.read_polls(settings).reset_index(drop=True)
    from_mongo = stats.read_polls(mongo).reset_index(drop=True)
    store.collection(mongo).database.client.drop_database("velov_test")

    assert imported["polls_imported"] > 0 and again["documents"] == imported["documents"]
    pd.testing.assert_frame_equal(from_mongo, from_files)
