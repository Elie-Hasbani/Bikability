"""Steps 2 to 4 - keep Grand Lyon cyclist crashes and merge the four BAAC tables.

2. filter_grand_lyon  crashes whose (lat, long) fall inside the Métropole de Lyon
                      polygon (from OSM). Crashes of the Rhône (dep 69) without usable
                      coordinates are written to the rejects file.
3. filter_bikes       crashes involving at least one bicycle (catv 01) or e-bike (catv 80)
4. merge_tables       one row per cyclist (driver or passenger of a bike) with the useful
                      columns of caract, lieux, vehicules and usagers.

``lieux`` holds one row per road of the crash location (two rows at a crossroads).
The row kept is the one whose ``voie`` best matches the crash address ``adr``;
all the road names are kept in ``voies_baac``.
"""

from __future__ import annotations

import logging

import pandas as pd
import shapely

from bikeability import osm_reference
from bikeability.baac import files
from bikeability.baac.schema import (
    BIKE_CATV,
    BIKE_TYPE,
    CYCLIST_CATU,
    HELMET_SECU,
    PEDESTRIAN_CATU,
    SEVERE_GRAV,
    SEVERITY,
    UNKNOWN_SECU,
)
from bikeability.config import Settings
from bikeability.io_utils import read_parquet, write_parquet
from bikeability.street_names import similarity

log = logging.getLogger(__name__)

# Department of the Métropole de Lyon in BAAC (69 = Rhône + Métropole).
RHONE_DEP = "69"

CARACT_COLUMNS = ["num_acc", "jour", "mois", "an", "hrmn", "dep", "com", "agg", "int", "adr", "lat", "lon",
                  "lum", "atm", "col"]
LIEUX_COLUMNS = ["catr", "voie", "circ", "nbv", "vosp", "prof", "plan", "surf", "infra", "situ", "vma"]
VEHICULE_COLUMNS = ["num_acc", "id_vehicule", "num_veh", "catv", "manv", "obs", "obsm"]
USAGER_COLUMNS = ["num_acc", "id_vehicule", "id_usager", "catu", "grav", "sexe", "an_nais", "trajet",
                  "secu1", "secu2", "secu3"]


# --------------------------------------------------------------------------- step 2
def filter_grand_lyon(settings: Settings) -> dict:
    """Keep the crashes located inside the Métropole de Lyon."""
    caract = read_parquet(files.raw_table(settings, "caract"))
    polygon = osm_reference.load_boundary(settings).geometry.union_all()
    shapely.prepare(polygon)

    lat, lon = caract["lat"], caract["lon"]
    has_coords = (lat.notna() & lon.notna() & lat.between(-90, 90) & lon.between(-180, 180)
                  & ~(lat.eq(0) & lon.eq(0))).fillna(False).astype(bool)
    x = lon.where(has_coords, 0).to_numpy(dtype=float)
    y = lat.where(has_coords, 0).to_numpy(dtype=float)
    inside = has_coords.to_numpy() & shapely.contains_xy(polygon, x, y)

    # Latitude and longitude typed the wrong way round: repaired when the swap lands in Lyon.
    swapped = has_coords.to_numpy() & ~inside & shapely.contains_xy(polygon, y, x)
    if swapped.any():
        log.warning("%s crash(es) with lat/long swapped, repaired", int(swapped.sum()))
        caract.loc[swapped, ["lat", "lon"]] = caract.loc[swapped, ["lon", "lat"]].to_numpy()
    kept = caract[inside | swapped].copy()

    in_rhone = caract["dep"].eq(RHONE_DEP).fillna(False).astype(bool)
    rejects = caract.loc[~has_coords & in_rhone, ["num_acc", "dep", "com", "adr", "lat", "lon"]].copy()
    rejects["step"] = "filter_grand_lyon"
    rejects["reason"] = "missing or invalid coordinates (dep 69)"

    write_parquet(kept, files.caract_grand_lyon(settings))
    write_parquet(rejects, files.rejects(settings))
    summary = {
        "crashes_france": len(caract),
        "crashes_without_coordinates": int((~has_coords).sum()),
        "coordinates_swapped_repaired": int(swapped.sum()),
        "crashes_grand_lyon": len(kept),
        "rejected_dep69_without_coordinates": len(rejects),
    }
    log.info("Grand Lyon filter: %s", summary)
    return summary


# --------------------------------------------------------------------------- step 3
def filter_bikes(settings: Settings) -> dict:
    """Keep the Grand Lyon crashes involving at least one bicycle or e-bike."""
    crashes = read_parquet(files.caract_grand_lyon(settings))
    vehicles = read_parquet(files.raw_table(settings, "vehicules"))

    bikes = vehicles[vehicles["catv"].isin(BIKE_CATV) & vehicles["num_acc"].isin(crashes["num_acc"])]
    kept = crashes[crashes["num_acc"].isin(bikes["num_acc"])].copy()
    write_parquet(kept, files.bike_crashes(settings))

    summary = {
        "crashes_grand_lyon": len(crashes),
        "bike_crashes": len(kept),
        "bikes": len(bikes),
        "bikes_by_type": {BIKE_TYPE[int(k)]: int(v) for k, v in bikes["catv"].value_counts().items()},
    }
    log.info("Bike filter: %s", summary)
    return summary


# --------------------------------------------------------------------------- step 4
def _squash_spaces(text: str) -> str:
    return " ".join(str(text).split())


def _principal_lieux(lieux: pd.DataFrame, crashes: pd.DataFrame) -> pd.DataFrame:
    """One lieux row per crash: the road whose name best matches the address `adr`
    (first row of the file on ties), plus `lieux_rows` and `voies_baac`."""
    lieux = lieux.reset_index(drop=True)
    lieux["file_order"] = lieux.groupby("num_acc").cumcount()
    lieux = lieux.merge(crashes[["num_acc", "adr"]], on="num_acc", how="left")
    lieux["voie_score"] = [similarity(adr, voie) for adr, voie in zip(lieux["adr"], lieux["voie"])]

    voies = (lieux.groupby("num_acc")["voie"]
             .agg(lambda s: " | ".join(dict.fromkeys(_squash_spaces(v) for v in s.dropna())) or None)
             .rename("voies_baac"))
    best = (lieux.sort_values(["num_acc", "voie_score", "file_order"], ascending=[True, False, True])
            .drop_duplicates("num_acc")
            .reindex(columns=["num_acc", *LIEUX_COLUMNS]))
    best["voie"] = best["voie"].map(lambda v: _squash_spaces(v) if pd.notna(v) else v)
    best = best.merge(lieux.groupby("num_acc").size().rename("lieux_rows"), on="num_acc")
    return best.merge(voies, on="num_acc", how="left")


def _helmet_worn(cyclists: pd.DataFrame) -> pd.Series:
    """True if one of secu1..3 is a helmet, False if equipment is known without helmet,
    null when the equipment was not filled in."""
    secu = cyclists[["secu1", "secu2", "secu3"]]
    has_helmet = secu.eq(HELMET_SECU).fillna(False).any(axis=1)
    known = (secu.notna() & ~secu.isin(UNKNOWN_SECU)).any(axis=1)
    return pd.Series(pd.NA, index=cyclists.index, dtype="boolean").mask(known, False).mask(has_helmet, True)


def merge_tables(settings: Settings) -> dict:
    """Merge caract, lieux, vehicules and usagers into one row per cyclist."""
    crashes = read_parquet(files.bike_crashes(settings)).reindex(columns=CARACT_COLUMNS)

    def crash_rows(table: str) -> pd.DataFrame:
        df = read_parquet(files.raw_table(settings, table))
        return df[df["num_acc"].isin(crashes["num_acc"])].copy()

    lieux, vehicles, users = crash_rows("lieux"), crash_rows("vehicules"), crash_rows("usagers")

    # Bikes, with the other vehicles of the same crash (collision partners).
    bikes = vehicles.loc[vehicles["catv"].isin(BIKE_CATV), VEHICULE_COLUMNS].copy()
    pairs = bikes[["num_acc", "id_vehicule"]].merge(
        vehicles[["num_acc", "id_vehicule", "catv"]], on="num_acc", suffixes=("", "_other"))
    pairs = pairs[pairs["id_vehicule"] != pairs["id_vehicule_other"]]
    other_catv = (pairs.groupby(["num_acc", "id_vehicule"])["catv"]
                  .agg(lambda s: "|".join(str(int(c)) for c in sorted(s.dropna())) or None)
                  .rename("other_vehicles_catv"))
    bikes = bikes.merge(other_catv, on=["num_acc", "id_vehicule"], how="left")
    bikes = bikes.merge(vehicles.groupby("num_acc").size().rename("nb_vehicles"), on="num_acc")
    nb_pedestrians = users[users["catu"].eq(PEDESTRIAN_CATU)].groupby("num_acc").size().rename("nb_pedestrians")
    bikes = bikes.merge(nb_pedestrians, on="num_acc", how="left")
    bikes["nb_pedestrians"] = bikes["nb_pedestrians"].fillna(0).astype("Int64")

    # Cyclists = driver / passengers of a bike. A bike without user row (rider fled)
    # still gives one row, with empty cyclist columns.
    riders = users.loc[users["catu"].isin(CYCLIST_CATU), USAGER_COLUMNS]
    rows = bikes.merge(riders, on=["num_acc", "id_vehicule"], how="left")
    rows = rows.merge(crashes, on="num_acc", how="left")
    rows = rows.merge(_principal_lieux(lieux, crashes), on="num_acc", how="left")

    # Derived columns.
    date_parts = {"year": rows["an"], "month": rows["mois"], "day": rows["jour"]}
    dates = pd.to_datetime(pd.DataFrame({k: v.astype("float") for k, v in date_parts.items()}), errors="coerce")
    rows["crash_date"] = dates.dt.strftime("%Y-%m-%d")
    rows["crash_time"] = rows["hrmn"]
    rows["hour"] = pd.to_numeric(rows["hrmn"].str[:2], errors="coerce").astype("Int64")
    rows["year"] = rows["an"]
    rows["bike_type"] = rows["catv"].map(lambda c: BIKE_TYPE.get(int(c)) if pd.notna(c) else None)
    age = rows["an"] - rows["an_nais"]
    rows["age"] = age.where(age.between(0, 110).fillna(False))
    rows["helmet_worn"] = _helmet_worn(rows)
    rows["severity"] = rows["grav"].map(lambda g: SEVERITY.get(int(g)) if pd.notna(g) else None)
    rows["is_severe"] = rows["grav"].isin(SEVERE_GRAV).astype("boolean").mask(rows["grav"].isna())

    per_crash = rows.groupby("num_acc").agg(
        crash_nb_cyclists=("id_usager", "count"),
        crash_is_severe=("is_severe", lambda s: bool(s.fillna(False).any())),
    )
    rows = rows.merge(per_crash, on="num_acc", how="left")
    rows = rows.sort_values(["num_acc", "id_vehicule", "id_usager"]).reset_index(drop=True)
    write_parquet(rows, files.cyclists(settings))

    summary = {
        "bike_crashes": int(rows["num_acc"].nunique()),
        "cyclist_rows": len(rows),
        "bikes_without_rider_row": int(rows["id_usager"].isna().sum()),
        "crashes_with_several_lieux_rows": int(rows.drop_duplicates("num_acc")["lieux_rows"].gt(1).sum()),
        "severity": {str(k): int(v) for k, v in rows["severity"].value_counts(dropna=False).items()},
    }
    log.info("Merge: %s", summary)
    return summary
