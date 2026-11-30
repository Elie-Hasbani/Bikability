"""dim_date - one row per day, with French calendar attributes and public holidays.

Range: 1 January of DATE_DIM_START_YEAR (default 2019, first BAAC vintage supported)
to 31 December of the latest of the current year and BAAC_LAST_YEAR.
Re-running upserts the same rows (idempotent).
"""

from __future__ import annotations

import logging
import os
from datetime import date, timedelta

import pandas as pd

from bikeability.config import Settings, baac_years
from bikeability.warehouse.db import WarehouseSettings, connect, copy_dataframe

log = logging.getLogger(__name__)

MONTHS_FR = ("janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre",
             "octobre", "novembre", "décembre")
DAYS_FR = ("lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche")


def easter_sunday(year: int) -> date:
    """Gregorian Easter Sunday (anonymous Gregorian algorithm)."""
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    lag = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * lag) // 451
    month, day = divmod(h + lag - 7 * m + 114, 31)
    return date(year, month, day + 1)


def french_public_holidays(year: int) -> dict[date, str]:
    easter = easter_sunday(year)
    return {
        date(year, 1, 1): "Jour de l'an",
        easter + timedelta(days=1): "Lundi de Pâques",
        date(year, 5, 1): "Fête du Travail",
        date(year, 5, 8): "Victoire 1945",
        easter + timedelta(days=39): "Ascension",
        easter + timedelta(days=50): "Lundi de Pentecôte",
        date(year, 7, 14): "Fête nationale",
        date(year, 8, 15): "Assomption",
        date(year, 11, 1): "Toussaint",
        date(year, 11, 11): "Armistice 1918",
        date(year, 12, 25): "Noël",
    }


def build_dim_date(start: date, end: date) -> pd.DataFrame:
    days = pd.date_range(start, end, freq="D")
    holidays: dict[date, str] = {}
    for year in range(start.year, end.year + 1):
        holidays.update(french_public_holidays(year))
    iso = days.isocalendar()
    holiday_names = [holidays.get(d.date()) for d in days]
    return pd.DataFrame({
        "date_key": days.strftime("%Y%m%d").astype(int),
        "full_date": days.strftime("%Y-%m-%d"),
        "year": days.year,
        "quarter": days.quarter,
        "month": days.month,
        "month_name": [MONTHS_FR[m - 1] for m in days.month],
        "day_of_month": days.day,
        "iso_week": iso["week"].to_numpy(),
        "day_of_week": iso["day"].to_numpy(),
        "day_name": [DAYS_FR[d - 1] for d in iso["day"]],
        "is_weekend": iso["day"].to_numpy() >= 6,
        "is_public_holiday": [name is not None for name in holiday_names],
        "holiday_name": holiday_names,
    })


def date_range_for(settings: Settings) -> tuple[date, date]:
    start_year = int(os.environ.get("DATE_DIM_START_YEAR") or 2019)
    end_year = max(date.today().year, settings.year, baac_years()[-1])
    return date(start_year, 1, 1), date(end_year, 12, 31)


def load(settings: Settings, dwh: WarehouseSettings) -> dict:
    start, end = date_range_for(settings)
    dates = build_dim_date(start, end)
    columns = list(dates.columns)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c != "date_key")
    with connect(dwh) as conn, conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE stg_date (LIKE dim_date) ON COMMIT DROP")
        copy_dataframe(cur, dates, "stg_date")
        cur.execute(f"INSERT INTO dim_date ({', '.join(columns)}) SELECT {', '.join(columns)} FROM stg_date "
                    f"ON CONFLICT (date_key) DO UPDATE SET {updates}")
        cur.execute("SELECT count(*), min(full_date), max(full_date), count(*) FILTER (WHERE is_public_holiday) "
                    "FROM dim_date")
        rows, first, last, holidays = cur.fetchone()
    log.info("dim_date: %s days (%s -> %s)", rows, first, last)
    return {"rows": rows, "from": str(first), "to": str(last), "public_holidays": holidays}
