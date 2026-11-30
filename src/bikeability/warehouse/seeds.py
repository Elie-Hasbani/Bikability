# Writes the dbt seeds (static reference tables) from the Python definitions, so that the
# infrastructure vocabulary and the holidays have a single source:
#   python -m bikeability.warehouse.seeds        -> dbt/seeds/*.csv (commit the result)

from __future__ import annotations

import argparse
import csv
import sys
from datetime import date, timedelta
from pathlib import Path

from bikeability.grandlyon.lanes import grandlyon_values
from bikeability.infrastructure import INFRA_TYPES, UNKNOWN_TYPE

SEEDS_DIR = Path(__file__).resolve().parents[3] / "dbt" / "seeds"
HOLIDAY_YEARS = range(2019, 2036)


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


def infrastructure_rows() -> list[dict]:
    values = grandlyon_values()
    return [{"infra_key": key, "infra_code": t.code, "label_fr": t.label_fr, "label_en": t.description,
             "is_separated": "" if t.is_separated is None else str(t.is_separated).lower(),
             "protection_score": "" if t.protection_score is None else t.protection_score,
             "osm_rule": t.osm_rule or "", "grandlyon_values": "|".join(values.get(t.code, []))}
            for key, t in enumerate([UNKNOWN_TYPE, *INFRA_TYPES.values()])]


def holiday_rows() -> list[dict]:
    return [{"holiday_date": day.isoformat(), "holiday_name": name}
            for year in HOLIDAY_YEARS for day, name in sorted(french_public_holidays(year).items())]


def write(folder: Path) -> list[Path]:
    folder.mkdir(parents=True, exist_ok=True)
    written = []
    for name, rows in (("infrastructure_types", infrastructure_rows()), ("french_public_holidays", holiday_rows())):
        path = folder / f"{name}.csv"
        with path.open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
        written.append(path)
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Write the dbt seed files")
    parser.add_argument("--out", type=Path, default=SEEDS_DIR, help=f"folder (default {SEEDS_DIR})")
    for path in write(parser.parse_args(argv).out):
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
