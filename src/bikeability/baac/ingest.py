"""Step 1 - read the four yearly BAAC csv files and store them typed.

Quirks of the official files handled here:

* ``;`` separator, every value quoted, decimal commas ("45,764043");
* identifiers with non-breaking-space thousand separators ("155 975 242");
* a line break inside a header cell (``"id_vehicule\\n"`` in vehicules-2025.csv);
* padded codes (" -1"), "N/A" placeholders, file names and header aliases that
  change from one vintage to the next.

Output: Data/staging/baac/<year>/01_<table>.parquet (whole of France, nothing filtered).
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

import pandas as pd

from bikeability.baac import files
from bikeability.baac.schema import (
    COLUMN_ALIASES,
    FILE_PATTERNS,
    FLOAT_COLUMNS,
    ID_COLUMNS,
    INT_COLUMNS,
    REQUIRED_COLUMNS,
    TABLES,
)
from bikeability.config import Settings
from bikeability.io_utils import write_parquet

log = logging.getLogger(__name__)

TEXT_MISSING = ("", "N/A")
_SPACES = re.compile(r"\s+")


def find_raw_file(raw_dir: Path, table: str, year: int) -> Path:
    """Path of the csv file of `table` for `year` (official names vary by vintage)."""
    for pattern in FILE_PATTERNS[table]:
        path = raw_dir / pattern.format(year=year)
        if path.is_file():
            return path
    expected = ", ".join(p.format(year=year) for p in FILE_PATTERNS[table])
    raise FileNotFoundError(f"No BAAC '{table}' file for {year} in {raw_dir} (expected one of: {expected})")


class MissingBaacFilesError(FileNotFoundError):
    """Raised when one of the 4 csv files of a year is missing."""


def check_files(settings: Settings) -> dict:
    """Step 0 - the 4 csv files of the year must be in Data/BAAC, otherwise the year fails."""
    found, missing = {}, {}
    for table in TABLES:
        try:
            found[table] = find_raw_file(settings.baac_raw_dir, table, settings.year).name
        except FileNotFoundError:
            missing[table] = " or ".join(p.format(year=settings.year) for p in FILE_PATTERNS[table])
    if missing:
        raise MissingBaacFilesError(
            f"BAAC {settings.year}: {len(missing)} of the 4 files missing in {settings.baac_raw_dir}: "
            + "; ".join(f"{table} ({names})" for table, names in missing.items())
            + " - download them from data.gouv.fr (see Readme.md)")
    log.info("BAAC %s: the 4 files are present: %s", settings.year, found)
    return {"year": settings.year, "files": found}


def read_raw_csv(path: Path) -> pd.DataFrame:
    """Read a BAAC csv as text, with clean column names and stripped values."""
    raw = path.read_bytes()
    try:
        raw.decode("utf-8")
        encoding = "utf-8-sig"  # also removes a BOM if any
    except UnicodeDecodeError:
        encoding = "latin-1"  # some older vintages
    header = raw.split(b"\n", 1)[0]
    sep = ";" if header.count(b";") >= header.count(b",") else ","
    df = pd.read_csv(path, sep=sep, dtype=str, keep_default_na=False, encoding=encoding)

    names = [_SPACES.sub("", str(c)).strip('"').lower() for c in df.columns]
    df.columns = [COLUMN_ALIASES.get(name, name) for name in names]
    for column in df.columns:
        df[column] = df[column].str.strip()
    return df


def _to_number(values: pd.Series) -> pd.Series:
    return pd.to_numeric(values.str.replace(",", ".", regex=False), errors="coerce")


def _to_hhmm(values: pd.Series) -> pd.Series:
    """'15:35', '1535' or '835' -> '15:35' (None when not a valid time)."""
    digits = values.str.replace(r"\D", "", regex=True).str.zfill(4)
    hours = pd.to_numeric(digits.str[:2], errors="coerce")
    minutes = pd.to_numeric(digits.str[2:], errors="coerce")
    valid = digits.str.len().eq(4) & hours.between(0, 23) & minutes.between(0, 59)
    return (digits.str[:2] + ":" + digits.str[2:]).where(valid)


def type_table(df: pd.DataFrame, table: str) -> tuple[pd.DataFrame, dict[str, int]]:
    """Cast the columns of one BAAC table. Returns the table and the count of
    non-empty values that could not be parsed, per column."""
    df = df.copy()
    unparsed: dict[str, int] = {}

    for column in ID_COLUMNS:
        if column in df.columns:
            df[column] = df[column].str.replace(_SPACES, "", regex=True).mask(lambda s: s.eq(""))

    for column in INT_COLUMNS.get(table, ()):
        if column not in df.columns:
            continue
        number = _to_number(df[column])
        number = number.where(number.isna() | (number % 1 == 0))
        unparsed[column] = int((df[column].ne("") & number.isna()).sum())
        df[column] = number.astype("Int64")

    for column in FLOAT_COLUMNS.get(table, ()):
        if column not in df.columns:
            continue
        number = _to_number(df[column])
        unparsed[column] = int((df[column].ne("") & number.isna()).sum())
        df[column] = number.astype("Float64")

    if "hrmn" in df.columns:
        df["hrmn"] = _to_hhmm(df["hrmn"])

    typed = set(ID_COLUMNS) | set(INT_COLUMNS.get(table, ())) | set(FLOAT_COLUMNS.get(table, ())) | {"hrmn"}
    for column in df.columns.difference(list(typed)):
        df[column] = df[column].mask(df[column].isin(TEXT_MISSING))

    return df, {column: count for column, count in unparsed.items() if count}


def run(settings: Settings) -> dict:
    """Read the 4 csv files of `settings.year` and write them to the staging area."""
    summary: dict = {"year": settings.year, "tables": {}}
    for table in TABLES:
        path = find_raw_file(settings.baac_raw_dir, table, settings.year)
        df = read_raw_csv(path)
        missing = [c for c in REQUIRED_COLUMNS[table] if c not in df.columns]
        if missing:
            raise ValueError(f"{path.name}: missing column(s) {missing}; found {list(df.columns)}")
        df, unparsed = type_table(df, table)
        write_parquet(df, files.raw_table(settings, table))
        if unparsed:
            log.warning("%s: values that could not be parsed (set to null): %s", path.name, unparsed)
        log.info("%s: %s rows, %s columns", path.name, len(df), df.shape[1])
        summary["tables"][table] = {"file": path.name, "rows": len(df), "unparsed_values": unparsed}
    return summary
