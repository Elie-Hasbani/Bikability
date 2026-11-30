"""BAAC file layout, column types and code lists.

Reference: ONISR, "Description des bases de données annuelles des accidents corporels
de la circulation routière, années 2005 à 2025" (Data/BAAC documentation).
Columns are renamed to lower-case snake case; ``Num_Acc`` becomes ``num_acc`` and
``long`` becomes ``lon``. Every other column keeps its official BAAC name.
"""

from __future__ import annotations

TABLES = ("caract", "lieux", "vehicules", "usagers")

# Official file names changed over the years (and 2022 has a typo): try them in order.
FILE_PATTERNS = {
    "caract": ("caract-{year}.csv", "caracteristiques-{year}.csv", "carcteristiques-{year}.csv",
               "caracteristiques_{year}.csv"),
    "lieux": ("lieux-{year}.csv", "lieux_{year}.csv"),
    "vehicules": ("vehicules-{year}.csv", "vehicules_{year}.csv"),
    "usagers": ("usagers-{year}.csv", "usagers_{year}.csv"),
}

# Header aliases found in some vintages -> canonical name.
COLUMN_ALIASES = {"accident_id": "num_acc", "long": "lon"}

# Identifier columns: kept as text, every space removed ("155 975 242" -> "155975242").
ID_COLUMNS = ("num_acc", "id_vehicule", "id_usager")

# Integer code columns (BAAC uses -1 / 0 for "not filled in", kept as is).
INT_COLUMNS = {
    "caract": ("jour", "mois", "an", "lum", "agg", "int", "atm", "col"),
    "lieux": ("catr", "circ", "nbv", "vosp", "prof", "plan", "surf", "infra", "situ", "vma"),
    "vehicules": ("senc", "catv", "obs", "obsm", "choc", "manv", "motor", "occutc"),
    "usagers": ("place", "catu", "grav", "sexe", "an_nais", "trajet", "secu1", "secu2", "secu3", "locp", "etatp"),
}
# Decimal columns written with a comma ("45,764043").
FLOAT_COLUMNS = {"caract": ("lat", "lon"), "lieux": ("lartpc", "larrout")}

# Columns that must exist for the pipeline to work (checked at ingestion).
REQUIRED_COLUMNS = {
    "caract": ("num_acc", "jour", "mois", "an", "hrmn", "dep", "com", "int", "adr", "lat", "lon"),
    "lieux": ("num_acc", "voie", "vosp", "situ", "infra", "vma", "circ"),
    "vehicules": ("num_acc", "id_vehicule", "catv", "manv"),
    "usagers": ("num_acc", "id_vehicule", "catu", "grav"),
}

# ---------------------------------------------------------------------- codes
BIKE_CATV = (1, 80)  # 01 bicyclette, 80 VAE (vélo à assistance électrique)
BIKE_TYPE = {1: "bicycle", 80: "e-bike"}
CYCLIST_CATU = (1, 2)  # 1 conducteur, 2 passager (3 = pedestrian hit by the bike: not a cyclist)
PEDESTRIAN_CATU = 3
SEVERITY = {1: "unharmed", 2: "killed", 3: "hospitalised", 4: "slightly_injured"}
SEVERE_GRAV = (2, 3)  # killed or hospitalised > 24 h ("KSI")
HELMET_SECU = 2  # secu1/2/3 == 2 -> casque
UNKNOWN_SECU = (-1, 8)  # non renseigné / non déterminable

# ---------------------------------------------------------------------- staging
# Key of the merged staging tables: one row per cyclist (driver or passenger of a bike).
CYCLIST_KEY = ("num_acc", "id_vehicule", "id_usager")
