"""dim_infrastructure - the infra_code vocabulary of bikeability.infrastructure (static).

Surrogate keys are fixed (N/A = 0, then 1..7 in the order of INFRA_TYPES), so they
never change between loads. grandlyon_values lists the Grand Lyon cycle-lane types mapped
to each code (bikeability.grandlyon.lanes).
"""

from __future__ import annotations

import logging

from bikeability.config import Settings
from bikeability.grandlyon.lanes import grandlyon_values
from bikeability.infrastructure import INFRA_TYPES, UNKNOWN_TYPE, InfraType
from bikeability.warehouse.db import WarehouseSettings, connect

log = logging.getLogger(__name__)


def rows() -> list[tuple]:
    types: list[InfraType] = [UNKNOWN_TYPE, *INFRA_TYPES.values()]
    values = grandlyon_values()
    return [(key, t.code, t.label_fr, t.description, t.is_separated, t.protection_score, t.osm_rule,
             values.get(t.code)) for key, t in enumerate(types)]


def load(settings: Settings, dwh: WarehouseSettings) -> dict:
    with connect(dwh) as conn, conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO dim_infrastructure
                   (infra_key, infra_code, label_fr, label_en, is_separated, protection_score, osm_rule,
                    grandlyon_values)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (infra_key) DO UPDATE SET
                   infra_code = EXCLUDED.infra_code, label_fr = EXCLUDED.label_fr, label_en = EXCLUDED.label_en,
                   is_separated = EXCLUDED.is_separated, protection_score = EXCLUDED.protection_score,
                   osm_rule = EXCLUDED.osm_rule, grandlyon_values = EXCLUDED.grandlyon_values""",
            rows(),
        )
        cur.execute("SELECT infra_key, infra_code FROM dim_infrastructure ORDER BY infra_key")
        codes = {code: key for key, code in cur.fetchall()}
    log.info("dim_infrastructure: %s", codes)
    return {"rows": len(codes), "keys": codes}
