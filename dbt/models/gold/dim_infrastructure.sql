-- Cycling infrastructure types (static vocabulary from the seed).
select
    infra_key,
    infra_code,
    label_fr,
    label_en,
    is_separated,
    protection_score,
    nullif(osm_rule, '') as osm_rule,
    case when coalesce(grandlyon_values, '') = '' then null
         else string_to_array(grandlyon_values, '|') end as grandlyon_values
from {{ ref('infrastructure_types') }}
