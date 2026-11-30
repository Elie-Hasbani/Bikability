"""Gold layer of the warehouse (PostgreSQL): star schema of the bikeability index.

    dim_date            one row per day (calendar, French public holidays)
    dim_segment         OSM street segments of the Métropole de Lyon, SCD type 2
    dim_infrastructure  infra_code vocabulary (static)
    fact_segment_bikeability  segment x day x infrastructure: crashes and index components
    fact_segment_velov        segment x day: Vélo'v measures (no infrastructure dimension)

Modules: db (connection), schema (DDL), one loader per table, load (runs the steps).
"""
