-- Staging model: light cleanup of the raw airport_congestion table
-- Why a staging layer: isolates raw source structure from business logic,
-- so a schema change upstream only needs a fix here, not in every mart

select
    window_start,
    window_end,
    airport_code,
    aircraft_count,
    avg_velocity
from {{ source('flight_pipeline_source', 'airport_congestion') }}
where aircraft_count > 0