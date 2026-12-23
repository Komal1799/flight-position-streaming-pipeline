-- Staging model: light cleanup of the raw per-aircraft records
-- This is the second sink's data, individual aircraft near an airport,
-- not aggregated, kept separate from stg_airport_congestion since they
-- come from two independent Spark writeStream queries

select
    event_time,
    icao24,
    callsign,
    airport_code,
    distance_km,
    velocity
from {{ source('flight_pipeline_source', 'aircraft_near_airport_raw') }}
where distance_km is not null