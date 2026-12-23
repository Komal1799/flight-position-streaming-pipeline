select
    airport_code,
    sum(aircraft_count) as total_aircraft_observed,
    round(avg(avg_velocity)::numeric, 2) as avg_velocity_overall,
    max(aircraft_count) as peak_aircraft_in_single_window,
    count(*) as windows_observed
from {{ ref('stg_airport_congestion') }}
group by airport_code
order by total_aircraft_observed desc