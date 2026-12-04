{{ config(materialized='ephemeral') }}

select
    a.ds,
    a.snapshot_ts,
    a.line_id,
    l.line_name,
    l.mode_name,
    a.naptan_id,
    a.vehicle_id,
    a.time_to_station_min,
    extract(hour from a.snapshot_ts)::int as hour_of_day,
    extract(epoch from a.expected_arrival - lag(a.expected_arrival) over (
        partition by a.snapshot_ts, a.line_id, a.naptan_id, a.platform_name, a.direction
        order by a.expected_arrival)) / 60.0 as headway_min
from {{ source('core', 'dds_arrival') }} a
join {{ source('core', 'dds_line') }} l on l.line_id = a.line_id
