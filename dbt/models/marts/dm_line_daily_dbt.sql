select
    ds,
    line_id,
    line_name,
    mode_name,
    count(distinct snapshot_ts)                    as snapshots,
    count(*)                                       as arrivals,
    count(distinct vehicle_id)                     as vehicles,
    round(avg(time_to_station_min), 2)             as avg_wait_min,
    round(avg(headway_min)::numeric, 2)            as avg_headway_min
from {{ ref('int_arrival_headway') }}
group by ds, line_id, line_name, mode_name
