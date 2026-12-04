select
    ds,
    mode_name,
    hour_of_day,
    count(distinct snapshot_ts)                    as snapshots,
    count(*)                                       as arrivals,
    count(distinct naptan_id)                      as stops,
    round(avg(time_to_station_min), 2)             as avg_wait_min,
    round(avg(headway_min)::numeric, 2)            as avg_headway_min
from {{ ref('int_arrival_headway') }}
group by ds, mode_name, hour_of_day
