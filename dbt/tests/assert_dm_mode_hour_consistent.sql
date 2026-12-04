with dag_days as (
    select distinct ds from {{ source('datamart', 'dm_mode_hour') }}
),
dbt_mart as (
    select ds, mode_name, hour_of_day, snapshots, arrivals, stops, avg_wait_min, avg_headway_min
    from {{ ref('dm_mode_hour_dbt') }}
    where ds in (select ds from dag_days)
),
dag_mart as (
    select ds, mode_name, hour_of_day, snapshots, arrivals, stops, avg_wait_min, avg_headway_min
    from {{ source('datamart', 'dm_mode_hour') }}
),
only_dbt as (select * from dbt_mart except select * from dag_mart),
only_dag as (select * from dag_mart except select * from dbt_mart)

select 'only_in_dbt' as check_name, ds::text as detail, count(*)::bigint as n
from only_dbt group by ds
union all
select 'only_in_dag', ds::text, count(*)::bigint
from only_dag group by ds
union all
select 'duplicate_grain', ds::text || ' / ' || mode_name || ' / ' || hour_of_day::text, count(*)::bigint
from dbt_mart group by ds, mode_name, hour_of_day having count(*) > 1
union all
select 'arrivals_not_equal_core', m.ds::text, (m.arrivals_sum - c.cnt)::bigint
from (select ds, sum(arrivals) as arrivals_sum from dbt_mart group by ds) m
join (select ds, count(*) as cnt from {{ source('core', 'dds_arrival') }} group by ds) c on c.ds = m.ds
where m.arrivals_sum <> c.cnt
