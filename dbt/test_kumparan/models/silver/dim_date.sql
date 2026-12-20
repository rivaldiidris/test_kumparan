{{ config(materialized='table') }}
with spine as (

    {{ dbt_utils.date_spine(
        datepart="hour",
        start_date="cast('2016-01-01 00:00:00' as timestamp)",
        end_date="cast(date_trunc('hour', now() at time zone 'Asia/Jakarta') + interval '1 hour' as timestamp)"
    ) }}

)

select
    cast(to_char(date_hour, 'YYYYMMDDHH24') as bigint) as date_hour_key,
    date_hour                                          as date_hour,
    cast(date_hour as date)                            as date_day,
    extract(year    from date_hour)::int               as year,
    extract(quarter from date_hour)::int               as quarter,
    extract(month   from date_hour)::int               as month,
    trim(to_char(date_hour, 'Month'))                  as month_name,
    extract(day     from date_hour)::int               as day_of_month,
    extract(hour    from date_hour)::int               as hour_of_day,
    extract(isodow  from date_hour)::int               as day_of_week,  
    trim(to_char(date_hour, 'Day'))                    as day_name,
    extract(isodow from date_hour) in (6,7)            as is_weekend
from spine