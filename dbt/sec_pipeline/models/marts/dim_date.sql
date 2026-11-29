-- Calendar date dimension, generated for every day from 2015 to 2026
with days as (
    select cast(d as date) as full_date
    from unnest(sequence(date '2015-01-01', date '2026-12-31', interval '1' day)) as t(d)
)
select
    cast(date_format(full_date, '%Y%m%d') as integer)  as date_key,
    full_date,
    year(full_date)                                    as year,
    quarter(full_date)                                 as quarter,
    month(full_date)                                   as month,
    date_format(full_date, '%M')                       as month_name,
    day_of_week(full_date)                             as day_of_week,
    date_format(full_date, '%W')                       as day_name,
    day_of_week(full_date) in (6, 7)                   as is_weekend
from days