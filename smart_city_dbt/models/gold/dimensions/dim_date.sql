select distinct
    cast(event_ts as date)               as date_key,
    extract(year  from event_ts)         as year,
    extract(month from event_ts)         as month,
    extract(day   from event_ts)         as day,
    extract(week  from event_ts)         as week,
    to_char(event_ts, 'YYYY-MM')         as year_month
from {{ source('silver', 'silver_orders') }}
where event_ts is not null
