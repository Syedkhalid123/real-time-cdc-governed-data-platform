select distinct
    customer_id,
    customer_city,
    region
from {{ source('silver', 'silver_orders') }}
where customer_id is not null
