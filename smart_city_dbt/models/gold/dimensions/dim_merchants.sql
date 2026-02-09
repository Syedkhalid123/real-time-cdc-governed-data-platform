select distinct
    merchant_id,
    region
from {{ source('silver', 'silver_orders') }}
where merchant_id is not null
