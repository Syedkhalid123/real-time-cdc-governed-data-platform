with base as (

    select
        order_id,
        customer_id,
        merchant_id,
        region,
        order_status,
        order_amount,
        event_type,
        event_ts,
        cast(event_ts as date) as date_key
    from {{ source('silver', 'silver_orders') }}

),

final as (

    select
        order_id,
        customer_id,
        merchant_id,
        region,
        date_key,
        order_status,
        order_amount,
        event_type,
        event_ts as last_updated_time,
        case when order_status = 'CANCELLED' then true else false end as is_cancelled
    from base

)

select * from final
