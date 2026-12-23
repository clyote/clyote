select
    cast(created_at at time zone 'UTC' as date) as order_day,
    count(*) as orders,
    round(sum(total), 2) as revenue
from {{ ref('stg_orders') }}
where status <> 'cancelled'
group by 1
order by 1
