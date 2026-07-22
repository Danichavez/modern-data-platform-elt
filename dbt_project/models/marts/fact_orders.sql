-- =====================================================
-- MART: fact_orders
-- Tabla de hechos principal — una fila por orden
-- Granularidad: order_id (única)
-- =====================================================

with orders as (
    select * from {{ ref('stg_orders') }}
),

payments as (
    select
        order_id,
        sum(case when status = 'completed' then amount else 0 end) as paid_amount,
        max(payment_date) as last_payment_date,
        count(*) as payment_attempts
    from {{ ref('stg_payments') }}
    group by order_id
),

campaigns as (
    select * from {{ ref('stg_campaigns') }}
),

enriched as (
    select
        o.order_id,
        o.order_date,
        o.customer_id,
        o.product_id,

        -- Atribución de campaña (última campaña activa al momento de la orden)
        c.campaign_id,

        -- Montos
        o.amount as gross_amount,
        o.discount,
        o.shipping_cost,
        o.amount - o.discount as net_amount,
        coalesce(p.paid_amount, 0) as paid_amount,

        -- Estado
        o.status as order_status,
        case
            when p.paid_amount >= (o.amount - o.discount) then 'fully_paid'
            when p.paid_amount > 0 then 'partially_paid'
            else 'unpaid'
        end as payment_status,

        -- Dimensiones
        o.payment_method,
        o.channel,

        -- Métricas de pago
        coalesce(p.payment_attempts, 0) as payment_attempts,

        -- Tiempos
        o.shipped_date,
        datediff(day, o.order_date, o.shipped_date) as days_to_ship

    from orders o
    left join payments p on o.order_id = p.order_id
    left join campaigns c
        on o.order_date between c.start_date and c.end_date
        and o.channel = c.channel
)

select * from enriched
where order_status != 'cancelled'
