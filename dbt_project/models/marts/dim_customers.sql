-- =====================================================
-- MART: dim_customers
-- Dimensión de clientes con métricas de lifetime
-- Tipo: SCD Tipo 1 (siempre estado actual)
-- =====================================================

with orders as (
    select * from {{ ref('stg_orders') }}
),

customer_metrics as (
    select
        customer_id,
        min(order_date) as first_order_date,
        max(order_date) as last_order_date,
        count(distinct order_id) as lifetime_orders,
        sum(amount - discount) as lifetime_value,
        avg(amount - discount) as avg_order_value,
        count(distinct date_trunc('month', order_date)) as active_months
    from orders
    where status != 'cancelled'
    group by customer_id
),

segmented as (
    select
        customer_id,
        first_order_date,
        last_order_date,
        lifetime_orders,
        lifetime_value,
        avg_order_value,
        active_months,

        -- Segmentación por valor
        case
            when lifetime_value >= 5000 then 'premium'
            when lifetime_value >= 1000 then 'standard'
            else 'basic'
        end as value_segment,

        -- Segmentación por actividad
        case
            when datediff(day, last_order_date, current_date) <= 30 then 'active'
            when datediff(day, last_order_date, current_date) <= 90 then 'at_risk'
            else 'churned'
        end as activity_status,

        -- Frecuencia
        case
            when lifetime_orders >= 10 then 'high_frequency'
            when lifetime_orders >= 3 then 'medium_frequency'
            else 'low_frequency'
        end as frequency_segment

    from customer_metrics
)

select * from segmented
