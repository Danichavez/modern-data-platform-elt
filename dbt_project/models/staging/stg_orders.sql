-- =====================================================
-- STAGING: Órdenes
-- Fuente: raw.orders (PostgreSQL transaccional)
-- Responsabilidad: limpieza, tipado, filtros básicos
-- =====================================================

with source as (
    select * from {{ source('raw', 'orders') }}
),

renamed as (
    select
        -- IDs
        cast(order_id as bigint) as order_id,
        cast(customer_id as bigint) as customer_id,
        cast(product_id as bigint) as product_id,

        -- Fechas
        cast(order_date as date) as order_date,
        cast(shipped_date as date) as shipped_date,

        -- Montos
        cast(amount as decimal(12,2)) as amount,
        cast(coalesce(discount, 0) as decimal(12,2)) as discount,
        cast(coalesce(shipping_cost, 0) as decimal(12,2)) as shipping_cost,

        -- Dimensiones
        lower(trim(status)) as status,
        lower(trim(payment_method)) as payment_method,
        lower(trim(channel)) as channel,

        -- Metadata
        _loaded_at as loaded_at

    from source
),

filtered as (
    select *
    from renamed
    where order_id is not null
      and amount > 0
      and order_date >= '2020-01-01'  -- No cargar datos legacy
)

select * from filtered
