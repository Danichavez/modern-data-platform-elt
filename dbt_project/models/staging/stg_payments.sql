-- =====================================================
-- STAGING: Pagos
-- Fuente: raw.payments (API de procesador de pagos)
-- Responsabilidad: normalizar estados, convertir moneda
-- =====================================================

with source as (
    select * from {{ source('raw', 'payments') }}
),

renamed as (
    select
        cast(payment_id as bigint) as payment_id,
        cast(order_id as bigint) as order_id,

        cast(payment_date as timestamp) as payment_date,
        cast(amount as decimal(12,2)) as amount,
        upper(trim(currency)) as currency,

        -- Normalizar estados del procesador
        case lower(trim(status))
            when 'succeeded' then 'completed'
            when 'paid' then 'completed'
            when 'failed' then 'failed'
            when 'refunded' then 'refunded'
            when 'partially_refunded' then 'refunded'
            when 'pending' then 'pending'
            else 'unknown'
        end as status,

        lower(trim(method)) as method,
        trim(processor_reference) as processor_reference,

        _loaded_at as loaded_at

    from source
),

deduplicated as (
    -- API puede enviar duplicados por reintentos
    select *,
        row_number() over (
            partition by payment_id
            order by loaded_at desc
        ) as rn
    from renamed
)

select * except(rn)
from deduplicated
where rn = 1
  and payment_id is not null
