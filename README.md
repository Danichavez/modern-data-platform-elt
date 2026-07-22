# Modern Data Platform — ELT con dbt, Airflow y Redshift

![dbt](https://img.shields.io/badge/dbt-1.6+-FF694B?style=flat&logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.7+-017CEE?style=flat&logo=apache-airflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-Redshift%20|%20S3-FF9900?style=flat&logo=amazon-aws)
![IaC](https://img.shields.io/badge/IaC-Terraform-7B42BC?style=flat&logo=terraform)
![License](https://img.shields.io/badge/License-MIT-green?style=flat)

Plataforma de datos moderna que implementa el patrón ELT completo: extracción desde múltiples fuentes, transformaciones con dbt, orquestación con Airflow, y modelo dimensional en Redshift.

**Stack**: dbt · Airflow · Redshift · S3 · Python · Terraform · Great Expectations

---

## Qué resuelve

Empresa de e-commerce con datos en 3 fuentes separadas (PostgreSQL transaccional, API de pagos, CSV de marketing) necesita un data warehouse unificado para analytics.

| Antes | Después |
|-------|---------|
| Queries directos a producción (lento, riesgoso) | DWH separado, optimizado para analytics |
| Cada analista hace su propio JOIN | Modelo dimensional único y documentado |
| Sin tests, sin freshness, sin lineage | dbt tests + Great Expectations + lineage automático |
| ETL en scripts sueltos sin orquestación | Airflow con DAGs, retry, alertas |
| Sin documentación de transformaciones | dbt docs genera documentación automática |

---

## Arquitectura

```mermaid
flowchart LR
    subgraph Fuentes["Fuentes"]
        PG[("PostgreSQL<br/>Transaccional")]
        API["API Pagos<br/>(REST)"]
        CSV["S3<br/>CSV Marketing"]
    end

    subgraph Ingesta["Ingesta (Python)"]
        E1["extract_orders.py"]
        E2["extract_payments.py"]
        E3["extract_campaigns.py"]
    end

    subgraph Transform["Transformación (dbt)"]
        STG["staging/<br/>limpieza + tipado"]
        INT["intermediate/<br/>joins + lógica"]
        MRT["marts/<br/>modelo dimensional"]
    end

    subgraph DWH["Redshift"]
        RAW[("raw.*")]
        ANL[("analytics.*")]
    end

    subgraph Consumo["Consumo"]
        BI["Dashboards"]
        RPT["Reportes"]
    end

    PG --> E1
    API --> E2
    CSV --> E3
    E1 --> RAW
    E2 --> RAW
    E3 --> RAW
    RAW --> STG
    STG --> INT
    INT --> MRT
    MRT --> ANL
    ANL --> Consumo

    style Transform fill:#e8f4fd,stroke:#2980b9
    style DWH fill:#ffd6a5,stroke:#c77
```

**Orquestación**: Airflow ejecuta diariamente: Extractores → dbt run → dbt test → Great Expectations

---

## Modelo Dimensional

```mermaid
erDiagram
    fact_orders {
        bigint order_id PK
        date order_date
        bigint customer_id FK
        bigint product_id FK
        bigint campaign_id FK
        decimal amount
        decimal discount
        decimal net_amount
        varchar payment_method
        varchar status
    }

    dim_customers {
        bigint customer_id PK
        varchar name
        varchar email_hash
        varchar segment
        date first_order_date
        int lifetime_orders
        decimal lifetime_value
    }

    dim_products {
        bigint product_id PK
        varchar name
        varchar category
        varchar subcategory
        decimal price
        boolean is_active
    }

    dim_campaigns {
        bigint campaign_id PK
        varchar name
        varchar channel
        date start_date
        date end_date
        decimal budget
        decimal spend
    }

    dim_dates {
        date date_key PK
        int year
        int month
        int day_of_week
        boolean is_weekend
        boolean is_holiday
    }

    fact_orders ||--o{ dim_customers : customer_id
    fact_orders ||--o{ dim_products : product_id
    fact_orders ||--o{ dim_campaigns : campaign_id
    fact_orders ||--o{ dim_dates : order_date
```

---

## Estructura del Proyecto

```
modern-data-platform-elt/
├── extractors/                    # Scripts de extracción (Python)
│   ├── extract_orders.py          # PostgreSQL → Redshift raw
│   ├── extract_payments.py        # API REST → Redshift raw
│   └── extract_campaigns.py       # S3 CSV → Redshift raw
├── dbt_project/                   # Transformaciones dbt
│   ├── models/
│   │   ├── staging/               # Limpieza y tipado
│   │   │   ├── stg_orders.sql
│   │   │   ├── stg_payments.sql
│   │   │   └── stg_campaigns.sql
│   │   ├── intermediate/          # Joins y lógica de negocio
│   │   │   ├── int_orders_enriched.sql
│   │   │   └── int_customer_metrics.sql
│   │   └── marts/                 # Modelo dimensional final
│   │       ├── fact_orders.sql
│   │       ├── dim_customers.sql
│   │       ├── dim_products.sql
│   │       └── dim_campaigns.sql
│   ├── tests/                     # Tests de calidad
│   ├── macros/                    # Macros reutilizables
│   └── dbt_project.yml
├── airflow/                       # DAGs de orquestación
│   └── dags/
│       └── daily_elt_pipeline.py
├── quality/                       # Great Expectations
│   └── expectations/
├── infra/
│   └── terraform/                 # Redshift, S3, Airflow, IAM
├── docs/
│   ├── arquitectura.md
│   └── modelo_datos.md
├── .gitignore
├── requirements.txt
└── README.md
```

---

## dbt — Capas de Transformación

### Staging (limpieza)

```sql
-- models/staging/stg_orders.sql
with source as (
    select * from {{ source('raw', 'orders') }}
),

cleaned as (
    select
        order_id,
        customer_id,
        product_id,
        cast(order_date as date) as order_date,
        cast(amount as decimal(12,2)) as amount,
        cast(discount as decimal(12,2)) as discount,
        lower(trim(status)) as status,
        lower(trim(payment_method)) as payment_method,
        _loaded_at
    from source
    where order_id is not null
      and amount > 0
)

select * from cleaned
```

### Marts (modelo dimensional)

```sql
-- models/marts/fact_orders.sql
with orders as (
    select * from {{ ref('int_orders_enriched') }}
),

final as (
    select
        order_id,
        order_date,
        customer_id,
        product_id,
        campaign_id,
        amount,
        discount,
        amount - discount as net_amount,
        payment_method,
        status
    from orders
    where status != 'cancelled'
)

select * from final
```

---

## Airflow — DAG de Orquestación

```python
# airflow/dags/daily_elt_pipeline.py (simplificado)
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    "daily_elt_pipeline",
    default_args=default_args,
    schedule_interval="0 8 * * *",  # 08:00 UTC diario
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["elt", "dbt", "production"],
) as dag:

    extract_orders = PythonOperator(
        task_id="extract_orders",
        python_callable=extract_orders_fn,
    )

    extract_payments = PythonOperator(
        task_id="extract_payments",
        python_callable=extract_payments_fn,
    )

    extract_campaigns = PythonOperator(
        task_id="extract_campaigns",
        python_callable=extract_campaigns_fn,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/dbt && dbt run --target prod",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/dbt && dbt test --target prod",
    )

    # Dependencias
    [extract_orders, extract_payments, extract_campaigns] >> dbt_run >> dbt_test
```

---

## Tests de Calidad (dbt)

```yaml
# models/marts/schema.yml
models:
  - name: fact_orders
    description: "Tabla de hechos de órdenes"
    columns:
      - name: order_id
        tests:
          - unique
          - not_null
      - name: amount
        tests:
          - not_null
          - dbt_utils.accepted_range:
              min_value: 0
              max_value: 100000
      - name: status
        tests:
          - accepted_values:
              values: ['completed', 'pending', 'refunded']
      - name: customer_id
        tests:
          - not_null
          - relationships:
              to: ref('dim_customers')
              field: customer_id
```

---

## Métricas del Pipeline

| Métrica | Valor |
|---------|-------|
| Fuentes integradas | 3 (PostgreSQL, API, CSV) |
| Modelos dbt | 12 (staging + intermediate + marts) |
| Tests automatizados | 35+ |
| Tiempo de ejecución | ~8 min end-to-end |
| Freshness SLA | < 2 horas |
| Costo mensual | ~$200 (Redshift + Airflow) |

---

## Autora

**Daniela Chávez** — Data Engineer · dbt · Airflow · AWS
