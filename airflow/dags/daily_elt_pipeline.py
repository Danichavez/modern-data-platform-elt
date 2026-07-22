"""
DAG: Pipeline ELT Diario
Orquesta: Extracción → dbt run → dbt test → Alertas

Schedule: 08:00 UTC diario (después de cierre de operaciones)
SLA: Completado antes de 10:00 UTC
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup


# =====================================================
# CONFIGURACIÓN
# =====================================================

DBT_PROJECT_DIR = "/opt/dbt/modern_data_platform"
DBT_PROFILES_DIR = "/opt/dbt/profiles"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["data-alerts@company.com"],
    "sla": timedelta(hours=2),
}


# =====================================================
# FUNCIONES DE EXTRACCIÓN
# =====================================================

def extract_orders(**context):
    """Extrae órdenes nuevas desde PostgreSQL transaccional."""
    from extractors.extract_orders import run
    execution_date = context["ds"]
    result = run(execution_date=execution_date)
    print(f"Órdenes extraídas: {result['rows_loaded']}")
    return result


def extract_payments(**context):
    """Extrae pagos desde API del procesador."""
    from extractors.extract_payments import run
    execution_date = context["ds"]
    result = run(execution_date=execution_date)
    print(f"Pagos extraídos: {result['rows_loaded']}")
    return result


def extract_campaigns(**context):
    """Extrae campañas desde CSV en S3."""
    from extractors.extract_campaigns import run
    result = run()
    print(f"Campañas cargadas: {result['rows_loaded']}")
    return result


# =====================================================
# DAG
# =====================================================

with DAG(
    dag_id="daily_elt_pipeline",
    default_args=default_args,
    description="Pipeline ELT diario: fuentes → raw → staging → marts",
    schedule_interval="0 8 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["elt", "dbt", "production"],
) as dag:

    start = EmptyOperator(task_id="start")

    # --- EXTRACCIÓN (paralela) ---
    with TaskGroup("extraction") as extraction_group:
        task_orders = PythonOperator(
            task_id="extract_orders",
            python_callable=extract_orders,
        )
        task_payments = PythonOperator(
            task_id="extract_payments",
            python_callable=extract_payments,
        )
        task_campaigns = PythonOperator(
            task_id="extract_campaigns",
            python_callable=extract_campaigns,
        )

    # --- TRANSFORMACIÓN (dbt) ---
    with TaskGroup("transformation") as transform_group:
        dbt_run = BashOperator(
            task_id="dbt_run",
            bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR} --target prod",
        )
        dbt_test = BashOperator(
            task_id="dbt_test",
            bash_command=f"cd {DBT_PROJECT_DIR} && dbt test --profiles-dir {DBT_PROFILES_DIR} --target prod",
        )
        dbt_run >> dbt_test

    # --- DOCUMENTACIÓN ---
    dbt_docs = BashOperator(
        task_id="dbt_docs_generate",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt docs generate --profiles-dir {DBT_PROFILES_DIR} --target prod",
    )

    end = EmptyOperator(task_id="end")

    # --- DEPENDENCIAS ---
    start >> extraction_group >> transform_group >> dbt_docs >> end
