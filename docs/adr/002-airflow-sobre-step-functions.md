# ADR-002: Airflow sobre Step Functions para orquestación

## Estado
Aceptado

## Contexto

Necesitamos orquestar: extractores Python + dbt run + dbt test + alertas. Las opciones son:
- AWS Step Functions (serverless, nativo AWS)
- Apache Airflow (open source, MWAA en AWS)

## Decisión

Usar **Airflow** (MWAA o self-hosted) para orquestación del pipeline ELT.

## Razones

| Criterio | Step Functions | Airflow |
|----------|---------------|---------|
| Visibilidad del DAG | JSON/ASL (difícil de leer) | Python + UI gráfica |
| Integración con dbt | Requiere Lambda wrapper | BashOperator directo |
| Scheduling + catchup | Básico (EventBridge) | Nativo + backfill |
| Alertas y SLA | Manual (SNS) | Nativo (email, Slack) |
| Comunidad/plugins | Limitado | 1000+ providers |
| Costo | ~$0/mes (serverless) | $200-400K CLP/mes (MWAA) |
| Vendor lock-in | Alto (AWS nativo) | Bajo (portable) |

## Consecuencias

- **Positivo**: UI para monitorear ejecuciones sin ir a CloudWatch
- **Positivo**: dbt + Airflow es el stack estándar de la industria (empleabilidad)
- **Positivo**: Backfill nativo para reprocesar fechas históricas
- **Negativo**: Costo fijo mensual (MWAA ~$200K CLP/mes mínimo)
- **Negativo**: Más infra que mantener vs Step Functions serverless

## Cuándo usar Step Functions en vez de Airflow

- Pipelines simples (< 5 pasos secuenciales) → Step Functions
- Sin dbt involucrado → Step Functions
- Presupuesto muy ajustado → Step Functions
- Pipeline complejo con dbt + múltiples fuentes + backfill → Airflow
