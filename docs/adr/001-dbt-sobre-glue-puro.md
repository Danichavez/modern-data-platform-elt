# ADR-001: dbt sobre Glue PySpark puro para transformaciones

## Estado
Aceptado

## Contexto

Necesitamos transformar datos crudos (staging) en un modelo dimensional (marts). Las opciones son:
- AWS Glue con PySpark (código Python)
- dbt (SQL declarativo + tests + docs)

## Decisión

Usar **dbt** para toda la capa de transformación (staging → intermediate → marts).

## Razones

| Criterio | Glue PySpark | dbt |
|----------|-------------|-----|
| Curva de aprendizaje equipo BI | Alta (Python) | Baja (SQL) |
| Testing integrado | Manual | Nativo (schema.yml) |
| Documentación | Manual | Auto-generada (dbt docs) |
| Lineage | No incluido | Incluido |
| Costo de ejecución | DPU por minuto | Solo tiempo de query (Redshift) |
| Modularidad | Archivos .py sueltos | Refs + materializations |

## Consecuencias

- **Positivo**: Analistas pueden contribuir modelos sin saber Python
- **Positivo**: Tests y docs como ciudadanos de primera clase
- **Positivo**: Costo menor (no paga DPUs de Glue para transformar)
- **Negativo**: Requiere Redshift/warehouse que ejecute SQL
- **Negativo**: Transformaciones muy complejas (ML, matrices) siguen necesitando PySpark

## Cuándo usar Glue en vez de dbt

- Extracción de fuentes externas (APIs, JDBC) → Glue
- Transformaciones con lógica Python compleja → Glue
- Todo lo demás (limpieza, joins, agregaciones, modelado) → dbt
