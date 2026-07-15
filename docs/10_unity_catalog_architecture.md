# Arquitectura de Unity Catalog (Databricks)

A continuación se detalla la topología de catálogos, esquemas y entidades recomendada para gobernar el Data Lake siguiendo las mejores prácticas de la *Medallion Architecture* separando el plano operativo (Ops) del plano de datos (Data).

El ejemplo a continuación ilustra la estructura para el entorno de desarrollo (`desa_`):

```text
📦 desa_landing (Catalog) -> [Área de aterrizaje exclusivo para ingesta de archivos externos]
 ┣ 📂 factiva (Schema) -> [Esquema agrupador por sistema origen]
 ┃ ┗ 🗂️ raw_files (Volume) -> [Directorio administrado donde caen los JSON/CSV crudos]

📦 desa_ops (Catalog) -> [Plano de control y gobierno de la plataforma de datos]
 ┣ 📂 pipeline_config (Schema) -> [Reglas de metadatos y diccionarios que controlan el framework]
 ┃ ┣ 📜 bronze_config -> [Parámetros de ingesta (Paths, formatos, checkpoints)]
 ┃ ┣ 📜 data_dictionary -> [Diccionario centralizado de columnas y descripciones]
 ┃ ┣ 📜 silver_config -> [Reglas de calidad, transformaciones y mapeo para estructurar el dato]
 ┃ ┗ 📜 gold_config -> [Queries de agregación y modelado dimensional]
 ┣ 📂 audit (Schema) -> [Registros de ejecución, métricas operativas y watermark incrementales]
 ┃ ┣ 📜 ingestion_history -> [Registro de archivos procesados para evitar cargas duplicadas]
 ┃ ┣ 📜 pipeline_watermark -> [Estado e incrementos (watermark) de cada pipeline]
 ┃ ┗ 📜 pipeline_run_log -> [Log de auditoría de cada ejecución (éxitos, fallos, filas afectadas)]

📦 desa_bronze (Catalog) -> [Almacenamiento a largo plazo de datos crudos inmutables]
 ┣ 📂 factiva (Schema) -> [Esquema por sistema origen / Tablas Delta idénticas al origen]
 ┗ 📂 quarantine (Schema) -> [Área de aislamiento para registros problemáticos]
   ┗ 📜 rejected_records -> [Registros que fallaron reglas de Data Quality y su motivo]

📦 desa_silver (Catalog) -> [Datos limpios, tipados, estandarizados y deduplicados]
 ┗ 📂 compliance (Schema) -> [Esquema agrupador por Dominio de Negocio]

📦 desa_gold (Catalog) -> [Productos de datos finales listos para consumo (BI/Analítica)]
 ┗ 📂 cdu_compliance (Schema) -> [Esquema agrupador por Caso de Uso Analítico o Data Mart]
```

> ⚠️ **ADVERTENCIA: Consideraciones para Producción**
> En los entornos productivos, el prefijo `desa_` será reemplazado por `prod_` (o `pre_` para preproducción), garantizando un aislamiento total de los entornos a nivel de Unity Catalog.
