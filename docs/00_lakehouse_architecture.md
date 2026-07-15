# Arquitectura del Data Lakehouse (Medallion Architecture)

Este documento describe la arquitectura técnica del motor de procesamiento de datos desarrollado en Databricks (`spokedata-dbk`). El diseño sigue el patrón **Medallion Architecture** (Bronze, Silver, Gold) y utiliza un enfoque **Metadata-Driven** (dirigido por configuración) para estandarizar y automatizar la ingesta y transformación de datos a gran escala.

### Diagrama de Arquitectura

```mermaid
flowchart TD
    subgraph Fuentes ["Fuentes de Datos"]
        ADLS[("ADLS (Landing Zone)\nCSV, JSON, Parquet, Excel")]
    end

    subgraph Control ["Capa de Control y Metadatos (dl_config)"]
        direction TB
        Config[("Tablas de Configuración\n(bronze, silver, gold_config)")]
        State[("Tablas de Estado\n(pipeline_watermark, ingestion_history)")]
        Log[("Auditoría y Rechazos\n(pipeline_run_log, rejected_records)")]
    end

    subgraph Medallion ["Databricks Lakehouse (Medallion Architecture)"]
        direction LR
        
        Bronze[("Capa Bronze\n(Raw + Metadatos)")]
        Silver[("Capa Silver\n(Cleaned + Deduplicated)")]
        Gold[("Capa Gold\n(Business Value)")]
        
        ADLS -- "Databricks Auto Loader / Batch\n(10_ingest_landing_to_bronze.py)" --> Bronze
        Bronze -- "Transformación Incremental + DQ\n(20_transform_bronze_to_silver.py)" --> Silver
        Silver -- "Lógica SQL Dinámica\n(30_publish_silver_to_gold.py)" --> Gold
    end

    Config -.-> |"Parametriza y dirige\nla ejecución"| Medallion
    Medallion -.-> |"Lee/Actualiza\nmarcas de agua"| State
    Medallion -.-> |"Registra ejecución\ny reglas DQ"| Log
```

## 1. Tablas de Configuración y Control (Infraestructura)
La base del enfoque "Metadata-Driven" reside en una serie de tablas de control. El script `src/engine/00_provision_infrastructure.py` se encarga de crear y evolucionar el esquema de estas tablas usando la API de DeltaTable (Self-Healing DDLs) en el esquema operativo (ej. `bronze.dl_config`).

### Tablas de Configuración
Define cómo deben procesarse los datos. Se pueblan a partir de archivos YAML locales mediante el script `src/engine/01_sync_yaml_configs.py`, el cual sincroniza las configuraciones con las tablas:
- `bronze_config`: Orígenes de datos, formato de archivos en Landing, rutas, y configuración de esquemas.
- `silver_config`: Tablas origen de Bronze, claves primarias (`pk_cols`), reglas de calidad de datos (`dq_rules`), renombre y casteo de columnas.
- `gold_config`: Queries SQL completos (`full_query_sql`) de negocio, modelo de carga (`overwrite`, `merge`, `append`) y claves de agrupamiento (`cluster_cols`).

### Tablas de Estado y Auditoría
Llevan la trazabilidad y métricas del framework:
- `pipeline_watermark`: Mantiene el estado incremental (marcas de agua) para saber hasta qué punto se leyeron los datos y asegurar procesamientos "Exactamente una vez" (Exactly-Once).
- `pipeline_run_log`: Historial completo de ejecuciones. Registra estado, duración, filas leídas, escritas y errores capturados.
- `ingestion_history`: Control particular de archivos procesados, utilizado específicamente para gestionar ingestas de archivos de lotes (ej. Excel).
- `rejected_records`: Almacena todos los registros descartados durante el proceso debido a reglas de calidad de los datos (DQ).

---

## 2. Motor de Procesamiento (Scripts Core)
Ubicados en `src/engine/*.py`, orquestan el movimiento de datos a lo largo de las capas (pipelines):

### 2.1 Ingesta a Bronze (`10_ingest_landing_to_bronze.py`)
- **Propósito**: Mover los datos crudos desde *Landing* (Data Lake) hacia *Bronze* en formato Delta, manteniendo el esquema original intacto y agregando metadatos de trazabilidad.
- **Lógica**:
  - Lee las tablas activas de `bronze_config`.
  - Para `csv`, `json`, `parquet`, o `avro`, hace uso de **Databricks Auto Loader** (`cloudFiles`) con evolución de esquemas, optimizando la lectura en streaming.
  - Para `excel` implementa un lector en modo Batch personalizado basándose en el registro de `ingestion_history` para evitar reprocesamientos.
  - Normaliza los nombres de columnas (eliminando caracteres inválidos en Delta) e inyecta obligatoriamente columnas de linaje: `_source_file`, `_process_date`, `_ingest_ts`, `_source_system`, entre otras.

### 2.2 Transformación a Silver (`20_transform_bronze_to_silver.py`)
- **Propósito**: Limpiar, deduplicar y estandarizar los datos, consolidándolos en una *Single Source of Truth* (SSOT).
- **Lógica**:
  - Realiza lecturas **incrementales** desde Bronze basándose en la marca de tiempo de `pipeline_watermark`.
  - Ejecuta transformaciones modulares definidas en `silver_config`: renombramiento, casteos (ej. `STRING` a `TIMESTAMP`) y aplanado de estructuras anidadas complejas (Structs/Arrays).
  - Evalúa reglas de validación (como `NOT NULL`), aislando los errores en `rejected_records`.
  - Garantiza unicidad ejecutando una deduplicación basada en claves primarias (`pk_cols`).
  - Actualiza de forma segura el watermark solo después del *commit* exitoso a la tabla Silver destino.

### 2.3 Publicación a Gold (`30_publish_silver_to_gold.py`)
- **Propósito**: Exponer modelos de datos dimensionales o planos orientados completamente al consumidor final (Casos de Uso, Reportes Power BI, Modelos Analíticos).
- **Lógica**:
  - Lee la configuración en `gold_config`.
  - Construye y ejecuta dinámicamente el código SQL de la columna `full_query_sql` con referencias a las tablas Silver subyacentes.
  - Determina la modalidad de escritura según `load_mode`:
    - `overwrite`: Útil para dimensiones pequeñas o instantáneas (Snapshots) que requieren una recreación completa.
    - `append`: Útil para tablas transaccionales en las que el historial nunca muta.
    - `merge`: Utiliza las `pk_cols` para realizar inserciones o actualizaciones granulares de manera idempotente (UPSERT).

---

## 3. Dependencias del Motor (Módulos Base / `src/lib/`)
Los notebooks del motor orquestan el proceso, pero delegan la complejidad técnica en librerías Python (`.py`) dentro de `src/lib/`. Esta arquitectura facilita la modularidad, mantenibilidad y el *testing unitario*:

* **`bronze_transforms.py`**: Funciones core para la capa Bronze, encargadas de homogeneizar los DataFrames origen, normalizar strings, resolver duplicados nominales y añadir columnas técnicas con variables del sistema.
* **`silver_transforms.py`**: Motor pesado de transformaciones. Contiene algoritmos recursivos para desanidar (flatten) esquemas anidados JSON complejos a relacional, mapeos dinámicos, aplicación de reglas de calidad y ejecución del Upsert/Merge hacia Silver.
* **`incremental_state.py`**: Aislamiento de la lógica encargada de consultar la base de datos de control para encontrar, asegurar y escribir los estados (Watermarks).
* **`log_utils.py`**: Estructuras y Wrappers para estandarizar cómo Databricks hace login en `pipeline_run_log`, incluyendo control exhaustivo de excepciones y trazas.
* **`env_utils.py` y `common.py`**: Utilidades transversales para resolver dinámicamente nombres de catálogos en entornos (dev, pre, prod) mediante Unity Catalog, chequeos de existencia de directorios o tablas, etc.
