# Caso de Uso: Proyecto VIGIA (Ingesta desde SAP BW)

Este documento describe la arquitectura de integración y el flujo de datos para el proyecto **VIGIA**, enfocado en la extracción de información desde **SAP BW**, su ingesta hacia la capa *Landing*, y su posterior procesamiento en el Data Lakehouse.

## Diagrama de Arquitectura Global (VIGIA)

El siguiente diagrama ilustra cómo los pipelines de Azure Data Factory (ADF) extraen los datos de SAP BW y los dejan en la zona Landing (ADLS), para que luego el motor Metadata-Driven de Databricks (Medallion Architecture) procese los datos hasta la capa de negocio.

```mermaid
flowchart TD
    subgraph SAP ["Sistema Origen"]
        Cubes[(SAP BW Cubes\ne.g., ZPSREPL1)]
    end

    subgraph ADF ["Azure Data Factory (Patrón Master/Worker)"]
        direction TB
        MasterDim[pl_sapbw_ingest_master_dim] --> WorkerDim[pl_sapbw_ingest_worker_dim]
        MasterWeekly[pl_sapbw_ingest_master_fact_weekly] --> WorkerWeekly[pl_sapbw_ingest_worker_fact_weekly]
        MasterMonthly[pl_sapbw_ingest_master_fact_monthly] --> WorkerMonthly[pl_sapbw_ingest_worker_fact_monthly]
        MasterKey[pl_sapbw_ingest_master_fact_key] --> WorkerKey[pl_sapbw_ingest_worker_fact_key]
        
        Workers((Workers construyendo\nQueries MDX dinámicos))
        WorkerDim -.-> Workers
        WorkerWeekly -.-> Workers
        WorkerMonthly -.-> Workers
        WorkerKey -.-> Workers
    end

    subgraph Landing ["ADLS Gen2"]
        CSV[("Landing Zone\n/sap_bw/{cube}/...\nArchivos CSV particionados")]
    end

    subgraph Databricks ["Databricks Lakehouse (Medallion)"]
        direction LR
        Bronze[("Bronze Layer\n(Raw + Metadatos)")]
        Silver[("Silver Layer\n(Limpio y Deduplicado)")]
        Gold[("Gold Layer\n(Kpis VIGIA)")]
        
        Bronze -- "Transformación Incremental" --> Silver
        Silver -- "Lógica SQL de Negocio" --> Gold
    end

    Cubes -. "Extracción vía OData/MDX" .-> Workers
    Workers -. "Copy Activity (Flatten)" .-> CSV
    CSV -. "Auto Loader (cloudFiles)\n10_ingest_landing_to_bronze" .-> Bronze
```

---

## 1. Fase de Extracción: Azure Data Factory (Landing)

Para mitigar el volumen de datos y optimizar los tiempos de extracción desde SAP BW, se ha implementado un patrón **Master-Worker** en Azure Data Factory. 

### Pipelines Maestros (Orquestadores)
Los pipelines maestros reciben una configuración JSON (generalmente embebida como parámetro por defecto o leída de un archivo) que contiene la lista de cubos SAP (ej. `ZPSREPL1/ZPSREPL1_002_SF`) y sus dimensiones o métricas a extraer. Luego, usan una actividad `ForEach` para iterar e invocar a los *Workers* en paralelo:
*   `pl_sapbw_ingest_master_dim.json`: Orquesta la extracción de **Dimensiones** maestras.
*   `pl_sapbw_ingest_master_fact_key.json`: Orquesta la extracción de **Hechos (Facts)** particionados o filtrados por claves específicas.
*   `pl_sapbw_ingest_master_fact_monthly.json`: Orquesta la extracción de **Hechos con granularidad mensual**.
*   `pl_sapbw_ingest_master_fact_weekly.json`: Orquesta la extracción de **Hechos con granularidad semanal**.

### Pipelines Trabajadores (Workers)
Los pipelines trabajadores son los encargados de ejecutar la actividad pesada de copia (`Copy Activity`):
*   `pl_sapbw_ingest_worker_dim.json`
*   `pl_sapbw_ingest_worker_fact_key.json`
*   `pl_sapbw_ingest_worker_fact_monthly.json`
*   `pl_sapbw_ingest_worker_fact_weekly.json`

**Mecánica del Worker:**
1.  **Construcción de Query:** Generan consultas **MDX** (Multidimensional Expressions) dinámicamente usando las variables del bucle. Por ejemplo, solicitan atributos específicos de las dimensiones: `CHILDREN_CARDINALITY, DESCRIPTION, LEVEL_NUMBER...`.
2.  **Extracción y Escritura:** Conectan a SAP BW, extraen los datos y los guardan en Azure Data Lake Storage (ADLS) en formato `.csv` delimitado, asegurando una jerarquía aplanada (`FlattenHierarchy`).
3.  **Particionamiento en Landing:** Los archivos generados se guardan bajo una estructura de directorios fuertemente particionada por fecha de extracción para evitar cuellos de botella:
    `sap_bw/<nombre_cubo>/master_data/<dimension>/year=YYYY/month=MM/day=DD/<archivo_generado>.csv`

---

## 2. Fase de Procesamiento: Databricks Lakehouse

Una vez que ADF ha depositado los archivos `.csv` en la zona *Landing*, el control pasa al motor de procesamiento de Databricks, siguiendo estrictamente los flujos definidos en el documento `lakehouse_architecture.md`.

*   **Ingesta a Bronze (`10_ingest_landing_to_bronze.py`):**
    Utilizando **Databricks Auto Loader** (`cloudFiles`), el framework lee continuamente los nuevos archivos `.csv` generados por los workers de ADF de forma incremental. Se añaden las columnas técnicas de linaje (`_source_file`, `_ingest_ts`) y se guardan como tablas Delta en la capa Bronze.

*   **Transformación a Silver (`20_transform_bronze_to_silver.py`):**
    Los datos en crudo de SAP BW se someten a las reglas configuradas en `silver_config`. Se aplican renombres de campos técnicos de SAP a nombres legibles por negocio, se realizan casteos de fechas/números, y se ejecuta la deduplicación (UPSERT) basada en marcas de agua para asegurar un histórico veraz (Single Source of Truth).

*   **Publicación a Gold (`30_publish_silver_to_gold.py`):**
    Finalmente, los datos unificados en Silver se combinan mediante consultas SQL puras (definidas en `gold_config`) para construir los Modelos Dimensionales, Tablones y KPIs específicos requeridos por el **Proyecto VIGIA**, listos para ser consumidos por herramientas de visualización como Power BI.

---

## 3. Runbook Operativo y Troubleshooting

Esta sección detalla cómo operar las ingestas diarias y resolver problemas en caso de fallos, consolidando la información técnica de los pipelines de ADF.

### 3.1 Parámetros de Ejecución (ADF)
Los pipelines *Worker* de Azure Data Factory implementan la lógica de rangos temporales mediante una actividad `Switch` sobre el parámetro `p_run_mode`:

- **Carga Incremental (`incremental`)**:
  - Parámetros clave: `p_reprocess_days` o `p_reprocess_months` (según la granularidad del pipeline).
  - Comportamiento: El pipeline calcula automáticamente el inicio basándose en `TriggerTime` menos el factor de reproceso, y procesa los deltas hasta el periodo actual.
- **Recarga Histórica (Backfill) (`historico`)**:
  - Parámetros clave: Rango explícito como `p_start_date`/`p_end_date` o `p_start_month`/`p_end_month`.
  - Comportamiento: El pipeline itera (vía un bucle `Until`) periodo por periodo entre ambos límites, construyendo la consulta MDX para cada iteración y depositando los datos en Landing. *Atención: Al ser secuencial, un backfill extenso puede tardar varias horas.*

### 3.2 Manejo de Periodos sin Datos (Empty Dates/Months)
En ocasiones, la extracción vía MDX desde SAP BW para un periodo particular no devuelve registros.
- Los pipelines de ADF detectan esta condición evaluando si `activity('cp_sapbw_fact_landing').output.rowsCopied == 0`.
- Si esto ocurre, el periodo se agrega a una lista (`v_empty_dates` o `v_empty_months`) mediante una actividad `AppendVariable`.
- El pipeline no falla por esta condición, sino que deja expuesta la variable de matriz (Array) al finalizar el proceso para facilitar el diagnóstico (por ejemplo, confirmar inactividad en fines de semana o huecos contables).

### 3.3 Idempotencia y Re-ejecución
- **Fase ADF (Landing):** Si un pipeline de ADF falla a la mitad, puede re-lanzarse con seguridad. ADF siempre escribe archivos físicos nuevos con sufijos GUID (`<cube>_<date>_<timestamp>_<guid>.csv`), por lo que nunca sobrescribe ni corrompe parcialmente archivos previos.
- **Fase Databricks (Silver):** Databricks maneja la idempotencia mediante *Watermarks* y *Merge/Upserts*. Si ADF extrae el mismo día dos veces, el job de Databricks de la capa Silver (`20_transform...`) deduplicará los registros, manteniendo siempre la versión más reciente según el tiempo de ingesta (`_ingest_ts`).

### 3.4 Diagnóstico de Fallos Comunes
1. **Fallo en Extracción MDX (ADF):** Verificar en el monitor de Azure Data Factory la salida de la *Copy Activity*. A menudo ocurre por saturación del servidor SAP BW durante backfills intensos o por *timeouts* si la consulta MDX es demasiado pesada.
2. **Rechazos de Calidad (Databricks):** Si los datos de SAP BW constan como extraídos pero faltan en los reportes (Gold), revisar la tabla operativa `rejected_records` en Databricks. Allí se almacenan todas las violaciones de las `dq_rules` configuradas en la capa Silver (ej. campos de clave primaria nulos o formatos inválidos).
