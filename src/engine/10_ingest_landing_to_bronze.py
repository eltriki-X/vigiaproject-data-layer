# Databricks notebook source
# Solo para ejecución manual sin job
%pip install pyyaml

# COMMAND ----------

import sys
import os
from typing import List
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), '..')))

import re
import uuid
import yaml
from collections import defaultdict
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from pyspark.sql import DataFrame # importar para funcion que lee Excel
from lib.log_utils import get_logger, log_run
from lib.env_utils import resolve_env_catalog
from lib.bronze_transforms import (
    validate_source_columns_before_pipeline_metadata,
    normalize_columns_unique,
    print_column_mapping,
    add_common_metadata,
    upsert_ingestion_history,
    extract_process_date_from_path
)
logger = get_logger("pipeline")
_ = logger

# COMMAND ----------

# PARÁMETROS / CONFIGURACIÓN
FAIL_ON_DUPLICATE_NORMALIZED_COLUMNS = True
TECHNICAL_PREFIX = "_"
EXCEL_READER_FORMAT = "excel"  # Ajustar si tu cluster usa otro conector, p. ej. com.crealytics.spark.excel
MAX_ALLOWED_ERRORS = 3 # Circuit breaker

RESERVED_TECHNICAL_COLUMNS = {
    "_source_file",
    "_process_date",
    "_ingest_ts",
    "_bronze_table",
    "_source_system",
    "_object_name",
}

# Widgets
try:
    dbutils.widgets.text("catalog_ops", "bronze")
    dbutils.widgets.text("config_schema", "dl_config")
    dbutils.widgets.text("source_system_filter", "")
    dbutils.widgets.text("object_filter", "")
    dbutils.widgets.text("target_table_filter", "")
    dbutils.widgets.text("schedule_group", "")
except NameError:
    pass

catalog_ops = dbutils.widgets.get("catalog_ops") if 'dbutils' in globals() else 'ops'
config_schema = dbutils.widgets.get("config_schema") if 'dbutils' in globals() else 'dl_config'
source_system_filter = dbutils.widgets.get("source_system_filter") if 'dbutils' in globals() else ''
object_filter = dbutils.widgets.get("object_filter") if 'dbutils' in globals() else ''
target_table_filter = dbutils.widgets.get("target_table_filter") if 'dbutils' in globals() else ''
schedule_group = dbutils.widgets.get("schedule_group") if 'dbutils' in globals() else ''

# COMMAND ----------

# CARGA DE CONFIGURACIÓN
config_df = spark.table(f"{catalog_ops}.{config_schema}.bronze_config").filter("active = true")

if schedule_group:
    config_df = config_df.filter(F.array_contains(F.col("schedule_groups"), F.lit(schedule_group)))

if source_system_filter:
    sys_list = [x.strip() for x in source_system_filter.split(",")]
    config_df = config_df.filter(F.col("source_system").isin(sys_list))

if object_filter:
    obj_list = [x.strip() for x in object_filter.split(",")]
    config_df = config_df.filter(F.col("object_name").isin(obj_list))

if target_table_filter:
    target_list = [x.strip() for x in target_table_filter.split(",")]
    config_df = config_df.filter(F.col("target_table").isin(target_list))

configs = [r.asDict() for r in config_df.collect()]
logger.info(f"Configuraciones activas encontradas: {len(configs)}")

# COMMAND ----------

# NORMALIZACIÓN DE COLUMNAS

def list_all_files_recursively(path):
    files = []
    stack = [path]

    while stack:
        current_path = stack.pop()
        try:
            items = dbutils.fs.ls(current_path)
        except Exception as e:
            logger.warning(f"No se pudo listar {current_path}: {e}")
            continue

        for item in items:
            if item.isDir():
                stack.append(item.path)
            else:
                files.append((item.path, item.modificationTime))

    return files

# COMMAND ----------

# PROCESAMIENTO STREAMING
def process_parquet_or_csv(cfg, run_id: str, run_log_table: str):
    fmt = cfg["file_format"].lower()
    bronze_table = cfg["target_table"]
    source_path = cfg["source_path"]
    checkpoint_path = cfg["checkpoint_path"]
    schema_location = cfg["schema_path"]
    domain = cfg.get("source_system")
    object_name = cfg.get("object_name")

    logger.info("Procesando Auto Loader", extra={
        "domain": domain, 
        "object_name": object_name, 
        "formato": fmt, 
        "tabla": bronze_table,
        "source_path": source_path,
        "checkpoint_path": checkpoint_path,
        "schema_location": schema_location
    })
    
    log_run(run_log_table, run_id, "ingest_landing_to_bronze", "bronze", "file_metadata", domain, object_name, source_path, bronze_table, bronze_table, "RUNNING")

    reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    )

    if fmt == "csv":
        reader = (
            reader
            .option("header", "true")
            .option("cloudFiles.inferColumnTypes", "false")
        )

    if fmt == "json":
        reader = (
            reader
            .option("multiline", "false")
            .option("cloudFiles.inferColumnTypes", "true")
        )

    df = reader.load(source_path)

    validate_source_columns_before_pipeline_metadata(df.columns, RESERVED_TECHNICAL_COLUMNS, FAIL_ON_DUPLICATE_NORMALIZED_COLUMNS)

    df, mapping = normalize_columns_unique(df)
    print_column_mapping(mapping, title=f"Mapeo de columnas - {bronze_table}")

    if "process_date" in df.columns:
        df = df.withColumnRenamed("process_date", "_process_date")
    else:
        df = df.withColumn("_process_date", extract_process_date_from_path("_metadata.file_path"))
    df = df.withColumn("_source_file", F.col("_metadata.file_path"))
    
    if "_metadata" in [f.name for f in df.schema.fields]:
        df = df.withColumn("_file_modification_time", F.col("_metadata.file_modification_time"))
        
    df = add_common_metadata(df, bronze_table, domain, object_name)

    query = (
        df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(bronze_table)
    )

    query.awaitTermination()
    
    logger.info(f"Streaming batch completado para {bronze_table}. id={query.id}")
    log_run(run_log_table, run_id, "ingest_landing_to_bronze", "bronze", "file_metadata", domain, object_name, source_path, bronze_table, bronze_table, "SUCCESS")

# COMMAND ----------

# PROCESAMIENTO EXCEL BATCH
def tree_reduce_union(dfs: List[DataFrame]) -> DataFrame:
    """
    Une DataFrames en forma de árbol binario para evitar OOMs y cuellos de botella
    en el optimizador Catalyst cuando hay muchos archivos.
    """
    if not dfs:
        raise ValueError("No hay DataFrames para unir")
    while len(dfs) > 1:
        next_level = []
        for i in range(0, len(dfs), 2):
            if i + 1 < len(dfs):
                next_level.append(dfs[i].unionByName(dfs[i+1], allowMissingColumns=True))
            else:
                next_level.append(dfs[i])
        dfs = next_level
    return dfs[0]

def process_excel_batch(cfg, run_id: str, run_log_table: str):
    bronze_table = cfg["target_table"]
    source_path = cfg["source_path"]
    domain = cfg.get("source_system")
    object_name = cfg.get("object_name")

    logger.info("Procesando Excel/JSON_multiline Custom Reader", extra={
        "domain": domain, 
        "object_name": object_name, 
        "formato": "excel", 
        "tabla": bronze_table,
        "source_path": source_path,
    })
    
    log_run(run_log_table, run_id, "ingest_landing_to_bronze", "bronze", "file_metadata", domain, object_name, source_path, bronze_table, bronze_table, "RUNNING")

    processed = (
        spark.table(f"{catalog_ops}.{config_schema}.ingestion_history")
        .filter(F.col("target_table") == bronze_table)
        .select("file_path", F.unix_timestamp("file_modification_time").alias("mod_ts"))
    )
    processed_files = {r["file_path"]: r["mod_ts"] for r in processed.collect()}

    all_files = list_all_files_recursively(source_path)
    excel_files = [
        (p, m)
        for p, m in all_files
        if p.lower().endswith(".xlsx") or p.lower().endswith(".xls")
    ]
    
    pending = []
    for p, m_ms in excel_files:
        m_sec = m_ms / 1000.0
        if p not in processed_files or processed_files[p] < m_sec:
            pending.append((p, m_ms))

    if not pending:
        logger.info(f"No hay ficheros Excel pendientes para {bronze_table}")
        log_run(run_log_table, run_id, "ingest_landing_to_bronze", "bronze", "file_metadata", domain, object_name, source_path, bronze_table, bronze_table, "SUCCESS_NO_DATA")
        return

    logger.info(f"Ficheros Excel pendientes: {len(pending)}")
    dfs = []

    for file_path, modification_ms in pending:
        logger.info(f"Leyendo Excel: {file_path}")

        df = (
            spark.read
            .format(EXCEL_READER_FORMAT)
            .option("headerRows", "1")
            .load(file_path)
        )

        validate_source_columns_before_pipeline_metadata(df.columns, RESERVED_TECHNICAL_COLUMNS, FAIL_ON_DUPLICATE_NORMALIZED_COLUMNS)

        df, mapping = normalize_columns_unique(df)
        print_column_mapping(mapping, title=f"Mapeo de columnas - {file_path}")

        df = df.withColumn("_source_file", F.lit(file_path))
        df = df.withColumn("_process_date", extract_process_date_from_path("_source_file"))
        df = df.withColumn("_file_modification_time", F.lit(modification_ms / 1000).cast("timestamp"))
        df = add_common_metadata(df, bronze_table, domain, object_name)
        dfs.append(df)

    union_df = tree_reduce_union(dfs)

    # Validación final de unicidad antes de escribir
    final_cols = union_df.columns
    if len(set(final_cols)) != len(final_cols):
        raise ValueError(f"Existen columnas duplicadas en el DataFrame final antes de escribir en {bronze_table}: {final_cols}")

    # Deduplicación inter-fichero (ignorando columnas técnicas como _source_file que difieren entre ficheros)
    business_cols = [c for c in union_df.columns if not c.startswith("_")]
    
    # Eliminar "filas fantasma" que están vacías en todas sus columnas de negocio
    union_df = union_df.dropna(how="all", subset=business_cols)
    
    union_count_before = union_df.count()
    union_df = union_df.dropDuplicates(subset=business_cols)
    union_count_after = union_df.count()
    if union_count_before > union_count_after:
        logger.warning(f"Se eliminaron {union_count_before - union_count_after} filas duplicadas inter-fichero Excel antes de insertar en {bronze_table}")

    union_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(bronze_table)
    logger.info(f"Escritura completada en {bronze_table} con mergeSchema activado")

    files_df = (
        spark.createDataFrame(pending, ["file_path", "file_modification_time_ms"])
        .withColumn(
            "file_modification_time",
            (F.col("file_modification_time_ms") / 1000).cast("timestamp")
        )
    )
    upsert_ingestion_history(spark, catalog_ops, config_schema, bronze_table, files_df)
    
    log_run(run_log_table, run_id, "ingest_landing_to_bronze", "bronze", "file_metadata", domain, object_name, source_path, bronze_table, bronze_table, "SUCCESS", files_read=len(pending))

# COMMAND ----------

# ORQUESTACIÓN
run_log_table = f"{catalog_ops}.{config_schema}.pipeline_run_log"
errors_count = 0

if not configs:
    logger.warning("No se encontraron configuraciones activas para procesar.")
else:
    for cfg in configs:
        fmt = cfg["file_format"].lower()
        run_id = str(uuid.uuid4())
        try:
            if fmt in ("parquet", "csv", "json", "avro"):
                process_parquet_or_csv(cfg, run_id, run_log_table)
            elif fmt in ("excel", "xlsx", "xls"):
                process_excel_batch(cfg, run_id, run_log_table)
            else:
                raise ValueError(f"Formato no soportado: {fmt}")
        except Exception as e:
            errors_count += 1
            logger.error(f"Error procesando domain={cfg.get('source_system')} object_name={cfg.get('object_name')} tabla={cfg.get('target_table')}: {e}")
            log_run(run_log_table, run_id, "ingest_landing_to_bronze", "bronze", "file_metadata", cfg.get('source_system'), cfg.get('object_name'), cfg.get('source_path', ''), cfg.get('target_table', ''), cfg.get('target_table', ''), "FAILED", error_message=str(e)[:4000])
            if errors_count >= MAX_ALLOWED_ERRORS:
                raise RuntimeError(f"Circuit breaker activado: se alcanzó el límite de {MAX_ALLOWED_ERRORS} errores consecutivos en Bronze.") from e

logger.info("Proceso finalizado.")
