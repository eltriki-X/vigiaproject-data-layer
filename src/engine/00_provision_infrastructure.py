# Databricks notebook source
import sys
import os
from pathlib import Path
from pyspark.sql import types as T
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# Añadir 'src' al path
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), '..')))
from lib.log_utils import get_logger

logger = get_logger("provision_infra")

# COMMAND ----------

# Widgets
try:
    dbutils.widgets.text("catalog_ops", "bronze")
    dbutils.widgets.text("config_schema", "dl_config")
except NameError:
    pass

catalog_ops = dbutils.widgets.get("catalog_ops") if 'dbutils' in globals() else 'bronze'
config_schema = dbutils.widgets.get("config_schema") if 'dbutils' in globals() else 'dl_config'

# COMMAND ----------

# 1. DELTA TABLE BUILDER API (Self-Healing DDLs)
logger.info("Asegurando tablas de configuración base e infraestructura de control (DeltaTable API)...")

def ensure_table(table_name, columns):
    """
    Crea la tabla si no existe, o añade columnas faltantes (Schema Evolution)
    """
    builder = DeltaTable.createIfNotExists(spark).tableName(table_name)
    for col_name, col_type in columns:
        builder.addColumn(col_name, col_type)
    builder.execute()

    # B12: Evolución de esquema (añadir columnas nuevas a tabla existente)
    try:
        existing_cols = {f.name for f in spark.table(table_name).schema.fields}
        for col_name, col_type in columns:
            if col_name not in existing_cols:
                logger.info(f"Añadiendo columna {col_name} ({col_type}) a {table_name}...")
                spark.sql(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_type}")
    except Exception as e:
        logger.warning(f"No se pudo evolucionar el esquema de {table_name}: {e}")

ensure_table(f"{catalog_ops}.{config_schema}.bronze_config", [
    ("source_system", "STRING"),
    ("object_name", "STRING"),
    ("source_path", "STRING"),
    ("file_format", "STRING"),
    ("target_table", "STRING"),
    ("checkpoint_path", "STRING"),
    ("checkpoint_name", "STRING"),
    ("schema_path", "STRING"),
    ("active", "BOOLEAN"),
    ("schedule_groups", "ARRAY<STRING>"),
    ("created_at", "TIMESTAMP"),
    ("updated_at", "TIMESTAMP")
])

ensure_table(f"{catalog_ops}.{config_schema}.silver_config", [
    ("domain_name", "STRING"),
    ("object_name", "STRING"),
    ("source_table", "STRING"),
    ("target_table", "STRING"),
    ("pk_cols", "STRING"),
    ("dedupe_order_expr", "STRING"),
    ("rename_map_json", "STRING"),
    ("cast_map_json", "STRING"),
    ("dq_rules_json", "STRING"),
    ("active", "BOOLEAN"),
    ("schedule_groups", "ARRAY<STRING>"),
    ("created_at", "TIMESTAMP"),
    ("updated_at", "TIMESTAMP"),
    ("struct_column", "STRING"),
    ("table_type", "STRING"),
    ("cluster_cols", "STRING"),
    ("description", "STRING")
])

ensure_table(f"{catalog_ops}.{config_schema}.gold_config", [
    ("use_case", "STRING"),
    ("object_name", "STRING"),
    ("target_table", "STRING"),
    ("full_query_sql", "STRING"),
    ("active", "BOOLEAN"),
    ("schedule_groups", "ARRAY<STRING>"),
    ("created_at", "TIMESTAMP"),
    ("updated_at", "TIMESTAMP"),
    ("load_mode", "STRING"),
    ("pk_cols", "STRING"),
    ("cluster_cols", "STRING"),
    ("description", "STRING")
])

ensure_table(f"{catalog_ops}.{config_schema}.pipeline_watermark", [
    ("pipeline_name", "STRING"),
    ("layer", "STRING"),
    ("source_system", "STRING"),
    ("object_name", "STRING"),
    ("source_object", "STRING"),
    ("target_object", "STRING"),
    ("watermark_type", "STRING"),
    ("watermark_value", "STRING"),
    ("watermark_ts", "TIMESTAMP"),
    ("last_success_run_id", "STRING"),
    ("last_success_run_ts", "TIMESTAMP"),
    ("rows_read", "BIGINT"),
    ("rows_written", "BIGINT"),
    ("status", "STRING"),
    ("created_at", "TIMESTAMP"),
    ("updated_at", "TIMESTAMP")
])

ensure_table(f"{catalog_ops}.{config_schema}.pipeline_run_log", [
    ("run_id", "STRING"),
    ("pipeline_name", "STRING"),
    ("layer", "STRING"),
    ("source_system", "STRING"),
    ("object_name", "STRING"),
    ("source_object", "STRING"),
    ("target_object", "STRING"),
    ("target_physical_object", "STRING"),
    ("status", "STRING"),
    ("start_ts", "TIMESTAMP"),
    ("end_ts", "TIMESTAMP"),
    ("watermark_type", "STRING"),
    ("previous_watermark_value", "STRING"),
    ("previous_watermark_ts", "TIMESTAMP"),
    ("new_watermark_value", "STRING"),
    ("new_watermark_ts", "TIMESTAMP"),
    ("rows_read", "BIGINT"),
    ("rows_written", "BIGINT"),
    ("rows_rejected", "BIGINT"),
    ("files_read", "BIGINT"),
    ("files_failed", "BIGINT"),
    ("error_message", "STRING"),
    ("created_at", "TIMESTAMP"),
    ("updated_at", "TIMESTAMP")
])

ensure_table(f"{catalog_ops}.{config_schema}.ingestion_history", [
    ("target_table", "STRING"),
    ("file_path", "STRING"),
    ("file_modification_time", "TIMESTAMP"),
    ("process_ts", "TIMESTAMP")
])

ensure_table(f"{catalog_ops}.{config_schema}.rejected_records", [
    ("target_table", "STRING"),
    ("source_table", "STRING"),
    ("run_id", "STRING"),
    ("error_reason", "STRING"),
    ("payload", "STRING"),
    ("rejected_ts", "TIMESTAMP")
])

ensure_table(f"{catalog_ops}.{config_schema}.data_dictionary", [
    ("target_table", "STRING"),
    ("column_name", "STRING"),
    ("description", "STRING"),
    ("created_at", "TIMESTAMP"),
    ("updated_at", "TIMESTAMP")
])

logger.info("Tablas Delta (Infraestructura) validadas/creadas y evolucionadas correctamente.")
