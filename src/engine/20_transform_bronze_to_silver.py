# Databricks notebook source
# 20_transform_bronze_to_silver.py
#
# Características:
#   - Lee novedades de Bronze con _ingest_ts > pipeline_watermark.watermark_ts.
#   - Actualiza watermark solo después de escribir Silver correctamente.
#   - Registra auditoría de ejecución en pipeline_run_log.
#   - Facts:
#       *_historico = histórico funcional, sin duplicados exactos de negocio.
#       *_dedup     = versión vigente/deduplicada por pk_cols.

import sys
import os
# Añadir 'src' al path asumiendo que el notebook se ejecuta desde 'src/engine'
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), '..')))

import json
import uuid
import traceback
import re
from functools import reduce
from typing import Any, Dict, List, Optional, Tuple
from collections import defaultdict

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from lib.log_utils import get_logger, log_run
from lib.incremental_state import get_watermark, update_watermark
from lib.env_utils import resolve_env_catalog
from lib.silver_transforms import (
    flatten_bronze_data_array,
    flatten_structs_recursive,
    normalize_columns,
    apply_rename_map,
    apply_cast_map,
    apply_not_null_rules,
    parse_csv_cols,
    parse_json_map,
    is_empty,
    count_rows,
    write_silver_incremental,
    apply_silver_transformations,
    read_bronze_incremental,
    normalize_table_type
)

logger = get_logger("pipeline")
_ = logger

# Activar evolución de esquemas para operaciones MERGE
try:
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
except Exception:
    pass

# COMMAND ----------

# Widgets / parámetros

try:
    dbutils.widgets.text("catalog_ops", "bronze")
    dbutils.widgets.text("config_schema", "dl_config")
    dbutils.widgets.text("domain_filter", "")
    dbutils.widgets.text("object_filter", "")
    dbutils.widgets.text("target_table_filter", "")
    dbutils.widgets.text("schedule_group", "")
    dbutils.widgets.text("pipeline_name", "silver_incremental")
    dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])
    dbutils.widgets.dropdown("fail_fast", "true", ["true", "false"])
except NameError:
    pass

catalog_ops = dbutils.widgets.get("catalog_ops") if "dbutils" in globals() else "bronze"
config_schema = dbutils.widgets.get("config_schema") if "dbutils" in globals() else "dl_config"
domain_filter = dbutils.widgets.get("domain_filter") if "dbutils" in globals() else ""
object_filter = dbutils.widgets.get("object_filter") if "dbutils" in globals() else ""
target_table_filter = dbutils.widgets.get("target_table_filter") if "dbutils" in globals() else ""
schedule_group = dbutils.widgets.get("schedule_group") if "dbutils" in globals() else ""
pipeline_name = dbutils.widgets.get("pipeline_name") if "dbutils" in globals() else "silver_incremental"
dry_run = (dbutils.widgets.get("dry_run") if "dbutils" in globals() else "false").lower() == "true"
fail_fast = (dbutils.widgets.get("fail_fast") if "dbutils" in globals() else "true").lower() == "true"

layer = "silver"
watermark_type = "ingest_ts"

config_table = f"{catalog_ops}.{config_schema}.silver_config"
watermark_table = f"{catalog_ops}.{config_schema}.pipeline_watermark"
run_log_table = f"{catalog_ops}.{config_schema}.pipeline_run_log"

# COMMAND ----------

# Utilidades

from lib.common import table_exists, quote_identifier_path


# Funciones de escritura movidas a lib.silver_transforms para poder ser testeadas unitariamente.

# COMMAND ----------

# Configuración y ejecución

def group_silver_specs(specs: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    groups: Dict[str, List[Dict[str, Any]]] = {}
    for cfg in specs:
        target = cfg.get("target_table")
        if not target:
            raise ValueError(f"Fila silver_spec sin target_table: {cfg}")
        groups.setdefault(target, []).append(cfg)
    return groups


def validate_group_config(target_table: str, cfgs: List[Dict[str, Any]]) -> None:
    base_type = normalize_table_type(cfgs[0].get("table_type"))
    base_pk = cfgs[0].get("pk_cols") or ""
    for cfg in cfgs[1:]:
        if normalize_table_type(cfg.get("table_type")) != base_type:
            raise ValueError(f"Configuración inconsistente en {target_table}: table_type distinto entre fuentes")
        if (cfg.get("pk_cols") or "") != base_pk:
            raise ValueError(f"Configuración inconsistente en {target_table}: pk_cols distinto entre fuentes")


def union_dataframes_by_name(dfs: List[DataFrame]) -> DataFrame:
    if not dfs:
        raise ValueError("No hay DataFrames para unir")
    return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)

spec_df = spark.table(config_table).filter(F.col("active") == F.lit(True))

if schedule_group:
    spec_df = spec_df.filter(F.array_contains(F.col("schedule_groups"), F.lit(schedule_group)))

if domain_filter:
    dom_list = [x.strip() for x in domain_filter.split(",")]
    spec_df = spec_df.filter(F.col("domain_name").isin(dom_list))

if object_filter:
    obj_list = [x.strip() for x in object_filter.split(",")]
    spec_df = spec_df.filter(F.col("object_name").isin(obj_list))

if target_table_filter:
    target_list = [x.strip() for x in target_table_filter.split(",")]
    spec_df = spec_df.filter(F.col("target_table").isin(target_list))

specs = [r.asDict() for r in spec_df.collect()]
logger.info(f"Specs activas encontradas: {len(specs)} desde {config_table}")

errors = []
ok_groups = 0
skipped_groups = 0

for target_table_raw, cfgs in group_silver_specs(specs).items():
    target_table = resolve_env_catalog(target_table_raw, catalog_ops)
    cfg_base = cfgs[0]
    validate_group_config(target_table, cfgs)
    domain = cfg_base.get("domain_name", cfg_base.get("app"))
    object_name = cfg_base.get("object_name", cfg_base.get("objeto"))
    run_id = str(uuid.uuid4())
    logger.info("Procesando objeto", extra={"domain": domain, "object_name": object_name, "target": target_table, "run_id": run_id})

    transformed_dfs: List[DataFrame] = []
    source_stats: List[Dict[str, Any]] = []

    try:
        for cfg in cfgs:
            source_table = resolve_env_catalog(cfg["source_table"], catalog_ops)
            cfg["source_table"] = source_table
            previous_wm = get_watermark(pipeline_name, layer, watermark_type, watermark_table, domain, object_name, source_table, target_table)
            
            log_run(run_log_table, run_id, pipeline_name, "silver", "data_transformation", domain, object_name, source_table, target_table, target_table, "RUNNING", previous_wm=previous_wm)

            bronze_df = read_bronze_incremental(source_table, previous_wm)
            if is_empty(bronze_df):
                logger.info(f"Sin novedades: {source_table}")
                log_run(run_log_table, run_id, pipeline_name, "silver", "data_transformation", domain, object_name, source_table, target_table, target_table, "SUCCESS_NO_DATA", previous_wm=previous_wm)
                continue

            rows_read = count_rows(bronze_df)
            silver_df = apply_silver_transformations(bronze_df, cfg)
            
            # El watermark DEBE calcularse sobre bronze_df. Si se rechazan registros por DQ, 
            # ya quedan en rejected_records. Si calculamos sobre silver_df, el pipeline entrará
            # en un bucle infinito releyendo los registros rechazados continuamente.
            new_wm = bronze_df.agg(F.max("_ingest_ts").alias("max_ingest_ts")).collect()[0]["max_ingest_ts"]
            
            if new_wm is None:
                logger.warning(f"No se pudo calcular watermark para {source_table} → {target_table}. Se omite.")
                continue
                
            transformed_dfs.append(silver_df)
            source_stats.append({
                "source_table": source_table,
                "previous_wm": previous_wm,
                "new_wm": new_wm,
                "rows_read": rows_read,
            })

        if not transformed_dfs:
            logger.info(f"No hay novedades para {target_table}. No se escribe en Silver.")
            skipped_groups += 1
            continue

        final_df = union_dataframes_by_name(transformed_dfs) if len(transformed_dfs) > 1 else transformed_dfs[0]

        if dry_run:
            rows_final = count_rows(final_df)
            logger.info(f"DRY RUN: se habrían procesado {rows_final} filas para {target_table}; no se mueve watermark.")
            for st in source_stats:
                log_run(run_log_table, run_id, pipeline_name, layer, watermark_type, domain, object_name, st["source_table"], target_table, target_table, "SUCCESS", previous_wm=st["previous_wm"], new_wm=st["new_wm"], rows_read=st["rows_read"], rows_written=0)
            ok_groups += 1
            continue

        final_df.printSchema()

        writes, rows_written = write_silver_incremental(spark, final_df, cfg_base, domain, object_name)
        logger.info(f"Escrituras realizadas: {writes}")

        # Distribuir rows_written para evitar conteos duplicados en multiples origenes
        total_rows_read = sum(st["rows_read"] for st in source_stats)
        remaining_written = rows_written
        
        for i, st in enumerate(source_stats):
            if i == len(source_stats) - 1:
                prop_written = remaining_written
            else:
                prop_written = int((st["rows_read"] / total_rows_read) * rows_written) if total_rows_read > 0 else 0
                remaining_written -= prop_written
                
            update_watermark(pipeline_name, layer, watermark_type, watermark_table, domain, object_name, st["source_table"], target_table, run_id, st["new_wm"], st["rows_read"], prop_written)
            
            for physical_table, _ in writes:
                log_run(run_log_table, run_id, pipeline_name, "silver", "data_transformation", domain, object_name, st["source_table"], target_table, physical_table, "SUCCESS", previous_wm=st["previous_wm"], new_wm=st["new_wm"], rows_read=st["rows_read"], rows_written=prop_written)

        ok_groups += 1
        logger.info(f"OK Silver incremental: {target_table}")

    except Exception as e:
        errors.append((target_table, traceback.format_exc()))
        logger.error(f"ERROR procesando {target_table}: {e}")
        for cfg in cfgs:
            source_table = cfg.get("source_table")
            try:
                previous_wm = get_watermark(pipeline_name, layer, watermark_type, watermark_table, domain, object_name, source_table, target_table)
                log_run(run_log_table, run_id, pipeline_name, "silver", "data_transformation", domain, object_name, source_table, target_table, target_table, "FAILED", previous_wm=previous_wm, error_message=str(e)[:4000])
            except Exception:
                pass
        if fail_fast:
            raise

logger.info("Silver incremental completado", extra={
    "ok_groups": ok_groups,
    "skipped_groups": skipped_groups,
    "errors_count": len(errors),
    "dry_run": dry_run
})
if errors and not fail_fast:
    raise Exception(f"Proceso Silver terminado con {len(errors)} error(es). Revisa {run_log_table}.")
