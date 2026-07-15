# Databricks notebook source
# 30_publish_silver_to_gold.py
import sys
import os
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), '..')))

import json
import uuid
import re
import traceback
from typing import Dict, Any, List, Optional
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# Activar evolución de esquemas para operaciones MERGE
try:
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
except Exception:
    pass

from lib.log_utils import get_logger, log_run
from lib.env_utils import resolve_env_catalog, resolve_env_sql

logger = get_logger("pipeline")
_ = logger

# COMMAND ----------

# Widgets / parámetros

try:
    dbutils.widgets.text("catalog_ops", "bronze")
    dbutils.widgets.text("config_schema", "dl_config")
    dbutils.widgets.text("use_case_filter", "")
    dbutils.widgets.text("object_filter", "")
    dbutils.widgets.text("target_table_filter", "")
    dbutils.widgets.text("schedule_group", "")
    dbutils.widgets.dropdown("dry_run", "false", ["true", "false"])
    dbutils.widgets.dropdown("fail_fast", "true", ["true", "false"])
except NameError:
    pass

catalog_ops = dbutils.widgets.get("catalog_ops") if "dbutils" in globals() else "bronze"
config_schema = dbutils.widgets.get("config_schema") if "dbutils" in globals() else "dl_config"
use_case_filter = dbutils.widgets.get("use_case_filter") if "dbutils" in globals() else ""
object_filter = dbutils.widgets.get("object_filter") if "dbutils" in globals() else ""
target_table_filter = dbutils.widgets.get("target_table_filter") if "dbutils" in globals() else ""
schedule_group = dbutils.widgets.get("schedule_group") if "dbutils" in globals() else ""
dry_run = (dbutils.widgets.get("dry_run") if "dbutils" in globals() else "false").lower() == "true"
fail_fast = (dbutils.widgets.get("fail_fast") if "dbutils" in globals() else "true").lower() == "true"

config_table = f"{catalog_ops}.{config_schema}.gold_config"
pipeline_name = "publish_silver_to_gold"


# COMMAND ----------

# Funciones auxiliares

def clean_sql_fragment(value: Optional[str]) -> str:
    """Limpia fragmentos SQL configurados en gold_config."""
    if value is None:
        return ""
    text = str(value).strip()
    # Evita dobles sentencias accidentales. Los fragmentos no deberían llevar ';'.
    return text.rstrip(";").strip()


def target_schema_from_table(target_table: str) -> Optional[str]:
    """
    Obtiene schema destino desde catalog.schema.table o schema.table.
    Devuelve None si no puede inferirlo.
    """
    parts = [p for p in target_table.split(".") if p]
    if len(parts) >= 3:
        return ".".join(parts[:-1])
    if len(parts) == 2:
        return parts[0]
    return None


def build_gold_select_sql(cfg: Dict[str, Any], target_table: str, catalog_ops: str) -> str:
    """Construye la query SQL para una fila de gold_spec."""
    full_query = clean_sql_fragment(cfg.get("full_query_sql"))
    if not full_query:
        raise ValueError(f"full_query_sql no está definido para {target_table}")
    return resolve_env_sql(full_query, catalog_ops)


def ensure_target_schema(target_table: str) -> None:
    """Crea el schema/database destino si puede inferirlo desde target_table."""
    schema_name = target_schema_from_table(target_table)
    if schema_name:
        if not re.match(r"^[a-zA-Z0-9_.]+$", schema_name):
            raise ValueError(f"El nombre de esquema inferido '{schema_name}' no es válido para ejecución SQL.")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")


from lib.common import table_exists


# COMMAND ----------

# Lectura de configuración

logger.info(f"Leyendo especificaciones desde: {config_table}")

spec_df = spark.table(config_table).filter(F.col("active") == F.lit(True))

if schedule_group:
    spec_df = spec_df.filter(F.array_contains(F.col("schedule_groups"), F.lit(schedule_group)))

if use_case_filter:
    use_list = [x.strip() for x in use_case_filter.split(",")]
    spec_df = spec_df.filter(F.col("use_case").isin(use_list))

if object_filter:
    obj_list = [x.strip() for x in object_filter.split(",")]
    spec_df = spec_df.filter(F.col("object_name").isin(obj_list))

if target_table_filter:
    target_list = [x.strip() for x in target_table_filter.split(",")]
    spec_df = spec_df.filter(F.col("target_table").isin(target_list))

specs: List[Dict[str, Any]] = [r.asDict() for r in spec_df.collect()]
logger.info("Specs activas encontradas", extra={"count": len(specs)})


# COMMAND ----------

# Ejecución

ok = 0
skipped = 0
errors = []

generated_sql = []

for cfg in specs:
    use_case = cfg.get("use_case", cfg.get("app"))
    object_name = cfg.get("object_name", cfg.get("objeto"))
    target_table_raw = clean_sql_fragment(cfg.get("target_table"))
    target_table = resolve_env_catalog(target_table_raw, catalog_ops)
    if not target_table:
        continue
    run_id = str(uuid.uuid4())
    run_log_table = f"{catalog_ops}.{config_schema}.pipeline_run_log"

    logger.info("Procesando app", extra={"use_case": use_case, "object_name": object_name, "target": target_table})

    try:
        full_query_raw = cfg.get("full_query_sql")
        source_for_log = "full_query_sql"
        
        log_run(run_log_table, run_id, pipeline_name, "gold", "data_transformation", use_case, object_name, source_for_log, target_table, target_table, "RUNNING")

        if not full_query_raw:
            msg = f"Sin full_query_sql para {target_table}; se omite"
            logger.info(msg)
            log_run(run_log_table, run_id, pipeline_name, "gold", "none", use_case, object_name, source_for_log, target_table, target_table, "SKIPPED")
            skipped += 1
            continue

        load_mode = cfg.get("load_mode", "overwrite").lower()
        pk_cols = cfg.get("pk_cols", "")

        sql_text = build_gold_select_sql(cfg, target_table, catalog_ops)
        generated_sql.append((target_table, sql_text))

        logger.info("SQL SELECT generado:")
        logger.info(sql_text)

        if dry_run:
            logger.info("dry_run=true: no se ejecuta la creación de tabla.")
            log_run(run_log_table, run_id, pipeline_name, "gold", "none", use_case, object_name, source_for_log, target_table, target_table, "SUCCESS")
            ok += 1
            continue

        ensure_target_schema(target_table)
        
        df_new = spark.sql(sql_text)
        
        if load_mode in ("overwrite", "full") or not table_exists(target_table):
            df_new.write.format("delta").mode("overwrite").option("overwriteSchema", "false").saveAsTable(target_table)
            logger.info(f"OK: tabla Gold creada/sobrescrita: {target_table}")
        elif load_mode == "append":
            df_new.write.format("delta").mode("append").saveAsTable(target_table)
            logger.info(f"OK: tabla Gold añadida (append): {target_table}")
        elif load_mode == "merge":
            pk_list = [c.strip() for c in pk_cols.split(",") if c.strip()]
            if not pk_list:
                raise ValueError(f"load_mode 'merge' requiere 'pk_cols' configurado para {target_table}")
            
            # Evitar merge destructivo con NULLs
            null_checks = " OR ".join([f"`{c}` IS NULL" for c in pk_list])
            if df_new.filter(null_checks).count() > 0:
                raise ValueError(f"Las PKs {pk_list} contienen NULLs, lo cual corrompería el MERGE en {target_table}")
            
            merge_condition = " AND ".join([f"t.`{c}` = s.`{c}`" for c in pk_list])
            
            DeltaTable.forName(spark, target_table).alias("t").merge(
                df_new.alias("s"),
                merge_condition
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
            logger.info(f"OK: tabla Gold fusionada (merge): {target_table}")
        else:
            raise ValueError(f"load_mode '{load_mode}' no soportado para {target_table}")

        log_run(run_log_table, run_id, pipeline_name, "gold", "none", use_case, object_name, source_for_log, target_table, target_table, "SUCCESS")
        ok += 1

    except Exception as exc:
        error_msg = f"ERROR en use_case={use_case}, object_name={object_name}, target={target_table}: {exc}"
        logger.error(error_msg)
        logger.error(traceback.format_exc())
        log_run(run_log_table, run_id, pipeline_name, "gold", "data_transformation", use_case, object_name, source_for_log, target_table, target_table, "FAILED", error_message=str(exc)[:4000])
        errors.append(error_msg)
        if fail_fast:
            raise

logger.info("Gold completado", extra={"ok": ok, "omitidas": skipped, "errores_count": len(errors), "dry_run": dry_run})

if errors:
    logger.error("Errores:")
    for e in errors:
        logger.error(f" - {e}")
    if not fail_fast:
        raise Exception(f"Proceso Gold terminado con {len(errors)} error(es). Revisa el log.")
