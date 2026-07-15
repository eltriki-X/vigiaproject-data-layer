# Databricks notebook source
# Solo para ejecución manual sin job
# MAGIC %pip install pyyaml

# COMMAND ----------

import sys
import os
import yaml
import json
from pathlib import Path
from pyspark.sql import types as T
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# Añadir 'src' al path
sys.path.append(os.path.abspath(os.path.join(os.getcwd(), '..')))
from lib.log_utils import get_logger

logger = get_logger("sync_configs")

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

project_root = Path().resolve()

def get_config_dir():
    current = project_root
    for _ in range(8):
        candidate = current / 'config'
        if candidate.exists() and candidate.is_dir():
            return candidate
        current = current.parent
    raise Exception("No se encontró el directorio config/")

config_dir = get_config_dir()

# 2. MERGE CONFIGS FROM YAML

def _normalize_yaml_item(item, table_schema_fields, yaml_file):
    """
    Normaliza un registro YAML para que encaje con el schema de la tabla Delta.
    - Convierte diccionarios a JSON string para campos *_json.
    - Convierte listas a CSV string para campos STRING (pk_cols, cluster_cols, etc.).
    - Añade active=True si falta.
    """
    if "active" not in item:
        item["active"] = True

    # Auto-convertir diccionarios a JSON string
    json_fields = ["source_tables", "rename_map", "cast_map", "dq_rules"]
    for jf in json_fields:
        if jf in item:
            item[f"{jf}_json"] = json.dumps(item.pop(jf))

    # Para campos que ya terminan en _json pero contienen dict/list, serializar
    for k, v in list(item.items()):
        if isinstance(v, (dict, list)) and k.endswith("_json"):
            item[k] = json.dumps(v)

    # Convertir listas a CSV string para campos que el schema espera como STRING
    string_fields_in_schema = {f.name for f in table_schema_fields if str(f.dataType) == "StringType()"}
    for k, v in list(item.items()):
        if isinstance(v, list) and k in string_fields_in_schema:
            item[k] = ", ".join(str(x) for x in v)

    return item


def merge_yaml_config(layer_dir, table_name, merge_condition, columns_to_update, columns_to_insert, infer_keys_from_path=None):
    """
    infer_keys_from_path: dict con claves 'group_key' y opcionalmente 'item_key'.
      - group_key: nombre del campo a inferir del subdirectorio (ej: 'source_system', 'domain_name', 'use_case')
      - item_key: nombre del campo a inferir del nombre del archivo YAML (default: 'object_name')
    """
    layer_path = config_dir / layer_dir
    if not layer_path.exists() or not layer_path.is_dir():
        logger.warning(f"No se encontró el directorio de configuración: {layer_path}")
        return
        
    table_schema = spark.table(f"{catalog_ops}.{config_schema}.{table_name}").schema
    expected_fields = {f.name for f in table_schema.fields if f.name not in ["created_at", "updated_at"]}
        
    records = []
    yaml_files = list(layer_path.rglob('*.yaml'))
    
    for yaml_file in yaml_files:
        with open(yaml_file, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f)
            if not data:
                continue
            
            items = data.get("configs", []) if "configs" in data else [data]
            
            for i, item in enumerate(items):
                if infer_keys_from_path:
                    group_key = infer_keys_from_path.get("group_key", "source_system")
                    item_key = infer_keys_from_path.get("item_key", "object_name")
                    relative = yaml_file.relative_to(layer_path)
                    if relative.parent != Path('.'):
                        item.setdefault(group_key, str(relative.parent))
                    else:
                        item.setdefault(group_key, "default")
                    item.setdefault(item_key, yaml_file.stem)

                item = _normalize_yaml_item(item, table_schema.fields, yaml_file)
                
                actual_fields = set(item.keys())
                if actual_fields != expected_fields:
                    missing = expected_fields - actual_fields
                    extra = actual_fields - expected_fields
                    error_msg = f"Error de esquema en {yaml_file.name}: "
                    if missing: error_msg += f"Faltan {missing}. "
                    if extra: error_msg += f"Sobran {extra}."
                    raise ValueError(error_msg)
                    
                records.append(item)
                
    if not records:
        logger.warning(f"No hay registros en {layer_dir}")
        return
        
    df_source = spark.createDataFrame(records, schema=table_schema)
    view_name = f"source_{table_name}"
    df_source.createOrReplaceTempView(view_name)
    
    update_set = ", ".join([f"t.{col} = s.{col}" for col in columns_to_update])
    insert_cols = ", ".join(columns_to_insert)
    insert_vals = ", ".join([f"s.{col}" for col in columns_to_insert[:-2]]) + ", current_timestamp(), current_timestamp()"
    
    merge_sql = f"""
    MERGE INTO {catalog_ops}.{config_schema}.{table_name} t
    USING {view_name} s
    ON {merge_condition}
    WHEN MATCHED THEN 
        UPDATE SET {update_set}, t.updated_at = current_timestamp()
    WHEN NOT MATCHED THEN 
        INSERT ({insert_cols})
        VALUES ({insert_vals})
    WHEN NOT MATCHED BY SOURCE THEN 
        UPDATE SET t.active = false, t.updated_at = current_timestamp()
    """
    logger.info(f"Haciendo MERGE de {len(records)} registros en {table_name}")
    spark.sql(merge_sql)


if __name__ == "__main__":
    # --- BRONZE ---
    merge_yaml_config(
        "bronze", 
        "bronze_config", 
        "t.source_system = s.source_system AND t.object_name = s.object_name",
        ["source_path", "file_format", "target_table", "checkpoint_path", "checkpoint_name", "schema_path", "active", "schedule_groups"],
        ["source_system", "object_name", "source_path", "file_format", "target_table", "checkpoint_path", "checkpoint_name", "schema_path", "active", "schedule_groups", "created_at", "updated_at"],
        infer_keys_from_path={"group_key": "source_system", "item_key": "object_name"}
    )

    # --- SILVER ---
    merge_yaml_config(
        "silver", 
        "silver_config", 
        "t.domain_name = s.domain_name AND t.object_name = s.object_name",
        ["source_table", "target_table", "pk_cols", "dedupe_order_expr", "rename_map_json", "cast_map_json", "dq_rules_json", "struct_column", "table_type", "cluster_cols", "description", "active", "schedule_groups"],
        ["domain_name", "object_name", "source_table", "target_table", "pk_cols", "dedupe_order_expr", "rename_map_json", "cast_map_json", "dq_rules_json", "struct_column", "table_type", "cluster_cols", "description", "active", "schedule_groups", "created_at", "updated_at"],
        infer_keys_from_path={"group_key": "domain_name", "item_key": "object_name"}
    )

    # --- GOLD ---
    merge_yaml_config(
        "gold", 
        "gold_config", 
        "t.use_case = s.use_case AND t.object_name = s.object_name",
        ["target_table", "full_query_sql", "load_mode", "pk_cols", "cluster_cols", "description", "active", "schedule_groups"],
        ["use_case", "object_name", "target_table", "full_query_sql", "load_mode", "pk_cols", "cluster_cols", "description", "active", "schedule_groups", "created_at", "updated_at"],
        infer_keys_from_path={"group_key": "use_case", "item_key": "object_name"}
    )

    logger.info("Sincronización de YAML configs finalizada exitosamente.")
