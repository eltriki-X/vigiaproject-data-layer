# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
import pyspark.sql.functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable
import re
import json
import hashlib
from lib.log_utils import get_logger
from lib.env_utils import resolve_env_catalog

logger = get_logger("compliance_publish")

try:
    dbutils.widgets.text("catalog_ops", "bronze")
except NameError:
    pass

catalog_ops = dbutils.widgets.get("catalog_ops") if 'dbutils' in globals() else "bronze"
catalog_gold = resolve_env_catalog("gold.", catalog_ops).rstrip('.')

TARGET_TABLE = f"{catalog_gold}.compliance.factiva_stream_config"

# COMMAND ----------

def chunk_list(lst, n):
    if not lst:
        return [[] for _ in range(n)]
    k, m = divmod(len(lst), n)
    return [lst[i * k + min(i, m):(i + 1) * k + min(i + 1, m)] for i in range(n)]


def build_comma_delimited_regexp_contains(column_name, values, lower_column=False):
    """
    Construye una condición REGEXP_CONTAINS para campos multivalor separados por comas.

    Ejemplo de salida:
    REGEXP_CONTAINS(subject_codes, r'(?i)(^|,)(gcrim|gesanc)($|,)')

    - (^|,) y ($|,) evitan falsos positivos dentro de otros códigos.
    - (?i) hace la comparación case-insensitive.
    - re.escape protege valores con caracteres especiales de regex.
    """
    escaped_values = [re.escape(str(v).strip()) for v in values if v is not None and str(v).strip()]
    if not escaped_values:
        return None

    expression = f"LOWER({column_name})" if lower_column else column_name
    regex_values = "|".join(escaped_values)
    return f"REGEXP_CONTAINS({expression}, r'(?i)(^|,)({regex_values})($|,)')"

# COMMAND ----------

def generate_factiva_config():
    """
    Job: Silver -> Gold.

    Reglas de persistencia en Delta:
    - Si la tabla no existe, se crea.
    - Si los config_hash activos actuales son idénticos a los nuevos, no se modifica la tabla.
    - Si los config_hash son diferentes:
        - Se insertan los nuevos registros con is_active = true.
        - Se marcan como is_active = false los registros activos que ya no forman parte
          de la nueva configuración.
    - No se reemplaza ni se borra el histórico.
    - Se añade created_at con el timestamp de inserción.

    Reglas globales:
    - La tabla {catalog_silver}.compliance.factiva_news_filters es obligatoria.

    Nota funcional:
    - Si una entidad tiene Factiva Code, se utiliza en la query generada.
    - Se genera configuración en 2 chunks/streams cuando aplica.
    - Se utiliza Hash MD5 sobre el where_str para detectar cambios de configuración.
    """

    logger.info("Iniciando transformación Silver -> Gold para Factiva Streams...")

    # 1. REGLAS GLOBALES (Fecha, Idioma, Tema)
    try:
        df_rules = spark.table(f"{catalog_silver}.compliance.factiva_news_filters").filter(F.col("is_active") == True)
        if df_rules.count() == 0:
            logger.info(f"La tabla {catalog_silver}.compliance.factiva_news_filters está vacía o sin reglas activas.")
            return False
    except Exception as e:
        raise RuntimeError(
            f"No se pudo leer la tabla obligatoria {catalog_silver}.compliance.factiva_news_filters."
        ) from e

    rules = df_rules.collect()

    date_from_values = [r["rule_value"] for r in rules if r["rule_type"] == "date_from"]
    if not date_from_values:
        raise RuntimeError(
            "No se definió ninguna regla date_from activa en la tabla "
            f"{catalog_silver}.compliance.factiva_news_filters. La regla date_from es obligatoria."
        )

    date_from = date_from_values[0]
    languages = [r["rule_value"] for r in rules if r["rule_type"] == "language"]
    subjects = [r["rule_value"] for r in rules if r["rule_type"] == "subject"]

    # 2. ENTIDADES MAESTRAS Y ALIAS
    try:
        df_alias = spark.table(f"{catalog_silver}.compliance.factiva_entity_alias").filter(F.col("is_active") == True)
        aliases = df_alias.collect()
    except Exception as e:
        df_alias = None
        logger.info(f"No se pudo leer {catalog_silver}.compliance.factiva_entity_alias. Detalle: {e}")
        aliases = []

    try:
        df_master = (
            spark.table(f"{catalog_silver}.compliance.factiva_master_entity")
            .filter(F.col("is_active") == True)
            .select("factiva_code", "entity_name", "entity_type")
        )
        masters = df_master.collect()
    except Exception as e:
        df_master = None
        logger.info(f"No se pudo leer {catalog_silver}.compliance.factiva_master_entity. Detalle: {e}")
        masters = []

    company_aliases = [r["alias_name"].replace("'", "''") for r in aliases if r["entity_type"] == "company"]
    exec_aliases = [r["alias_name"].replace("'", "''") for r in aliases if r["entity_type"] == "executive"]

    company_codes = [r["factiva_code"] for r in masters if r["entity_type"] == "company"]
    exec_codes = [r["factiva_code"] for r in masters if r["entity_type"] == "executive"]

    # 3. CONSTRUCCIÓN DE LAS QUERIES (2 CHUNKS)
    company_aliases_chunks = chunk_list(company_aliases, 2)
    exec_aliases_chunks = chunk_list(exec_aliases, 2)
    company_codes_chunks = chunk_list(company_codes, 2)
    exec_codes_chunks = chunk_list(exec_codes, 2)

    config_rows = []
    has_any_entities_globally = bool(company_aliases or exec_aliases or company_codes or exec_codes)

    for i in range(2):
        where_parts = [f"publication_datetime >= '{date_from}'"]

        if languages:
            lang_clause = f"language_code IN ({', '.join([repr(l) for l in languages])})"
            where_parts.append(lang_clause)

        if subjects:
            subj_clause = build_comma_delimited_regexp_contains("subject_codes", subjects)
            if subj_clause:
                where_parts.append(subj_clause)

        or_clauses = []

        c_alias_chunk = company_aliases_chunks[i]
        e_alias_chunk = exec_aliases_chunks[i]
        alias_chunk = c_alias_chunk + e_alias_chunk
        if alias_chunk:
            alias_regex = "|".join(alias_chunk)
            or_clauses.append(
                "REGEXP_CONTAINS("
                "CONCAT(title, ' ', IFNULL(snippet, ''), ' ', IFNULL(body, '')), "
                f"r'(?i)(^|\b)({alias_regex})($|.|\b)'"
                ")"
            )

        c_code_chunk = company_codes_chunks[i]
        if c_code_chunk:
            company_code_clause = build_comma_delimited_regexp_contains("company_code", c_code_chunk)
            if company_code_clause:
                or_clauses.append(company_code_clause)

        e_code_chunk = exec_codes_chunks[i]
        if e_code_chunk:
            person_code_clause = build_comma_delimited_regexp_contains("person_codes", e_code_chunk, lower_column=True)
            if person_code_clause:
                or_clauses.append(person_code_clause)

        if not or_clauses and has_any_entities_globally:
            continue

        if or_clauses:
            where_parts.append(f"({' OR '.join(or_clauses)})")

        where_str = " AND ".join(where_parts)
        config_hash = hashlib.md5(where_str.encode("utf-8")).hexdigest()
        config_json = {
            "data": {
                "attributes": {
                    "where": where_str
                },
                "type": "stream"
            }
        }

        config_rows.append((config_hash, json.dumps(config_json)))

        if not has_any_entities_globally:
            break

    # 4. GESTIÓN DEL ESTADO EN DELTA

    target_table = TARGET_TABLE

    DeltaTable.createIfNotExists(spark) \
        .tableName(target_table) \
        .addColumn("config_hash", "STRING") \
        .addColumn("factiva_query", "STRING") \
        .addColumn("stream_id", "STRING") \
        .addColumn("subscription_id", "STRING") \
        .addColumn("created_at", "TIMESTAMP") \
        .addColumn("updated_at", "TIMESTAMP") \
        .addColumn("last_execution_ts", "TIMESTAMP") \
        .addColumn("is_active", "BOOLEAN") \
        .execute()



    # Crear DataFrame de nuevas configuraciones leyendo el esquema SSOT
    schema_config = spark.table(target_table).select("config_hash", "factiva_query").schema

    df_config = spark.createDataFrame(config_rows, schema=schema_config).dropDuplicates(["config_hash"])
    df_config.createOrReplaceTempView("new_configs")

    # Comparar hashes activos actuales vs hashes nuevos
    current_active_hashes = {
        r["config_hash"]
        for r in spark.table(target_table)
            .filter(F.col("is_active") == True)
            .select("config_hash")
            .distinct()
            .collect()
    }

    new_hashes = {
        r["config_hash"]
        for r in df_config
            .select("config_hash")
            .distinct()
            .collect()
    }

    if current_active_hashes == new_hashes:
        logger.info(
            "No hay cambios en config_hash. "
            "La tabla no se modifica."
        )
    else:
        # Desactivar registros activos que ya no están en la nueva configuración
        spark.sql(f"""
            UPDATE {target_table}
            SET is_active = false,
                updated_at = current_timestamp()
            WHERE is_active = true
              AND config_hash NOT IN (
                  SELECT config_hash
                  FROM new_configs
              )
        """)

        # Insertar o reactivar configuraciones vigentes
        spark.sql(f"""
            MERGE INTO {target_table} AS target
            USING new_configs AS source
            ON target.config_hash = source.config_hash
            WHEN MATCHED THEN UPDATE SET
                target.factiva_query = source.factiva_query,
                target.is_active = true,
                target.updated_at = current_timestamp()
            WHEN NOT MATCHED THEN INSERT (
                config_hash,
                factiva_query,
                stream_id,
                subscription_id,
                created_at,
                updated_at,
                last_execution_ts,
                is_active
            ) VALUES (
                source.config_hash,
                source.factiva_query,
                NULL,
                NULL,
                current_timestamp(),
                current_timestamp(),
                NULL,
                true
            )
        """)

        logger.info(
            f"Tabla {target_table} actualizada. "
            f"Configuraciones generadas: {len(config_rows)}. "
            "Se insertaron/reactivaron registros vigentes y se desactivaron los anteriores no vigentes."
        )

# COMMAND ----------

generate_factiva_config()
