# Databricks notebook source
import sys
import os
from delta.tables import DeltaTable

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), '../..')))
from lib.log_utils import get_logger
from lib.env_utils import resolve_env_catalog

logger = get_logger("compliance_create_factiva_tables")

try:
    dbutils.widgets.text("catalog_ops", "bronze")
except NameError:
    pass

catalog_ops = dbutils.widgets.get("catalog_ops") if 'dbutils' in globals() else "bronze"
catalog_silver = resolve_env_catalog("silver.", catalog_ops).rstrip('.')

logger.info(f"Asegurando esquema compliance en {catalog_silver}...")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_silver}.compliance")

tables_schema = {
    "factiva_master_entity": [
        ("entity_id", "STRING", "UUID único de la entidad"),
        ("entity_type", "STRING", "company o executive"),
        ("factiva_code", "STRING", "Código Factiva"),
        ("entity_name", "STRING", "Nombre principal de la entidad"),
        ("risk_level", "STRING", "Metadato interno de riesgo"),
        ("created_at", "TIMESTAMP", "Fecha de creación"),
        ("is_active", "BOOLEAN", "Control para encender/apagar")
    ],
    "factiva_entity_alias": [
        ("alias_id", "STRING", "UUID único del alias"),
        ("entity_type", "STRING", "company o executive"),
        ("alias_name", "STRING", "Nombre alternativo"),
        ("created_at", "TIMESTAMP", "Fecha de creación"),
        ("is_active", "BOOLEAN", "Permite deshabilitar aliases")
    ],
    "factiva_news_filters": [
        ("rule_type", "STRING", "Tipo de regla: language, subject, date_from"),
        ("rule_value", "STRING", "Valor de la regla"),
        ("created_at", "TIMESTAMP", "Fecha de creación"),
        ("is_active", "BOOLEAN", "Control para encender/apagar reglas")
    ]
}

from lib.common import create_delta_tables_from_schema

create_delta_tables_from_schema(
    spark=spark,
    catalog=catalog_silver,
    schema="compliance",
    tables_schema=tables_schema,
    logger=logger
)

logger.info("Todas las tablas de factiva han sido creadas/verificadas con exito.")
