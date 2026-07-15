# Databricks notebook source
import sys
import os
import yaml
from pathlib import Path
from pyspark.sql import types as T
from pyspark.sql import functions as F
from delta.tables import DeltaTable

sys.path.append(os.path.abspath(os.path.join(os.getcwd(), '../..')))
from lib.log_utils import get_logger
from lib.env_utils import resolve_env_catalog

logger = get_logger("compliance_masters")

try:
    dbutils.widgets.text("catalog_ops", "bronze")
except NameError:
    pass

catalog_ops = dbutils.widgets.get("catalog_ops") if 'dbutils' in globals() else "bronze"
catalog_silver = resolve_env_catalog("silver.", catalog_ops).rstrip('.')

# COMMAND ----------

project_root = Path().resolve()

def get_config_dir():
    current = project_root
    for _ in range(8):
        candidate = current / 'config' / 'compliance'
        if candidate.exists():
            return candidate
        current = current.parent
    raise Exception("No se encontro config/compliance/")

config_dir = get_config_dir()


# 2. ENTITY CODE
logger.info("Procesando Entity Code...")
table_schema_code = spark.table(f"{catalog_silver}.compliance.factiva_master_entity").schema
expected_fields_code = {f.name for f in table_schema_code.fields if f.name not in ["entity_id", "created_at"]}

records_code = []
for entity_type in ['company', 'executive']:
    yaml_path = config_dir / 'entity_code' / f"{entity_type}.yaml"
    if yaml_path.exists():
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f)
            if data and "entities" in data:
                for i, ent in enumerate(data["entities"]):
                    ent["entity_type"] = entity_type
                    if "is_active" not in ent:
                        ent["is_active"] = True
                    
                    # Strict validation
                    actual_fields = set(ent.keys())
                    if actual_fields != expected_fields_code:
                        missing = expected_fields_code - actual_fields
                        extra = actual_fields - expected_fields_code
                        raise ValueError(f"Error estricto en entity_code/{entity_type}.yaml (Registro {i+1}): Faltan {missing}, Extra {extra}")
                        
                    records_code.append(ent)

if records_code:
    df_code = spark.createDataFrame(records_code, schema=table_schema_code)
    df_code.createOrReplaceTempView("source_entity_code")

    spark.sql(f"""
    MERGE INTO {catalog_silver}.compliance.factiva_master_entity t
    USING source_entity_code s
    ON t.factiva_code = s.factiva_code AND t.entity_type = s.entity_type
    WHEN MATCHED THEN 
        UPDATE SET 
            t.entity_name = s.entity_name,
            t.risk_level = s.risk_level,
            t.is_active = s.is_active
    WHEN NOT MATCHED THEN 
        INSERT (entity_id, entity_type, factiva_code, entity_name, risk_level, created_at, is_active)
        VALUES (uuid(), s.entity_type, s.factiva_code, s.entity_name, s.risk_level, current_timestamp(), s.is_active)
    WHEN NOT MATCHED BY SOURCE THEN 
        UPDATE SET t.is_active = false
    """)
    logger.info("MERGE completado para Entity Code.")

# 3. ENTITY ALIAS
logger.info("Procesando Entity Alias...")
table_schema_alias = spark.table(f"{catalog_silver}.compliance.factiva_entity_alias").schema
expected_fields_alias = {f.name for f in table_schema_alias.fields if f.name not in ["alias_id", "created_at"]}

records_alias = []
for entity_type in ['company', 'executive']:
    yaml_path = config_dir / 'entity_alias' / f"{entity_type}.yaml"
    if yaml_path.exists():
        with open(yaml_path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f)
            if data and "entities" in data:
                for i, ent in enumerate(data["entities"]):
                    ent["entity_type"] = entity_type
                    if "is_active" not in ent:
                        ent["is_active"] = True
                        
                    # Strict validation
                    actual_fields = set(ent.keys())
                    if actual_fields != expected_fields_alias:
                        missing = expected_fields_alias - actual_fields
                        extra = actual_fields - expected_fields_alias
                        raise ValueError(f"Error estricto en entity_alias/{entity_type}.yaml (Registro {i+1}): Faltan {missing}, Extra {extra}")

                    records_alias.append(ent)

if records_alias:
    df_alias = spark.createDataFrame(records_alias, schema=table_schema_alias)
    df_alias.createOrReplaceTempView("source_entity_alias")

    spark.sql(f"""
    MERGE INTO {catalog_silver}.compliance.factiva_entity_alias t
    USING source_entity_alias s
    ON t.alias_name = s.alias_name AND t.entity_type = s.entity_type
    WHEN MATCHED THEN 
        UPDATE SET 
            t.is_active = s.is_active
    WHEN NOT MATCHED THEN 
        INSERT (alias_id, entity_type, alias_name, created_at, is_active)
        VALUES (uuid(), s.entity_type, s.alias_name, current_timestamp(), s.is_active)
    WHEN NOT MATCHED BY SOURCE THEN 
        UPDATE SET t.is_active = false
    """)
    logger.info("MERGE completado para Entity Alias.")

# 4. STREAM RULES
logger.info("Procesando Stream Rules...")
table_schema_rules = spark.table(f"{catalog_silver}.compliance.factiva_news_filters").schema
expected_fields_rules = {f.name for f in table_schema_rules.fields if f.name not in ["created_at"]}

records_rules = []
rules_yaml_path = config_dir / 'news_filters.yaml'
if rules_yaml_path.exists():
    with open(rules_yaml_path, 'r', encoding='utf-8') as f:
        data = yaml.safe_load(f)
        if data and "rules" in data:
            for i, rule in enumerate(data["rules"]):
                if "is_active" not in rule:
                    rule["is_active"] = True
                    
                # Strict validation
                actual_fields = set(rule.keys())
                if actual_fields != expected_fields_rules:
                    missing = expected_fields_rules - actual_fields
                    extra = actual_fields - expected_fields_rules
                    raise ValueError(f"Error estricto en news_filters.yaml (Registro {i+1}): Faltan {missing}, Extra {extra}")

                records_rules.append(rule)

if records_rules:
    df_rules = spark.createDataFrame(records_rules, schema=table_schema_rules)
    df_rules.createOrReplaceTempView("source_news_filters")

    spark.sql(f"""
    MERGE INTO {catalog_silver}.compliance.factiva_news_filters t
    USING source_news_filters s
    ON t.rule_type = s.rule_type AND t.rule_value = s.rule_value
    WHEN MATCHED THEN 
        UPDATE SET 
            t.is_active = s.is_active
    WHEN NOT MATCHED THEN 
        INSERT (rule_type, rule_value, created_at, is_active)
        VALUES (s.rule_type, s.rule_value, current_timestamp(), s.is_active)
    WHEN NOT MATCHED BY SOURCE THEN 
        UPDATE SET t.is_active = false
    """)
    logger.info("MERGE completado para Stream Rules.")

logger.info("Publicacion de configuracion maestra finalizada con exito.")
