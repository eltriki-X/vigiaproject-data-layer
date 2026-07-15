import pytest
from lib.env_utils import get_env_prefix, resolve_env_catalog, resolve_env_sql

def test_get_env_prefix():
    assert get_env_prefix("ops") == ""
    assert get_env_prefix("") == ""
    assert get_env_prefix("desa_ops") == "desa_"
    assert get_env_prefix("pre_ops") == "pre_"
    assert get_env_prefix("prod_ops") == "prod_"
    assert get_env_prefix("desa_bronze") == "desa_"
    assert get_env_prefix("bronze") == ""

def test_resolve_env_catalog():
    # Sin prefijo
    assert resolve_env_catalog("bronze.schema.table", "ops") == "bronze.schema.table"
    assert resolve_env_catalog("silver.schema.table", "bronze") == "silver.schema.table"
    
    # Con prefijo
    assert resolve_env_catalog("bronze.schema.table", "desa_ops") == "desa_bronze.schema.table"
    assert resolve_env_catalog("silver.schema.table", "pre_ops") == "pre_silver.schema.table"
    assert resolve_env_catalog("gold.schema.table", "prod_ops") == "prod_gold.schema.table"
    
    # Tablas que no empiezan por el layer se quedan igual
    assert resolve_env_catalog("default.table", "desa_ops") == "default.table"

def test_resolve_env_sql():
    sql = "SELECT * FROM {{bronze}}.table JOIN {{silver}}.dim ON {{bronze}}.id = {{silver}}.id"
    
    # Sin prefijo
    assert resolve_env_sql(sql, "ops") == "SELECT * FROM bronze.table JOIN silver.dim ON bronze.id = silver.id"
    
    # Con prefijo
    expected = "SELECT * FROM desa_bronze.table JOIN desa_silver.dim ON desa_bronze.id = desa_silver.id"
    assert resolve_env_sql(sql, "desa_ops") == expected
    
    # Uso de gold
    sql_boundary = "FROM {{gold}}.table"
    assert resolve_env_sql(sql_boundary, "pre_ops") == "FROM pre_gold.table"
