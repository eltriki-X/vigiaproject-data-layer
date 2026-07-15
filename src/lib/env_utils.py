import re
import json
from typing import Dict, Any

def get_env_prefix(catalog_ops: str) -> str:
    """Extrae el prefijo de entorno. Ej: 'desa_ops' -> 'desa_', 'pre_ops' -> 'pre_', 'ops' -> '', 'bronze' -> ''"""
    if not catalog_ops or catalog_ops == "ops":
        return ""
    if "_" in catalog_ops:
        parts = catalog_ops.split("_")
        return "_".join(parts[:-1]) + "_"
    return ""

def resolve_env_catalog(table_name: str, catalog_ops: str) -> str:
    """Reemplaza prefijos fijos (bronze., silver., gold.) por los del entorno actual."""
    if not table_name:
        return table_name
        
    prefix = get_env_prefix(catalog_ops)
    
    if table_name.startswith("bronze."):
        return table_name.replace("bronze.", f"{prefix}bronze.", 1)
    if table_name.startswith("silver."):
        return table_name.replace("silver.", f"{prefix}silver.", 1)
    if table_name.startswith("gold."):
        return table_name.replace("gold.", f"{prefix}gold.", 1)
        
    return table_name

def resolve_env_sql(sql_str: str, catalog_ops: str) -> str:
    """
    Reemplaza referencias fijas a catalogos dentro de código SQL mediante placeholders.
    """
    if not sql_str:
        return sql_str
        
    prefix = get_env_prefix(catalog_ops)
    sql_str = sql_str.replace("{{bronze}}", f"{prefix}bronze")
    sql_str = sql_str.replace("{{silver}}", f"{prefix}silver")
    sql_str = sql_str.replace("{{gold}}", f"{prefix}gold")
    
    return sql_str
