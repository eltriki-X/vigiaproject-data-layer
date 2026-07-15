import pytest
import sys
import os
import importlib.util
import builtins
from unittest.mock import MagicMock
import json

# Inyectar variables globales de Databricks para evitar que falle al ejecutar el script a nivel módulo
if not hasattr(builtins, "spark"):
    builtins.spark = MagicMock()
if not hasattr(builtins, "dbutils"):
    builtins.dbutils = MagicMock()

# Importar el script dinámicamente simulando el notebook
spec = importlib.util.spec_from_file_location("sync_yaml", os.path.abspath(os.path.join(os.path.dirname(__file__), '../src/engine/01_sync_yaml_configs.py')))
sync_yaml = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sync_yaml)

def test_normalize_yaml_item_adds_active():
    item = {"name": "test"}
    # Simulamos que no hay campos de tipo StringType definidos en el mock
    normalized = sync_yaml._normalize_yaml_item(item, [], "dummy.yaml")
    assert normalized["active"] is True
    assert normalized["name"] == "test"

def test_normalize_yaml_item_converts_json_fields():
    item = {
        "rename_map": {"col1": "new_col1"},
        "cast_map": {"col2": "int"}
    }
    normalized = sync_yaml._normalize_yaml_item(item, [], "dummy.yaml")
    
    # Debe haber eliminado la clave original y creado la clave *_json
    assert "rename_map" not in normalized
    assert "rename_map_json" in normalized
    assert json.loads(normalized["rename_map_json"]) == {"col1": "new_col1"}
    
    assert "cast_map" not in normalized
    assert "cast_map_json" in normalized
    assert json.loads(normalized["cast_map_json"]) == {"col2": "int"}

def test_normalize_yaml_item_converts_lists_to_csv():
    item = {
        "pk_cols": ["id", "country"],
        "cluster_cols": ["region"]
    }
    
    # Creamos mocks para los campos del schema de Spark
    class MockField:
        def __init__(self, name, datatype):
            self.name = name
            self.dataType = datatype
            
    # Simulamos que pk_cols y cluster_cols son StringType en la base de datos
    mock_fields = [
        MockField("pk_cols", "StringType()"),
        MockField("cluster_cols", "StringType()")
    ]
    
    normalized = sync_yaml._normalize_yaml_item(item, mock_fields, "dummy.yaml")
    
    # Las listas deberían haberse convertido en strings separados por comas
    assert normalized["pk_cols"] == "id, country"
    assert normalized["cluster_cols"] == "region"
