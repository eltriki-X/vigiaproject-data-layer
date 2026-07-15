import pytest
import pyspark.sql.functions as F
from pyspark.sql import Row
from lib.bronze_transforms import extract_process_date_from_path

def test_extract_process_date_from_path(spark):
    data = [
        Row(path="abfss://container@storage.dfs.core.windows.net/data/2024-01-01/file.csv"),
        Row(path="/mnt/landing/20240215/file.json"),
        Row(path="file_2024_03_10.xlsx"),
        Row(path="file_sin_fecha.csv")
    ]
    df = spark.createDataFrame(data)
    
    df = df.withColumn("fecha", extract_process_date_from_path("path"))
    
    result = df.collect()
    
    # El formato extraído es convertido a pyspark.sql.types.DateType
    assert str(result[0].fecha) == "2024-01-01"
    assert str(result[1].fecha) == "2024-02-15"
    assert str(result[2].fecha) == "2024-03-10"
    assert result[3].fecha is None

def test_extract_process_date_hive_partitions(spark):
    data = [
        Row(path="abfss://container@storage.dfs.core.windows.net/data/year=2024/month=05/day=10/file.csv"),
        Row(path="/mnt/landing/sistema/year=2024/month=11/day=05/file.json"),
        Row(path="year=2023/month=01/day=01/test.xlsx")
    ]
    df = spark.createDataFrame(data)
    
    df = df.withColumn("fecha", extract_process_date_from_path("path"))
    result = df.collect()
    
    assert str(result[0].fecha) == "2024-05-10"
    assert str(result[1].fecha) == "2024-11-05"
    assert str(result[2].fecha) == "2023-01-01"

from lib.bronze_transforms import normalize_columns_unique

def test_normalize_columns_unique(spark):
    data = [Row(Nombre="Juan", nombre="Maria", _tecnico="A")]
    df = spark.createDataFrame(data)
    
    # Simular ejecución
    df_norm, mapping = normalize_columns_unique(df)
    
    # Validar que los nombres se deduplicaron de forma segura
    assert "nombre" in df_norm.columns
    assert "nombre_1" in df_norm.columns
    assert "_tecnico" in df_norm.columns
    
    # El mapeo debe coincidir
    assert ("Nombre", "nombre") in mapping
    assert ("nombre", "nombre_1") in mapping
